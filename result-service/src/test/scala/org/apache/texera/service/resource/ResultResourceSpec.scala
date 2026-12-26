/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.service.resource

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import io.dropwizard.auth.AuthValueFactoryProvider
import io.dropwizard.jackson.Jackson
import io.dropwizard.testing.junit5.ResourceExtension
import jakarta.ws.rs.core.{HttpHeaders, MediaType, Response}
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.types.Types
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  IcebergCatalogInstance,
  LocalHadoopIcebergCatalog,
  VFSURIFactory
}
import org.apache.texera.amber.core.storage.model.{BufferedItemWriter, VirtualDocument}
import org.apache.texera.amber.core.storage.result.iceberg.{FailingCatalog, OnIceberg}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.auth.{JwtAuth, JwtAuthFilter, SessionUser, UnauthorizedExceptionMapper}
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.Tables.{OPERATOR_PORT_EXECUTIONS, WORKFLOW_EXECUTIONS}
import org.apache.texera.dao.jooq.generated.enums.{
  OutputModeEnum,
  PrivilegeEnum,
  UserRoleEnum,
  WorkflowComputingUnitTypeEnum
}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  ComputingUnitUserAccessDao,
  OperatorPortExecutionsDao,
  UserDao,
  WorkflowComputingUnitDao,
  WorkflowDao,
  WorkflowExecutionsDao,
  WorkflowOfUserDao,
  WorkflowUserAccessDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  ComputingUnitUserAccess,
  OperatorPortExecutions,
  User,
  Workflow,
  WorkflowComputingUnit,
  WorkflowExecutions,
  WorkflowOfUser,
  WorkflowUserAccess,
  WorkflowVersion
}
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature

import java.net.URI
import java.sql.Timestamp
import java.util.Locale

/**
  * Sends requests through the Jersey pipeline production uses, against an embedded database and
  * real Iceberg tables in a local Hadoop catalog, the way WorkflowCore's storage specs read them.
  */
class ResultResourceSpec extends DatabaseFlatSpec() {

  private val Running: Short = 1
  private val Completed: Short = 3
  private val Failed: Short = 4

  private val schema = new Schema(
    new Attribute("id", AttributeType.INTEGER),
    new Attribute("first_name", AttributeType.STRING),
    new Attribute("Last_Name", AttributeType.STRING)
  )

  private def tuple(id: Int): Tuple =
    Tuple.builder(schema).addSequentially(Array[Any](id, s"first-$id", s"last-$id")).build()

  private val rows: Seq[Tuple] = (0 until 25).map(tuple)
  private val twoPorts = Seq(0 -> rows, 1 -> (100 until 125).map(tuple))

  // Mirror production's mapper: ResultService registers DefaultScalaModule on Dropwizard's.
  private val mapper: ObjectMapper = Jackson.newObjectMapper().registerModule(DefaultScalaModule)

  private val resources: ResourceExtension = ResourceExtension
    .builder()
    .setMapper(mapper)
    .addProvider(classOf[JwtAuthFilter])
    .addProvider(classOf[UnauthorizedExceptionMapper])
    .addProvider(classOf[RolesAllowedDynamicFeature])
    .addProvider(new AuthValueFactoryProvider.Binder(classOf[SessionUser]))
    .addResource(new ResultResource)
    .build()

  private def newUser(uid: Int, name: String): User = {
    val user = new User
    user.setUid(uid)
    user.setName(name)
    user.setEmail(s"$name@example.com")
    user.setRole(UserRoleEnum.REGULAR)
    user
  }

  // Owns the workflow below and the computing unit its runs use.
  private val owner = newUser(1, "owner")
  // Granted the workflow, but not the computing unit.
  private val grantee = newUser(2, "grantee")
  // Holds no grant: the workflow below is public, which is all this user has.
  private val publicViewer = newUser(3, "public-viewer")
  // Shares the owner's computing unit, but not the workflow.
  private val unitSharer = newUser(4, "unit-sharer")

  private var wid: Integer = _
  private var vid: Integer = _
  private var unit: Integer = _

  override protected def onBeforeAll(): Unit = {
    LocalHadoopIcebergCatalog.ensure()
    resources.before()

    val configuration = getDSLContext.configuration()
    val userDao = new UserDao(configuration)
    Seq(owner, grantee, publicViewer, unitSharer).foreach(user => userDao.insert(user))

    val computingUnit = new WorkflowComputingUnit
    computingUnit.setUid(owner.getUid)
    computingUnit.setName("owner-unit")
    computingUnit.setCreationTime(new Timestamp(0L))
    computingUnit.setType(WorkflowComputingUnitTypeEnum.local)
    computingUnit.setUri("local://owner-unit")
    computingUnit.setResource("{}")
    new WorkflowComputingUnitDao(configuration).insert(computingUnit)
    unit = computingUnit.getCuid

    val unitAccess = new ComputingUnitUserAccess
    unitAccess.setCuid(unit)
    unitAccess.setUid(unitSharer.getUid)
    unitAccess.setPrivilege(PrivilegeEnum.READ)
    new ComputingUnitUserAccessDao(configuration).insert(unitAccess)

    val workflow = new Workflow
    workflow.setName("public-workflow")
    workflow.setContent("{}")
    workflow.setIsPublic(true)
    new WorkflowDao(configuration).insert(workflow)
    wid = workflow.getWid

    val ownership = new WorkflowOfUser
    ownership.setUid(owner.getUid)
    ownership.setWid(wid)
    new WorkflowOfUserDao(configuration).insert(ownership)

    val grant = new WorkflowUserAccess
    grant.setUid(grantee.getUid)
    grant.setWid(wid)
    grant.setPrivilege(PrivilegeEnum.READ)
    new WorkflowUserAccessDao(configuration).insert(grant)

    val version = new WorkflowVersion
    version.setWid(wid)
    version.setContent("{}")
    new WorkflowVersionDao(configuration).insert(version)
    vid = version.getVid
  }

  override protected def onAfterAll(): Unit = resources.after()

  override protected def cleanup(): Unit = {
    getDSLContext.deleteFrom(OPERATOR_PORT_EXECUTIONS).execute()
    getDSLContext.deleteFrom(WORKFLOW_EXECUTIONS).execute()
  }

  /** Runs `body` on a catalog that lets `succeeding` `loadTable` calls through, then fails. */
  private def withFailingCatalog(succeeding: Int)(body: => Unit): Unit = {
    val catalog = IcebergCatalogInstance.getInstance()
    IcebergCatalogInstance.replaceInstance(new FailingCatalog(catalog, succeeding))
    try body
    finally IcebergCatalogInstance.replaceInstance(catalog)
  }

  /** An execution of the workflow, on the owner's computing unit unless `on` says otherwise. */
  private def insertExecution(
      startedBy: User,
      status: Short = Completed,
      on: Option[Integer] = Some(unit)
  ): Integer = {
    val execution = new WorkflowExecutions
    execution.setVid(vid)
    execution.setUid(startedBy.getUid)
    execution.setCuid(on.orNull)
    execution.setStatus(status)
    execution.setEnvironmentVersion("test")
    new WorkflowExecutionsDao(getDSLContext.configuration()).insert(execution)
    execution.getEid
  }

  private def insertRow(
      eid: Integer,
      port: GlobalPortIdentity,
      uri: String,
      mode: OutputModeEnum = OutputModeEnum.SET_SNAPSHOT,
      count: java.lang.Long = 25L
  ): Unit = {
    val row = new OperatorPortExecutions
    row.setWorkflowExecutionId(eid)
    row.setGlobalPortId(port.serializeAsString)
    row.setResultUri(uri)
    row.setOutputMode(mode)
    row.setResultCount(count)
    new OperatorPortExecutionsDao(getDSLContext.configuration()).insert(row)
  }

  private def globalPort(
      operatorId: String,
      port: Int = 0,
      internal: Boolean = false
  ): GlobalPortIdentity =
    GlobalPortIdentity(
      PhysicalOpIdentity(OperatorIdentity(operatorId), "main"),
      PortIdentity(port, internal)
    )

  private def resultUri(eid: Integer, port: GlobalPortIdentity): URI =
    VFSURIFactory.resultURI(
      VFSURIFactory.createPortBaseURI(
        WorkflowIdentity(wid.longValue()),
        ExecutionIdentity(eid.longValue()),
        port
      )
    )

  /** Records a result of `eid` without storing its table, so reading it finds nothing. */
  private def insertResult(
      eid: Integer,
      operatorId: String = "op",
      port: Int = 0,
      internal: Boolean = false,
      mode: OutputModeEnum = OutputModeEnum.SET_SNAPSHOT,
      count: java.lang.Long = 25L
  ): URI = {
    val globalPortId = globalPort(operatorId, port, internal)
    val uri = resultUri(eid, globalPortId)
    insertRow(eid, globalPortId, uri.toString, mode, count)
    uri
  }

  /** Stores `data` in a real result table of `eid`, and records it. */
  private def storeResult(
      eid: Integer,
      operatorId: String = "op",
      port: Int = 0,
      data: Seq[Tuple] = rows,
      mode: OutputModeEnum = OutputModeEnum.SET_SNAPSHOT
  ): URI = {
    val globalPortId = globalPort(operatorId, port)
    val uri = resultUri(eid, globalPortId)
    write(DocumentFactory.createDocument(uri, schema), data, "store")
    insertRow(eid, globalPortId, uri.toString, mode)
    uri
  }

  private def executionWithResults(
      startedBy: User = owner,
      on: Option[Integer] = Some(unit),
      ports: Seq[(Int, Seq[Tuple])] = Seq(0 -> rows)
  ): Integer = {
    val eid = insertExecution(startedBy, on = on)
    ports.foreach { case (port, data) => storeResult(eid, port = port, data = data) }
    eid
  }

  private def write(document: VirtualDocument[_], data: Seq[Tuple], writerId: String): Unit = {
    val writer = document.writer(writerId).asInstanceOf[BufferedItemWriter[Tuple]]
    writer.open()
    data.foreach(writer.putOne)
    writer.close()
  }

  private def get(caller: User, path: String, query: (String, Any)*): Response =
    query
      .foldLeft(resources.target(path)) {
        case (target, (name, value)) => target.queryParam(name, value.toString)
      }
      .request(MediaType.APPLICATION_JSON)
      .header(HttpHeaders.AUTHORIZATION, s"Bearer ${JwtAuth.jwtToken(JwtAuth.jwtClaims(caller))}")
      .get()

  private def getJson(caller: User, path: String, query: (String, Any)*): JsonNode = {
    val response = get(caller, path, query: _*)
    response.getStatus shouldBe 200
    response.readEntity(classOf[JsonNode])
  }

  private def latestExecutionPath = s"/results/workflows/$wid/latest-execution"
  private def resultsPath(eid: Integer) = s"/results/executions/$eid"
  private def pagesPath(eid: Integer) = s"/results/executions/$eid/operators/op/pages"
  private def statisticsPath(eid: Integer) = s"/results/executions/$eid/operators/op/statistics"
  private def readPaths(eid: Integer) =
    Seq(resultsPath(eid), pagesPath(eid), statisticsPath(eid))

  private def assertReadStatus(eid: Integer, status: Int, callers: User*): Unit =
    for (caller <- callers; path <- readPaths(eid)) {
      withClue(s"${caller.getName} on $path")(get(caller, path).getStatus shouldBe status)
    }

  private def columnNames(page: JsonNode): List[String] =
    (0 until page.get("schema").size).toList
      .map(page.get("schema").get(_).get("attributeName").asText)

  "GET latest-execution" should "return the caller's latest finished execution" in {
    insertExecution(owner, Completed)
    val latest = insertExecution(owner, Failed)
    insertExecution(owner, Running)
    insertExecution(grantee, Completed)

    getJson(owner, latestExecutionPath).get("eid").asInt shouldBe latest
  }

  it should "count completed, failed and killed executions as finished" in {
    Seq(3, 4, 5).foreach { status =>
      val eid = insertExecution(owner, status.toShort)
      getJson(owner, latestExecutionPath).get("eid").asInt shouldBe eid
    }
  }

  it should "answer 404 while the caller has no finished execution" in {
    Seq(0, 1, 2).foreach(status => insertExecution(owner, status.toShort))
    insertExecution(grantee, Completed)

    get(owner, latestExecutionPath).getStatus shouldBe 404
  }

  "Reading an execution" should "be allowed for the user who started it" in {
    // The public viewer started this one, so its results are theirs despite holding no grant.
    val eid = executionWithResults(publicViewer)

    assertReadStatus(eid, 200, publicViewer)
  }

  it should "be allowed for anyone who can use the computing unit it ran on" in {
    val eid = executionWithResults(publicViewer)

    // The unit's owner, and a user the unit was shared with who holds nothing on the workflow.
    assertReadStatus(eid, 200, owner, unitSharer)
  }

  it should "be refused for a user who only has the workflow, granted or public" in {
    val eid = insertExecution(owner)
    // No table is stored, so a refusal that came after reading it would be a 404.
    insertResult(eid)

    assertReadStatus(eid, 403, grantee, publicViewer)
  }

  it should "be refused to all but its starter when no computing unit was recorded" in {
    val eid = executionWithResults(on = None)

    readPaths(eid).foreach { path =>
      withClue(path) {
        get(owner, path).getStatus shouldBe 200
        get(unitSharer, path).getStatus shouldBe 403
      }
    }
  }

  it should "give an execution that does not exist the same refusal" in {
    assertReadStatus(Integer.MAX_VALUE, 403, owner)
  }

  it should "be refused without a token" in {
    val eid = insertExecution(owner)
    insertResult(eid)

    (latestExecutionPath +: readPaths(eid)).foreach { path =>
      withClue(path) {
        resources.target(path).request(MediaType.APPLICATION_JSON).get().getStatus shouldBe 401
      }
    }
  }

  "GET an execution's results" should "list its operators from the database alone" in {
    val eid = insertExecution(owner)
    // None of these tables is stored, so the list cannot have come from reading them.
    insertResult(eid, "b", count = 7L)
    insertResult(eid, "a", port = 1, mode = OutputModeEnum.SET_DELTA, count = null)
    insertResult(eid, "a", mode = OutputModeEnum.SINGLE_SNAPSHOT, count = null)
    insertResult(eid, "from-before-the-columns", mode = null, count = null)

    getJson(owner, resultsPath(eid)) shouldBe mapper.readTree(
      """[
        |{"operatorId":"a","portIndex":0,"outputMode":"SINGLE_SNAPSHOT","rowCount":null},
        |{"operatorId":"a","portIndex":1,"outputMode":"SET_DELTA","rowCount":null},
        |{"operatorId":"b","portIndex":0,"outputMode":"SET_SNAPSHOT","rowCount":7},
        |{"operatorId":"from-before-the-columns","portIndex":0,"outputMode":null,"rowCount":null}
        |]""".stripMargin
    )
  }

  it should "order an operator's ports by number" in {
    val eid = insertExecution(owner)
    // As text, which is how the table's key orders them, port 10 comes before port 2.
    insertResult(eid, port = 10)
    insertResult(eid, port = 2)

    val results = getJson(owner, resultsPath(eid))
    (0 until results.size).map(results.get(_).get("portIndex").asInt) shouldBe Seq(2, 10)
  }

  it should "leave out internal ports and rows with no stored result" in {
    val eid = insertExecution(owner)
    insertResult(eid, "internal", internal = true)
    insertRow(eid, globalPort("empty-uri"), "")
    insertRow(eid, globalPort("null-uri"), null)

    getJson(owner, resultsPath(eid)).size shouldBe 0
  }

  "GET a page" should "return the requested rows with the schema and the full row count" in {
    val eid = executionWithResults()

    val page = getJson(owner, pagesPath(eid), "pageIndex" -> 2, "pageSize" -> 10)

    page.get("table").size shouldBe 10
    page.get("table").get(0) shouldBe mapper.readTree(
      """{"id":10,"first_name":"first-10","Last_Name":"last-10"}"""
    )
    page.get("schema") shouldBe mapper.readTree(
      """[
        |{"attributeName":"id","attributeType":"integer"},
        |{"attributeName":"first_name","attributeType":"string"},
        |{"attributeName":"Last_Name","attributeType":"string"}
        |]""".stripMargin
    )
    page.get("rowCount").asLong shouldBe 25
  }

  it should "default to the first ten rows of port 0" in {
    val eid = executionWithResults(ports = twoPorts)

    val page = getJson(owner, pagesPath(eid))

    page.get("table").size shouldBe 10
    page.get("table").get(0).get("id").asInt shouldBe 0
  }

  it should "read the port it is asked for" in {
    val eid = executionWithResults(ports = twoPorts)

    getJson(owner, pagesPath(eid), "port" -> 1).get("table").get(0).get("id").asInt shouldBe 100
  }

  it should "stop at the end of the result" in {
    val eid = executionWithResults()

    getJson(owner, pagesPath(eid), "pageIndex" -> 3, "pageSize" -> 10).get("table").size shouldBe 5
  }

  it should "keep the schema on a page past the end" in {
    val eid = executionWithResults()

    val page = getJson(owner, pagesPath(eid), "pageIndex" -> 9, "pageSize" -> 10)

    page.get("table").size shouldBe 0
    columnNames(page) shouldBe List("id", "first_name", "Last_Name")
    page.get("rowCount").asLong shouldBe 25
  }

  it should "apply the column offset and limit" in {
    val eid = executionWithResults()

    // With the limit left at its default too: offset plus limit does not fit in an Int.
    columnNames(getJson(owner, pagesPath(eid), "columnOffset" -> 1)) shouldBe
      List("first_name", "Last_Name")
    val narrowed = getJson(owner, pagesPath(eid), "columnOffset" -> 1, "columnLimit" -> 1)
    columnNames(narrowed) shouldBe List("first_name")
    narrowed.get("table").get(0) shouldBe mapper.readTree("""{"first_name":"first-0"}""")
  }

  it should "return no columns and the full row count for a zero column limit" in {
    val eid = executionWithResults()

    val page = getJson(owner, pagesPath(eid), "columnLimit" -> 0)

    columnNames(page) shouldBe empty
    (0 until page.get("table").size).map(page.get("table").get) shouldBe
      Seq.fill(10)(mapper.readTree("{}"))
    page.get("rowCount").asLong shouldBe 25
  }

  it should "search the columns ignoring case, before the offset and limit" in {
    val eid = executionWithResults()

    columnNames(getJson(owner, pagesPath(eid), "columnSearch" -> "NAME")) shouldBe
      List("first_name", "Last_Name")
    columnNames(
      getJson(owner, pagesPath(eid), "columnSearch" -> "name", "columnOffset" -> 1)
    ) shouldBe
      List("Last_Name")
    columnNames(getJson(owner, pagesPath(eid), "columnSearch" -> "")) shouldBe
      List("id", "first_name", "Last_Name")
  }

  it should "search the columns the same way in any locale" in {
    val eid = executionWithResults()
    val default = Locale.getDefault
    // By Turkish rules "ID" lowercases to "ıd", with a dotless i, which misses "id".
    Locale.setDefault(Locale.forLanguageTag("tr"))
    try columnNames(getJson(owner, pagesPath(eid), "columnSearch" -> "ID")) shouldBe List("id")
    finally Locale.setDefault(default)
  }

  it should "send a visualization's content whole, and cut long strings elsewhere" in {
    val long = "x" * 150
    val row = Seq(Tuple.builder(schema).addSequentially(Array[Any](0, long, "last-0")).build())
    val visualization = insertExecution(owner)
    storeResult(visualization, data = row, mode = OutputModeEnum.SINGLE_SNAPSHOT)
    val table = insertExecution(owner)
    storeResult(table, data = row)

    def firstName(eid: Integer): String =
      getJson(owner, pagesPath(eid)).get("table").get(0).get("first_name").asText
    firstName(visualization) shouldBe long
    firstName(table) shouldBe long.take(100) + "..."
  }

  // A page keeps only a preview of a media data URL, as of any long string, so the pages of a
  // table of generated images stay small. Row Details reads the one row it shows with the media
  // whole, since a cut image, audio or video data URL no longer decodes. Any other data URL is
  // still a long string like the rest.
  it should "cut a media data URL in a page, unless one row is asked for with its media whole" in {
    val media = s"data:image/png;base64,${"A" * 500}"
    val other = s"data:text/plain;base64,${"A" * 500}"
    val row = Seq(Tuple.builder(schema).addSequentially(Array[Any](0, media, other)).build())
    val eid = insertExecution(owner)
    storeResult(eid, data = row)

    def firstRow(query: (String, Any)*): JsonNode =
      getJson(owner, pagesPath(eid), query: _*).get("table").get(0)
    firstRow().get("first_name").asText shouldBe media.take(100) + "..."
    val whole = firstRow("pageSize" -> 1, "wholeMedia" -> true)
    whole.get("first_name").asText shouldBe media
    whole.get("Last_Name").asText shouldBe other.take(100) + "..."
  }

  // Media sent whole is held in memory until the page is sent, so it is one row's at most.
  it should "refuse whole media for a page of more than one row before reading the table" in {
    val eid = insertExecution(owner)
    // No table is stored, so a check that came after reading it would be a 404.
    insertResult(eid)

    get(owner, pagesPath(eid), "wholeMedia" -> true).getStatus shouldBe 400
    get(owner, pagesPath(eid), "pageSize" -> 2, "wholeMedia" -> true).getStatus shouldBe 400
  }

  it should "refuse a page or column range out of bounds before reading the table" in {
    val eid = insertExecution(owner)
    // No table is stored, so a check that came after reading it would be a 404.
    insertResult(eid)

    Seq[(String, Any)](
      "pageIndex" -> 0,
      "pageSize" -> 0,
      "pageSize" -> 1001,
      "columnOffset" -> -1,
      "columnLimit" -> -1
    ).foreach { param =>
      withClue(param)(get(owner, pagesPath(eid), param).getStatus shouldBe 400)
    }
    // The end of this page does not fit in an Int.
    get(owner, pagesPath(eid), "pageIndex" -> Int.MaxValue, "pageSize" -> 2).getStatus shouldBe 400
  }

  it should "accept the largest page size" in {
    val eid = executionWithResults()

    getJson(owner, pagesPath(eid), "pageSize" -> 1000).get("table").size shouldBe 25
  }

  it should "show rows committed after the table was first read" in {
    val eid = insertExecution(owner)
    val uri = storeResult(eid)
    getJson(owner, pagesPath(eid), "pageIndex" -> 3, "pageSize" -> 10).get("table").size shouldBe 5

    write(DocumentFactory.openDocument(uri)._1, (25 until 40).map(tuple), "append")

    val page = getJson(owner, pagesPath(eid), "pageIndex" -> 3, "pageSize" -> 10)
    page.get("table").size shouldBe 10
    page.get("rowCount").asLong shouldBe 40
  }

  it should "answer 404 for an operator with no result" in {
    val eid = insertExecution(owner)
    // Another operator's result is stored, so a lookup that ignored the operator would find it.
    storeResult(eid, "other-op")

    get(owner, pagesPath(eid)).getStatus shouldBe 404
  }

  it should "answer 404 for a table that is no longer stored" in {
    val eid = insertExecution(owner)
    insertResult(eid)

    get(owner, pagesPath(eid)).getStatus shouldBe 404
  }

  it should "not pass off a table it cannot read as a missing result" in {
    val eid = insertExecution(owner)
    val uri = storeResult(eid)
    // Texera has no attribute type for a float column, so opening the table now fails.
    val table = DocumentFactory.openDocument(uri)._1.asInstanceOf[OnIceberg]
    table.catalog
      .loadTable(TableIdentifier.of(table.tableNamespace, table.tableName))
      .updateSchema()
      .addColumn("weight", Types.FloatType.get())
      .commit()

    get(owner, pagesPath(eid)).getStatus shouldBe 500
  }

  private def assertUnavailableResult(succeedingLoads: Int): Unit = {
    val eid = executionWithResults()
    withFailingCatalog(succeeding = succeedingLoads) {
      get(owner, pagesPath(eid)).getStatus shouldBe 500
    }
  }

  it should "answer 500, not 404, when the catalog is unavailable" in {
    assertUnavailableResult(succeedingLoads = 0)
  }

  it should "answer 500, not an empty page, when the catalog fails after opening the result" in {
    assertUnavailableResult(succeedingLoads = 1)
  }

  it should "answer 503 for a result in a warehouse it cannot read" in {
    val eid = insertExecution(owner)
    val port = globalPort("op")
    // An unresolvable warehouse is refused whether or not per-user warehouses are enabled, and
    // before the table is read: none is stored, which would otherwise be a 404.
    val uri = resultUri(eid, port).toString.replace("vfs:///", "vfs:///wh/a%2Fb/")
    insertRow(eid, port, uri)

    get(owner, pagesPath(eid)).getStatus shouldBe 503
  }

  "GET statistics" should "return the table's per-column statistics" in {
    val eid = executionWithResults()

    getJson(owner, statisticsPath(eid)) shouldBe mapper.readTree(
      """{
        |"id":{"not_null_count":25,"min":0.0,"max":24.0},
        |"first_name":{"not_null_count":25},
        |"Last_Name":{"not_null_count":25}
        |}""".stripMargin
    )
  }

  it should "answer 404 for an operator with no result" in {
    val eid = insertExecution(owner)

    get(owner, statisticsPath(eid)).getStatus shouldBe 404
  }
}
