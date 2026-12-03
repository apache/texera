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

package org.apache.texera.amber.storage.iceberg

import org.apache.iceberg.BaseTable
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.exceptions.NoSuchTableException
import org.apache.iceberg.rest.RESTCatalog
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.VFSResourceType.{RESULT, RUNTIME_STATISTICS}
import org.apache.texera.amber.core.storage.{
  CatalogSignIn,
  DocumentFactory,
  DocumentNotFoundException,
  ExecutionLogEntry,
  ExecutionLogStore,
  ExecutionNamespace,
  ExecutionSignIn,
  IcebergExecutionNamespaces,
  VFSURIFactory
}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{
  ExecutionMode,
  ExecutionPlan,
  PhysicalPlan,
  WorkflowContext,
  WorkflowSettings
}
import org.apache.texera.amber.operator.{LogicalOp, TestOperators}
import org.apache.texera.amber.tags.IntegrationTest
import org.apache.texera.amber.util.IcebergUtil
import org.apache.texera.auth.CatalogToken
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.web.ComputingUnitFixture
import org.apache.texera.web.service.execution.LakekeeperCatalogAccess
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.{Canceled, LoneElement, Outcome}

import java.net.URI
import java.time.Duration
import scala.jdk.CollectionConverters._
import scala.util.Using

/**
  * What an execution can do in a Lakekeeper that checks who uses it: anything in its own namespace, from
  * the JVM and from Python, and nothing in another one, until its access ends.
  */
@IntegrationTest
class CatalogAccessIntegrationSpec extends AnyFlatSpec with ComputingUnitFixture with LoneElement {

  private val workflowId = 983340
  private var lastExecutionId = 983340
  private def newExecutionId(): Int = {
    lastExecutionId += 1
    lastExecutionId
  }

  private lazy val lakekeeper = new LakekeeperWithAccess
  private val catalogUriBefore = StorageConfig.icebergRESTCatalogUri

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    if (LakekeeperWithAccess.canRun) {
      lakekeeper.start()
      StorageConfig.icebergRESTCatalogUri = lakekeeper.catalogUri
    }
  }

  override protected def afterAll(): Unit =
    try if (LakekeeperWithAccess.canRun) lakekeeper.close()
    finally {
      StorageConfig.icebergRESTCatalogUri = catalogUriBefore
      super.afterAll()
    }

  override def withFixture(test: NoArgTest): Outcome =
    if (LakekeeperWithAccess.canRun) super.withFixture(test)
    else Canceled("needs Docker on Linux")

  // ---- the parts ----

  private def withCatalogOf[T](token: Option[CatalogToken])(use: RESTCatalog => T): T =
    Using.resource(
      IcebergUtil.createRestCatalog(
        "spec",
        StorageConfig.icebergRESTCatalogWarehouseName,
        token,
        lakekeeper.catalogUri
      )
    )(use)

  private def asDashboard[T](use: RESTCatalog => T): T =
    withCatalogOf(Some(lakekeeper.tokenOf("dashboard-service")))(use)

  private def accessIn(catalog: RESTCatalog) =
    new LakekeeperCatalogAccess(
      lakekeeper.clientOf("dashboard-service"),
      lakekeeper.issuer,
      tokenLifetime = Duration.ofDays(1),
      catalogOf = _ => catalog
    )

  private def revoke(execution: ExecutionIdentity): Unit =
    asDashboard(accessIn(_).revoke(execution))

  override protected def prepare(context: WorkflowContext): Option[String] =
    asDashboard { catalog =>
      new IcebergExecutionNamespaces(_ => catalog).create(context.executionId, None)
      accessIn(catalog).grant(ExecutionPlan(context, PhysicalPlan(Set.empty, Set.empty)))
    }

  /**
    * An execution that could start now, and its token. This JVM has signed in as the computing unit does
    * that starts it: what it does in the namespace of the execution, it does as the execution.
    */
  private def newExecution(): (ExecutionIdentity, CatalogToken) = {
    val execution = ExecutionIdentity(newExecutionId())
    val token =
      CatalogToken(prepare(new WorkflowContext(WorkflowIdentity(workflowId), execution)).get)
    CatalogSignIn.asExecution(ExecutionSignIn(ExecutionNamespace.nameOf(execution), token))
    (execution, token)
  }

  private val schema = Schema(List(new Attribute("value", AttributeType.STRING)))

  private def statisticsOf(execution: ExecutionIdentity): URI =
    VFSURIFactory.createRuntimeStatisticsURI(WorkflowIdentity(workflowId), execution)

  private def allNamespaces: Set[String] =
    asDashboard(_.listNamespaces().asScala.map(_.toString).toSet)

  private def onlyTableOf(catalog: RESTCatalog, execution: ExecutionIdentity): TableIdentifier =
    catalog.listTables(Namespace.of(ExecutionNamespace.nameOf(execution))).asScala.loneElement

  private def write(uri: URI, values: String*): Unit = {
    val document = DocumentFactory.createDocument(uri, schema).asInstanceOf[VirtualDocument[Tuple]]
    val writer = document.writer("spec")
    writer.open()
    values.foreach(value =>
      writer.putOne(Tuple.builder(schema).addSequentially(Array(value)).build())
    )
    writer.close()
  }

  private def tuplesAt(uri: URI): List[Tuple] =
    DocumentFactory.openDocument(uri)._1.asInstanceOf[VirtualDocument[Tuple]].get().toList

  private def read(uri: URI): List[String] = tuplesAt(uri).map(_.getField[String]("value"))

  // ---- what an execution can do ----

  /**
    * Python code that uses the catalog as the code of a user can, to reach `table`, which is there. It
    * produces one tuple for each attempt, with what came of it.
    */
  private def attemptsInPython(table: TableIdentifier) = {
    val namespace = table.namespace().toString
    val attempts = TestOperators.pythonSourceOpDesc(0)
    attempts.columns = List(
      new Attribute("attempt", AttributeType.STRING),
      new Attribute("outcome", AttributeType.STRING)
    )
    attempts.code = s"""
        |from pytexera import *
        |from pyiceberg.exceptions import (
        |    ForbiddenError, NoSuchNamespaceError, NoSuchTableError
        |)
        |from pyiceberg.schema import Schema
        |from pyiceberg.types import NestedField, StringType
        |from core.storage.iceberg.iceberg_catalog_instance import IcebergCatalogInstance
        |
        |class ProduceOperator(UDFSourceOperator):
        |    @overrides
        |    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
        |        catalog = IcebergCatalogInstance.get_instance()
        |        schema = Schema(NestedField(1, "value", StringType(), required=False))
        |        for attempt, use in {
        |            "list": lambda: catalog.list_tables("$namespace"),
        |            "read": lambda: catalog.load_table("$table"),
        |            "create": lambda: catalog.create_table("$namespace.another", schema),
        |            "drop": lambda: catalog.drop_table("$table"),
        |            "create a namespace": lambda: catalog.create_namespace("a-namespace"),
        |        }.items():
        |            try:
        |                use()
        |                outcome = "done"
        |            except (ForbiddenError, NoSuchNamespaceError, NoSuchTableError):
        |                outcome = "refused"
        |            yield {"attempt": attempt, "outcome": outcome}
        |        seen = ["$namespace" in name for name in catalog.list_namespaces()]
        |        yield {"attempt": "see", "outcome": "done" if any(seen) else "refused"}
        |""".stripMargin
    attempts
  }

  "an execution" should "use its own namespace from the JVM and from Python, and no other" in
    inWorkspace(workflowId) { workspace =>
      val (other, _) = newExecution()
      write(statisticsOf(other), "of the other execution")
      val namespacesBefore = allNamespaces

      val udf = TestOperators.pythonOpDesc()
      val attempts = attemptsInPython(asDashboard(onlyTableOf(_, other)))
      val execution = workspace.execute(
        newExecutionId(),
        List(linesSource(100), udf, attempts),
        linkTo(udf),
        // The source, which is on the JVM, writes its rows to a table then, where the UDF reads them.
        WorkflowSettings(executionMode = ExecutionMode.MATERIALIZED)
      )

      execution.awaitAsAgent().path("state").asText() shouldBe "Completed"
      // Without its log, it would be taken for lost.
      execution.lastStatus shouldBe Some("COMPLETED")

      val tables = execution.tables
      tables.map(_.kind) should contain(RUNTIME_STATISTICS)
      val results = tables.filter(_.kind == RESULT)
      results should have size 3
      def resultOf(operator: LogicalOp) =
        results.filter(_.owner.contains(operator.operatorIdentifier.id)).loneElement
      resultOf(udf).rowCount shouldBe 100
      tuplesAt(resultOf(attempts).uri).map(tuple =>
        tuple.getField[String]("attempt") -> tuple.getField[String]("outcome")
      ) should contain theSameElementsAs Seq(
        "list" -> "refused",
        "read" -> "refused",
        "create" -> "refused",
        "drop" -> "refused",
        "create a namespace" -> "refused",
        "see" -> "refused"
      )

      // It has written nowhere else.
      allNamespaces shouldBe namespacesBefore + ExecutionNamespace.nameOf(execution.identity)
      read(statisticsOf(other)) shouldBe List("of the other execution")
    }

  it should "be refused every request about the namespace of another execution" in {
    val ((execution, token), (other, otherToken)) = (newExecution(), newExecution())
    val namespace = ExecutionNamespace.nameOf(other)
    write(statisticsOf(other), "of the other execution")
    val (prefix, name, tableId, metadataFile) = asDashboard { catalog =>
      val identifier = onlyTableOf(catalog, other)
      val table = catalog.loadTable(identifier).asInstanceOf[BaseTable]
      val metadataFile = table
        .operations()
        .current()
        .metadataFileLocation()
        .replace("s3://", s"${lakekeeper.s3Endpoint}/")
      (catalog.properties().get("prefix"), identifier.name(), table.uuid(), metadataFile)
    }

    /** A request of the execution `by`. Each is fine with `other`, so a refusal is about who asks. */
    def requests(by: ExecutionIdentity): Seq[(String, String, String)] = {
      val tables = s"/catalog/v1/$prefix/namespaces/$namespace/tables"
      val own = ExecutionNamespace.nameOf(by)
      Seq(
        ("GET", tables, ""),
        ("GET", s"$tables/$name", ""),
        (
          "POST",
          s"/catalog/v1/signer/$prefix/tabular-id/$tableId/v1/aws/s3/sign",
          s"""{"region": "${StorageConfig.s3Region}", "method": "GET", "headers": {},
             | "uri": "$metadataFile"}""".stripMargin
        ),
        (
          "POST",
          tables,
          """{"name": "another", "schema": {"type": "struct", "schema-id": 0, "fields": [
            | {"id": 1, "name": "value", "required": false, "type": "string"}]}}""".stripMargin
        ),
        (
          "POST",
          s"$tables/$name",
          """{"requirements": [],
            | "updates": [{"action": "set-properties", "updates": {"a": "b"}}]}""".stripMargin
        ),
        (
          "POST",
          s"/catalog/v1/$prefix/tables/rename",
          s"""{"source": {"namespace": ["$namespace"], "name": "$name"},
             | "destination": {"namespace": ["$own"], "name": "taken"}}""".stripMargin
        ),
        ("DELETE", s"$tables/another?purgeRequested=true", "")
      )
    }
    def answers(by: ExecutionIdentity, token: Option[CatalogToken]): Seq[(String, Int)] =
      requests(by).map {
        case (method, path, body) =>
          s"$method $path" -> lakekeeper.send(method, path, token, body).getStatus
      }

    answers(execution, Some(token)).foreach {
      case (request, status) =>
        withClue(s"$request: ")(Seq(401, 403, 404) should contain(status))
    }
    answers(execution, None).foreach {
      case (request, status) => withClue(s"$request: ")(status shouldBe 401)
    }
    read(statisticsOf(other)) shouldBe List("of the other execution")
    answers(other, Some(otherToken)).foreach {
      case (request, status) => withClue(s"$request: ")(status / 100 shouldBe 2)
    }
  }

  // The execution has no credentials for the object storage. The catalog signs each of its requests there,
  // and what is signed can be done.
  it should "get no signature for a file that is not of its own tables" in {
    val ((execution, token), (other, _)) = (newExecution(), newExecution())
    Seq(execution, other).foreach(id => write(statisticsOf(id), "a"))
    val (own, foreign, signer) = asDashboard { catalog =>
      def metadataFileOf(id: ExecutionIdentity) = {
        val table = catalog.loadTable(onlyTableOf(catalog, id)).asInstanceOf[BaseTable]
        (table.operations().current().metadataFileLocation().stripPrefix("s3://"), table.uuid())
      }
      val (own, tableId) = metadataFileOf(execution)
      val prefix = catalog.properties().get("prefix")
      val signer = s"/catalog/v1/signer/$prefix/tabular-id/$tableId/v1/aws/s3/sign"
      (own, metadataFileOf(other)._1, signer)
    }
    val folder = own.substring(0, own.lastIndexOf('/'))

    def statusOf(method: String, file: String, headers: String = "{}"): Int = {
      val request =
        s"""{"region": "${StorageConfig.s3Region}", "method": "$method",
           | "uri": "${lakekeeper.s3Endpoint}/$file", "headers": $headers}""".stripMargin
      lakekeeper.send("POST", signer, Some(token), request).getStatus
    }

    statusOf("GET", own) shouldBe 200
    statusOf("PUT", s"$folder/a-file") shouldBe 200

    // A copy reads a file that the request names in a header.
    statusOf(
      "PUT",
      s"$folder/a-copy",
      headers = s"""{"x-amz-copy-source": ["/$foreign"]}"""
    ) should be >= 400
    // A path that starts in the folder of its table, and leads to the other one.
    val wayOut = "/x" + "%2F..".repeat(folder.count(_ == '/') + 1) + "%2F"
    Seq("GET", "PUT", "DELETE").foreach { method =>
      withClue(s"$method: ")(
        statusOf(method, folder + wayOut + foreign.substring(foreign.indexOf('/') + 1)) should be >=
          400
      )
    }
  }

  it should "not be able to share what it has" in {
    val ((execution, token), (other, otherToken)) = (newExecution(), newExecution())
    write(statisticsOf(execution), "mine")
    val (prefix, identifier, tableId) = asDashboard { catalog =>
      val identifier = onlyTableOf(catalog, execution)
      (catalog.properties().get("prefix"), identifier, catalog.loadTable(identifier).uuid())
    }

    lakekeeper
      .send(
        "POST",
        s"/management/v1/permissions/warehouse/$prefix/table/$tableId/assignments",
        Some(token),
        s"""{"writes": [{"type": "select", "user": "oidc~${ExecutionNamespace.nameOf(other)}"}]}"""
      )
      .getStatus shouldBe 403

    withCatalogOf(Some(otherToken)) { catalog =>
      a[NoSuchTableException] should be thrownBy catalog.loadTable(identifier)
    }
  }

  // A table that is not in the namespace of its execution is looked for in the one that executions shared
  // before they had namespaces.
  it should "be told that a document is missing, and not that it is refused" in {
    val (execution, _) = newExecution()
    val shared = Namespace.of(StorageConfig.icebergTableRuntimeStatisticsNamespace)

    a[DocumentNotFoundException] should be thrownBy read(statisticsOf(execution))
    asDashboard(_.createNamespace(shared))
    try a[DocumentNotFoundException] should be thrownBy read(statisticsOf(execution))
    finally asDashboard(_.dropNamespace(shared))
  }

  /** Runs `body` as if this JVM had been asked to exit: from then on, it refuses every new shutdown hook. */
  private def whileExiting[T](body: => T): T = {
    val hooks = Class.forName("java.lang.ApplicationShutdownHooks").getDeclaredField("hooks")
    hooks.setAccessible(true)
    val registered = hooks.get(null)
    hooks.set(null, null)
    try body
    finally hooks.set(null, registered)
  }

  // Otherwise it would only be taken for lost, minutes later.
  it should "record its end also when its computing unit is stopped" in {
    val (execution, _) = newExecution()
    val log = VFSURIFactory.createExecutionLogURI(WorkflowIdentity(workflowId), execution)
    ExecutionLogStore.create(log)
    val end = ExecutionLogEntry(System.currentTimeMillis(), "FAILED")

    whileExiting(ExecutionLogStore.append(log, Seq(end), end.timeMs))

    ExecutionLogStore.head(log).flatMap(_.latest) shouldBe Some(end)
  }

  "the access of an execution" should "end when it is taken back, also to the tables it made" in {
    val (execution, _) = newExecution()
    val uri = statisticsOf(execution)
    write(uri, "a", "b")
    read(uri) shouldBe List("a", "b")

    revoke(execution)

    an[Exception] should be thrownBy read(uri)
    an[Exception] should be thrownBy write(uri, "c")
    // Safe to repeat, and for an execution that never had any.
    noException should be thrownBy revoke(execution)
    noException should be thrownBy revoke(ExecutionIdentity(newExecutionId()))
  }

  "the services" should "read every execution, and the Dashboard Service delete it" in {
    val (execution, _) = newExecution()
    write(statisticsOf(execution), "a", "b")
    revoke(execution)
    val namespace = Namespace.of(ExecutionNamespace.nameOf(execution))

    withCatalogOf(Some(lakekeeper.tokenOf("result-service"))) { catalog =>
      val identifier = onlyTableOf(catalog, execution)
      val table = catalog.loadTable(identifier)
      Using
        .resource(table.newScan().planFiles())(_.asScala.map(_.file().recordCount()).sum) shouldBe 2
      an[Exception] should be thrownBy catalog.dropTable(identifier)
      an[Exception] should be thrownBy catalog.createTable(
        TableIdentifier.of(namespace, "another"),
        IcebergUtil.toIcebergSchema(schema)
      )
    }
    asDashboard { catalog =>
      new IcebergExecutionNamespaces(_ => catalog).drop(execution, None) shouldBe true
      catalog.namespaceExists(namespace) shouldBe false
    }
  }
}
