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

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import io.dropwizard.testing.junit5.ResourceExtension
import jakarta.ws.rs.client.Entity
import jakarta.ws.rs.core.MediaType
import org.apache.texera.amber.core.executor.OpExecWithClassName
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{
  ExecutionMode,
  ExecutionPlan,
  OperatorUpdate,
  PhysicalPlanCodec,
  PortIdentity,
  RepositoryMounts
}
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.limit.LimitOpDesc
import org.apache.texera.amber.operator.source.dataset.FileListerSourceOpDesc
import org.apache.texera.amber.operator.source.scan.file.FileScanSourceOpDesc
import org.apache.texera.amber.operator.source.scan.text.TextInputSourceOpDesc
import org.apache.texera.amber.operator.udf.UiUDFParameter
import org.apache.texera.amber.operator.udf.python.PythonUDFOpDescV2
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.compiler.CompileFor
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlanPojo}
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters.IteratorHasAsScala

/**
  * What the routes add to the compiler: the execution the plan is made for, the access of the user,
  * and how errors are answered. `WorkflowCompilerSpec` is about the plan itself.
  */
class RunCompilationResourceSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with LoggedInResourceFixture {

  // LakeFS, which knows where the files are, is not here.
  private val resources: ResourceExtension = resourcesFor(
    new RunCompilationResource(uid =>
      CompileFor.Execution
        .forUser(uid)
        .copy(locator = file => s"s3://texera-dataset${file.getPath}")
    )
  )

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    insertUsersAndPrivateDataset()
    resources.before()
  }

  override protected def afterAll(): Unit = {
    resources.after()
    shutdownDB()
  }

  private def textOp(text: String): TextInputSourceOpDesc = {
    val op = new TextInputSourceOpDesc()
    op.textInput = text
    op
  }

  private def limitOp(rows: Int): LimitOpDesc = {
    val op = new LimitOpDesc()
    op.limit = rows
    op
  }

  private def wholeFileScanOp(fileName: String): FileScanSourceOpDesc = {
    val op = new FileScanSourceOpDesc()
    op.fileName = Some(fileName)
    op
  }

  private def udfReading(versionPath: String): PythonUDFOpDescV2 = {
    val dataset = new UiUDFParameter
    dataset.attribute = new Attribute("DATA", AttributeType.STRING)
    dataset.inputType = "dataset"
    dataset.value = versionPath
    val udf = new PythonUDFOpDescV2
    udf.code = """from pytexera import *
        |
        |class ProcessTupleOperator(UDFOperatorV2):
        |    def process_tuple(self, tuple_, port):
        |        yield tuple_
        |""".stripMargin
    udf.uiParameters = List(dataset)
    udf
  }

  private def fileLister(versionPath: String): FileListerSourceOpDesc = {
    val op = new FileListerSourceOpDesc()
    op.datasetVersionPath = versionPath
    op
  }

  private def link(from: LogicalOp, to: LogicalOp): LogicalLink =
    LogicalLink(from.operatorIdentifier, PortIdentity(0), to.operatorIdentifier, PortIdentity(0))

  private def chain(operators: LogicalOp*): LogicalPlanPojo =
    LogicalPlanPojo(
      operators.toList,
      operators.zip(operators.drop(1)).map { case (from, to) => link(from, to) }.toList,
      List.empty,
      List.empty
    )

  /** The workflow as the editor sends it, whose links name operators by their ids alone. */
  private def asSent(workflow: LogicalPlanPojo): JsonNode = {
    val json = objectMapper.valueToTree[ObjectNode](workflow)
    json.withArray[JsonNode]("links").elements().asScala.foreach { link =>
      Seq("fromOpId", "toOpId").foreach { end =>
        link.asInstanceOf[ObjectNode].put(end, link.get(end).get("id").asText())
      }
    }
    json
  }

  private def post(path: String, body: JsonNode, as: User): (Int, JsonNode) = {
    val response = resources
      .target(path)
      .request(MediaType.APPLICATION_JSON)
      .header("Authorization", bearerTokenOf(as))
      .post(Entity.json(objectMapper.writeValueAsString(body)))
    (response.getStatus, objectMapper.readTree(response.readEntity(classOf[String])))
  }

  private def planRequest(workflow: LogicalPlanPojo): ObjectNode = {
    val body = objectMapper.createObjectNode().put("workflowId", 7).put("executionId", 42)
    body
      .putObject("settings")
      .put("dataTransferBatchSize", 100)
      .put("executionMode", "MATERIALIZED")
    body.set[ObjectNode]("logicalPlan", asSent(workflow))
  }

  private def compile(workflow: LogicalPlanPojo, as: User = owner): (Int, JsonNode) =
    post("/compile/run", planRequest(workflow), as)

  private def planIn(answer: JsonNode): ExecutionPlan =
    PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(answer.get("plan").asText()))

  private def compileUpdate(
      workflow: LogicalPlanPojo,
      operatorId: String,
      as: User = owner
  ): (Int, JsonNode) = {
    val body = objectMapper.createObjectNode().put("workflowId", 7).put("executionId", 42)
    body.put("operatorId", operatorId)
    body.set[JsonNode]("logicalPlan", asSent(workflow))
    post("/compile/update", body, as)
  }

  "POST /compile/run" should "answer the plan of the execution that the request names" in {
    val (text, limit) = (textOp("north\nsouth"), limitOp(1))
    val request = planRequest(chain(text, limit)).put("warehouse", "my-warehouse")

    val (status, answer) = post("/compile/run", request, owner)

    status shouldBe 200
    val ExecutionPlan(context, plan, replay, replayLog, namespace) = planIn(answer)
    context.workflowId shouldBe WorkflowIdentity(7)
    context.executionId shouldBe ExecutionIdentity(42)
    context.warehouse shouldBe Some("my-warehouse")
    context.workflowSettings.dataTransferBatchSize shouldBe 100
    context.workflowSettings.executionMode shouldBe ExecutionMode.MATERIALIZED
    context.workflowSettings.outputPortsNeedingStorage.map(_.opId.logicalOpId) shouldBe
      Set(limit.operatorIdentifier)
    plan.operators.map(_.id.logicalOpId) shouldBe
      Set(text.operatorIdentifier, limit.operatorIdentifier)
    // what the Dashboard Service adds
    (context.costHints, replay, replayLog, namespace) shouldBe ((Map.empty, None, None, None))
  }

  it should "look up what the workflow names with the access of the user" in {
    val scan = wholeFileScanOp(privateDatasetFilePath)
    val udf = udfReading("/dataset/owner@test.com/private_dataset/v1")
    val workflow = chain(scan, udf)

    val (ownersStatus, plan) = compile(workflow, as = owner)
    ownersStatus shouldBe 200
    planIn(plan).plan
      .getPhysicalOpsOfLogicalOp(scan.operatorIdentifier)
      .head
      .inputs
      .files
      .map(_.address) shouldBe Seq(
      s"s3://texera-dataset/$privateDatasetRepositoryName/$privateDatasetVersionHash/notes.txt"
    )
    planIn(plan).plan
      .getPhysicalOpsOfLogicalOp(udf.operatorIdentifier)
      .head
      .repositoryMounts shouldBe
      Some(
        RepositoryMounts(
          Set(RepositoryMounts.locator(privateDatasetRepositoryName, privateDatasetVersionHash))
        )
      )

    val (othersStatus, errors) = compile(workflow, as = otherUser)
    othersStatus shouldBe 400
    errors.get("operatorErrors").fieldNames().asScala.toList shouldBe
      List(scan.operatorIdentifier.id, udf.operatorIdentifier.id)
    errors.toString should not include privateDatasetRepositoryName
    errors.toString should not include privateDatasetVersionHash
  }

  it should "not tell a file or a version that the user may not read from one that is not there" in {
    def errorOf(operator: LogicalOp, name: String, as: User): String = {
      val (status, answer) = compile(chain(operator), as)
      status shouldBe 400
      val error = answer.get("operatorErrors").get(operator.operatorIdentifier.id)
      error.get("message").asText().replace(name, "<name>")
    }
    val version = "/dataset/owner@test.com/private_dataset/v1"
    val file = s"$version/notes.txt"

    errorOf(wholeFileScanOp(file), file, otherUser) shouldBe
      errorOf(wholeFileScanOp(s"$version.2/notes.txt"), s"$version.2/notes.txt", otherUser)
    errorOf(fileLister(version), version, otherUser) shouldBe
      errorOf(fileLister(s"$version.2"), s"$version.2", otherUser)
  }

  it should "answer the error of each operator, as the compile of the editor does" in {
    val scan = wholeFileScanOp("/does/not/exist.txt")

    val (status, answer) = compile(chain(scan, limitOp(1)))

    status shouldBe 400
    answer.get("code").asInt() shouldBe 400
    answer.get("message").asText() should include("does not compile")
    answer.has("plan") shouldBe false
    val error = answer.get("operatorErrors").get(scan.operatorIdentifier.id)
    error.get("type").get("name").asText() shouldBe "COMPILATION_ERROR"
    error.get("message").asText() should include("exist.txt")
    error.get("operatorId").asText() shouldBe scan.operatorIdentifier.id
  }

  it should "say why a workflow that is not one has no plan" in {
    val (first, second) = (limitOp(1), limitOp(2))
    val circle = chain(first, second).copy(links = List(link(first, second), link(second, first)))

    val (status, answer) = compile(circle)

    status shouldBe 400
    answer.get("message").asText() should not be empty
    answer.has("operatorErrors") shouldBe false
  }

  it should "refuse a workflow that compiles, but cannot be executed" in {
    val withoutOperators = planRequest(chain())
    val withEmptyBatches = planRequest(chain(textOp("north")))
    withEmptyBatches.withObject("/settings").put("dataTransferBatchSize", 0)

    Seq(
      withoutOperators -> "The plan has no operators.",
      withEmptyBatches -> "The plan has a batch size of 0, but needs at least 1."
    ).foreach {
      case (request, message) =>
        val (status, answer) = post("/compile/run", request, owner)
        (status, answer.get("message").asText()) shouldBe ((400, message))
    }
  }

  it should "refuse a request without a workflow, or without settings" in {
    Seq("logicalPlan", "settings").foreach { field =>
      val request = planRequest(chain(textOp("north")))
      request.remove(field)
      val (status, answer) = post("/compile/run", request, owner)
      status shouldBe 400
      answer.get("message").asText() should include(field)
    }
  }

  it should "answer 401 to a request that carries no logged-in user" in {
    resources
      .target("/compile/run")
      .request(MediaType.APPLICATION_JSON)
      .post(Entity.json(planRequest(chain(textOp("north"))).toString))
      .getStatus shouldBe 401
  }

  "POST /compile/update" should "answer what the changed operator executes from then on" in {
    val limit = limitOp(5)

    val (status, answer) =
      compileUpdate(chain(textOp("north"), limit), limit.operatorIdentifier.id)

    status shouldBe 200
    val update = OperatorUpdate.fromJson(answer.get("update").asText())
    update.executionId shouldBe ExecutionIdentity(42)
    update.opId.logicalOpId shouldBe limit.operatorIdentifier
    update.opExecInitInfo match {
      case OpExecWithClassName(_, description) =>
        objectMapper.readTree(description).get("limit").asInt() shouldBe 5
      case other => fail(s"unexpected executor: $other")
    }
  }

  it should "look up what the changed operator names with the access of the user" in {
    val udf = udfReading("/dataset/owner@test.com/private_dataset/v1")
    val workflow = chain(textOp("north"), udf)

    val (ownersStatus, _) = compileUpdate(workflow, udf.operatorIdentifier.id, as = owner)
    ownersStatus shouldBe 200

    val (othersStatus, answer) = compileUpdate(workflow, udf.operatorIdentifier.id, as = otherUser)
    othersStatus shouldBe 400
    answer.get("message").asText() should include("private_dataset/v1")
  }

  it should "say why an operator cannot be changed" in {
    val text = textOp("north")

    val (status, answer) = compileUpdate(chain(text), text.operatorIdentifier.id)

    status shouldBe 400
    answer.get("code").asInt() shouldBe 400
    answer.get("message").asText() should include("does not support reconfiguration")
  }
}
