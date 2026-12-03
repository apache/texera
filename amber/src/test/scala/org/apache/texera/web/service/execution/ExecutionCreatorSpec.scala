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

package org.apache.texera.web.service.execution

import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.texera.amber.core.executor.{InputFile, OpExecWithCode, OperatorInputs}
import org.apache.texera.amber.core.storage.ExecutionNamespaces
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow._
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.Tables.{OPERATOR_PORT_EXECUTIONS, USER_WAREHOUSE}
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserWarehouseFlavorEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  ComputingUnitUserAccessDao,
  WorkflowComputingUnitDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  ComputingUnitUserAccess,
  User,
  WorkflowComputingUnit,
  WorkflowExecutions
}
import org.apache.texera.web.ExecutionDatabaseTestSupport
import org.apache.texera.web.model.http.request.execution.{
  CreateExecutionRequest,
  ReplayExecutionInfo,
  StartExecutionRequest,
  UpdateExecutionRequest
}
import org.apache.texera.web.service.execution.ExecutionCreator.WorkflowNotCompiled
import org.apache.texera.web.service.execution.WorkflowCompilingClient.{PlanRequest, UpdateRequest}
import org.scalatest.LoneElement

import java.net.URI
import java.sql.Timestamp
import java.util.UUID
import javax.ws.rs.WebApplicationException
import scala.collection.mutable
import scala.jdk.CollectionConverters.CollectionHasAsScala

class ExecutionCreatorSpec
    extends DatabaseFlatSpec
    with ExecutionDatabaseTestSupport
    with LoneElement {

  private val wid = 8100
  private val otherWid = 8101
  private val owner = 8100
  private val stranger = 8101
  private val token = "Bearer token-of-the-user"
  private val requestUri = URI.create("http://texera.example.com:8080/api/executions")

  private var user: User = _
  private var unit: WorkflowComputingUnit = _
  private var latestVersion: Integer = _

  override protected def onBeforeEach(): Unit = {
    user = insertUser(owner, "creator_spec_owner", "creator_spec_owner@example.com")
    insertUser(stranger, "creator_spec_stranger", "creator_spec_stranger@example.com")
    Seq(wid, otherWid).foreach { id =>
      insertWorkflow(id, s"creator_spec_$id")
      insertWorkflowOfUser(owner, id)
      insertWorkflowVersion(id)
    }
    latestVersion = insertWorkflowVersion(wid).getVid
    unit = insertComputingUnit(owner, "creator_spec_unit")
  }

  override protected def cleanup(): Unit = {
    getDSLContext.deleteFrom(USER_WAREHOUSE).execute()
    cleanupWorkflowRecords(
      Seq(wid, otherWid),
      uids = Seq(owner, stranger),
      includeComputingUnits = true
    )
  }

  /**
    * A creator whose steps note that they were done, and whether the execution was recorded by then.
    * The parameters that start with "when" are what happens in a step besides, such as a failure.
    *
    * @param operators the plan that the workflow is compiled to
    */
  private class Deployment(
      whenCompiling: => Unit = (),
      whenLinking: => Unit = (),
      whenMounting: => Unit = (),
      whenStarting: => Unit = (),
      whenCreatingNamespace: => Unit = (),
      whenDroppingNamespace: => Unit = (),
      operators: Set[PhysicalOp] = Set(operator),
      portsToKeep: Set[GlobalPortIdentity] = Set.empty,
      warehousesEnabled: Boolean = false,
      replayLogRoot: Option[URI] = None
  ) {
    val steps: mutable.Buffer[String] = mutable.Buffer()
    val compiled: mutable.Buffer[(PlanRequest, String)] = mutable.Buffer()
    val createdNamespaces: mutable.Buffer[(Long, Option[String])] = mutable.Buffer()
    val droppedNamespaces: mutable.Buffer[(Long, Option[String])] = mutable.Buffer()
    val mounted: mutable.Buffer[(Set[RepositoryMounts], Integer, String)] = mutable.Buffer()
    val started: mutable.Buffer[(WorkflowComputingUnit, StartExecutionRequest, String)] =
      mutable.Buffer()
    val revoked: mutable.Buffer[Long] = mutable.Buffer()

    private def did(step: String): Unit = {
      val recorded = if (executions.isEmpty) "not recorded" else "recorded"
      steps += s"$step ($recorded)"
    }

    private val compiler = new WorkflowCompilingClient {
      override def planFor(request: PlanRequest, authorization: String): String = {
        did("compile")
        compiled += ((request, authorization))
        whenCompiling
        val context = new WorkflowContext(
          WorkflowIdentity(request.workflowId),
          ExecutionIdentity(request.executionId),
          request.settings.copy(outputPortsNeedingStorage = portsToKeep),
          warehouse = request.warehouse
        )
        val plan =
          PhysicalPlan(operators.map(_.copy(executionId = context.executionId)), Set.empty)
        PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(ExecutionPlan(context, plan)))
      }
      override def updateFor(request: UpdateRequest, authorization: String): String = fail()
    }
    private val units = new ComputingUnitClient {
      override def start(
          unit: WorkflowComputingUnit,
          request: StartExecutionRequest,
          authorization: String
      ): Unit = {
        did("start")
        started += ((unit, request, authorization))
        whenStarting
      }
      override def update(
          unit: WorkflowComputingUnit,
          request: UpdateExecutionRequest,
          authorization: String
      ): Unit = fail()
    }

    private val namespaces = new ExecutionNamespaces {
      override def create(executionId: ExecutionIdentity, warehouse: Option[String]): String = {
        did("namespace")
        createdNamespaces += ((executionId.id, warehouse))
        whenCreatingNamespace
        s"execution-${executionId.id}"
      }
      override def drop(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean = {
        did("drop what was there")
        droppedNamespaces += ((executionId.id, warehouse))
        whenDroppingNamespace
        true
      }
      override def dropResults(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean =
        fail("The execution has no results yet.")
    }

    private val creator = new ExecutionCreator(
      compiler,
      costHints = workflowId => Map(s"operator of ${workflowId.id}" -> 1.5),
      linker = (plan, user) => {
        did("link")
        whenLinking
        plan.copy(operators = plan.operators.map(op => op.withInputs(linkedFor(user, op.inputs))))
      },
      mounts = (repositories, cuid, authorization) => {
        did("mount")
        mounted += ((repositories.toSet, cuid, authorization))
        whenMounting
      },
      namespaces,
      access = new CatalogAccess {
        override def grant(plan: ExecutionPlan): Option[String] = {
          did("access")
          Some("token-of-the-execution")
        }
        override def revoke(executionId: ExecutionIdentity): Unit = revoked += executionId.id
      },
      units,
      warehousesEnabled,
      replayLogRoot
    )

    private def linkedFor(user: User, inputs: OperatorInputs): OperatorInputs =
      inputs.copy(files = inputs.files.map(_.copy(url = s"link of ${user.getUid}")))

    def create(request: CreateExecutionRequest, as: User = user): Long =
      creator.create(request, as, token, requestUri).id

    /** The status and message `request` is refused with. */
    def refusalOf(request: CreateExecutionRequest, as: User = user): (Int, String) = {
      val refused = intercept[WebApplicationException](create(request, as))
      (refused.getResponse.getStatus, refused.getMessage)
    }

    def startedPlan: ExecutionPlan =
      PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(started.last._2.plan))
  }

  private def operator: PhysicalOp =
    PhysicalOp.sourcePhysicalOp(
      WorkflowIdentity(wid),
      ExecutionIdentity(1),
      OperatorIdentity("udf"),
      OpExecWithCode("code", "python")
    )

  private def logicalPlan: ObjectNode = {
    val plan = objectMapper.createObjectNode()
    plan.putArray("operators").addObject().put("operatorID", "limit-1").put("limit", "$k")
    plan
  }

  private def request: CreateExecutionRequest =
    CreateExecutionRequest(
      wid,
      unit.getCuid,
      logicalPlan,
      engineVersion = "1.4.0",
      executionName = "first try"
    )

  private def executions: Seq[WorkflowExecutions] =
    workflowExecutionsDao.findAll().asScala.toSeq

  private def userWith(uid: Int): User = {
    val user = new User
    user.setUid(uid)
    user
  }

  private def shareUnit(uid: Int, privilege: PrivilegeEnum): Unit =
    new ComputingUnitUserAccessDao(getDSLContext.configuration())
      .insert(new ComputingUnitUserAccess(unit.getCuid, uid, privilege))

  private def insertWarehouse(uid: Int, name: String): Int = {
    val row = getDSLContext.newRecord(USER_WAREHOUSE)
    row.setUid(uid)
    row.setName(name)
    row.setLakekeeperWarehouseName(s"user-$uid-$name")
    row.setLakekeeperWarehouseId(UUID.randomUUID())
    row.setFlavor(UserWarehouseFlavorEnum.local)
    row.store()
    row.getWhid
  }

  "ExecutionCreator" should "check, compile, record, complete and start, in this order" in {
    val deployment = new Deployment()

    val eid = deployment.create(request)

    deployment.steps.toList shouldBe List(
      "compile (not recorded)",
      "drop what was there (not recorded)",
      "link (recorded)",
      "mount (recorded)",
      "namespace (recorded)",
      "access (recorded)",
      "start (recorded)"
    )
    val execution = executions.loneElement
    execution.getEid.longValue() shouldBe eid
    execution.getVid shouldBe latestVersion
    execution.getUid.intValue() shouldBe owner
    execution.getCuid shouldBe unit.getCuid
    execution.getName shouldBe "first try"
    execution.getEnvironmentVersion shouldBe """{"engine_version":"1.4.0"}"""
    execution.getStatus.intValue() shouldBe 0
    execution.getLogLocation shouldBe null
  }

  it should "compile the workflow as it was sent, with the access of the user" in {
    val deployment = new Deployment()
    val settings = WorkflowSettings(dataTransferBatchSize = 7, ExecutionMode.MATERIALIZED)

    val eid = deployment.create(request.copy(workflowSettings = Some(settings)))

    val (compiled, authorization) = deployment.compiled.loneElement
    compiled shouldBe PlanRequest(wid.toLong, eid, None, settings, logicalPlan)
    authorization shouldBe token
  }

  it should "start the plan of the execution on the unit it was created for" in {
    val deployment = new Deployment()

    val eid = deployment.create(request)

    val (startedOn, start, authorization) = deployment.started.loneElement
    startedOn.getCuid shouldBe unit.getCuid
    start.computingUnitId shouldBe unit.getCuid
    start.catalogToken shouldBe Some("token-of-the-execution")
    authorization shouldBe token
    val plan = deployment.startedPlan
    plan.context.workflowId.id shouldBe wid
    plan.context.executionId.id shouldBe eid
    plan.context.costHints shouldBe Map(s"operator of $wid" -> 1.5)
    plan.replay shouldBe None
    plan.replayLog shouldBe None
    plan.namespace shouldBe Some(s"execution-$eid")
    deployment.createdNamespaces.loneElement shouldBe ((eid, None))
    deployment.droppedNamespaces shouldBe deployment.createdNamespaces
  }

  it should "start the operators with links to their files" in {
    val file = InputFile("dataset:///dataset-1/d4t4/a.csv", "s3://texera-dataset/data/1")
    val scan = operator.withInputs(OperatorInputs(files = Seq(file)))
    val deployment = new Deployment(operators = Set(scan))

    deployment.create(request)

    deployment.startedPlan.plan.operators.loneElement.inputs.files.loneElement shouldBe
      file.copy(url = s"link of $owner")
  }

  it should "have the datasets and models mounted that the operators name" in {
    val named = RepositoryMounts(Set("dataset-1:d4t4", "model-1:m0d3l"))
    val deployment =
      new Deployment(operators = Set(operator.withRepositoryMounts(Some(named))))

    deployment.create(request)

    deployment.mounted.loneElement shouldBe ((Set(named), unit.getCuid, token))
  }

  it should "record where the results and the statistics are, once the unit has started the execution" in {
    val port = GlobalPortIdentity(operator.id, PortIdentity())
    val source = operator.copy(outputPorts =
      Map(port.portId -> ((OutputPort(port.portId), List(), Right(Schema()))))
    )
    def results = getDSLContext.selectFrom(OPERATOR_PORT_EXECUTIONS).fetch().asScala.toSeq

    val refused = new Deployment(
      whenStarting = throw new ServiceClient.Refused(500, "No memory.", objectMapper.missingNode()),
      operators = Set(source),
      portsToKeep = Set(port)
    )
    refused.refusalOf(request) shouldBe (502, "No memory.")
    results shouldBe empty
    executions.loneElement.getRuntimeStatsUri shouldBe null

    val deployment = new Deployment(
      whenStarting = results shouldBe empty,
      operators = Set(source),
      portsToKeep = Set(port)
    )
    val eid = deployment.create(request)
    results.loneElement.getWorkflowExecutionId shouldBe eid
    results.loneElement.getResultUri should startWith(s"vfs:///wid/$wid/eid/$eid/globalportid/")
    workflowExecutionsDao.fetchOneByEid(eid.toInt).getRuntimeStatsUri shouldBe
      s"vfs:///wid/$wid/eid/$eid/runtimestatistics"
  }

  it should "keep where e-mails link to only when the user wants them" in {
    new Deployment().create(request)
    executions.loneElement.getEmailLinkBase shouldBe null

    val eid = new Deployment().create(request.copy(emailNotificationEnabled = true))
    workflowExecutionsDao.fetchOneByEid(eid.toInt).getEmailLinkBase shouldBe
      "http://texera.example.com:8080/"
  }

  it should "give an execution without a name the name of the database" in {
    new Deployment().create(request.copy(executionName = ""))

    executions.loneElement.getName shouldBe "Untitled Execution"
  }

  // ---- access ----

  it should "refuse a user who may not read the workflow" in {
    val deployment = new Deployment()
    shareUnit(stranger, PrivilegeEnum.WRITE)

    deployment.refusalOf(request, as = userWith(stranger)) shouldBe
      (403, s"You have no access to workflow $wid.")

    deployment.steps shouldBe empty
    executions shouldBe empty
  }

  it should "refuse a workflow that does not exist" in {
    new Deployment().refusalOf(request.copy(wid = 999999))._1 shouldBe 403
  }

  it should "let a user with read access to the workflow execute it on a unit of their own" in {
    insertWorkflowUserAccess(stranger, wid, PrivilegeEnum.READ)
    val ownUnit = insertComputingUnit(stranger, "creator_spec_strangers_unit")

    new Deployment().create(request.copy(computingUnitId = ownUnit.getCuid), userWith(stranger))

    executions.loneElement.getUid.intValue() shouldBe stranger
  }

  it should "refuse a user who may not write to the computing unit" in {
    insertWorkflowUserAccess(stranger, wid, PrivilegeEnum.WRITE)
    val deployment = new Deployment()
    val refusal = (403, s"You have no write access to computing unit ${unit.getCuid}.")

    deployment.refusalOf(request, as = userWith(stranger)) shouldBe refusal
    shareUnit(stranger, PrivilegeEnum.READ)
    deployment.refusalOf(request, as = userWith(stranger)) shouldBe refusal

    deployment.steps shouldBe empty
    executions shouldBe empty
  }

  it should "refuse a computing unit that does not exist, or is terminated" in {
    val deployment = new Deployment()
    deployment.refusalOf(request.copy(computingUnitId = 999999))._1 shouldBe 403

    unit.setTerminateTime(new Timestamp(System.currentTimeMillis()))
    new WorkflowComputingUnitDao(getDSLContext.configuration()).update(unit)
    deployment.refusalOf(request) shouldBe
      (409, s"Computing unit ${unit.getCuid} is terminated.")

    deployment.steps shouldBe empty
    executions shouldBe empty
  }

  // ---- the request ----

  it should "refuse a request without a workflow" in {
    val deployment = new Deployment()
    val notAWorkflow = objectMapper.createArrayNode()

    deployment.refusalOf(null)._1 shouldBe 400
    deployment.refusalOf(request.copy(logicalPlan = null))._1 shouldBe 400
    deployment.refusalOf(request.copy(logicalPlan = notAWorkflow))._1 shouldBe 400

    deployment.steps shouldBe empty
  }

  it should "write into the warehouse of the user that the request names" in {
    val whid = insertWarehouse(owner, "mine")
    val deployment = new Deployment(warehousesEnabled = true)

    deployment.create(request.copy(warehouseId = Some(whid)))

    val warehouse = Some(s"user-$owner-mine")
    deployment.compiled.loneElement._1.warehouse shouldBe warehouse
    deployment.createdNamespaces.loneElement._2 shouldBe warehouse
    deployment.droppedNamespaces.loneElement._2 shouldBe warehouse
    executions.loneElement.getWhid.intValue() shouldBe whid
  }

  it should "refuse the warehouse of another user" in {
    val whid = insertWarehouse(stranger, "theirs")
    val deployment = new Deployment(warehousesEnabled = true)

    deployment.refusalOf(request.copy(warehouseId = Some(whid)))._1 shouldBe 400

    deployment.steps shouldBe empty
    executions shouldBe empty
  }

  it should "refuse a name that the database does not take, before it compiles" in {
    val deployment = new Deployment()

    deployment.refusalOf(request.copy(executionName = "x" * 129)) shouldBe
      (400, "The name of an execution can have at most 128 characters.")
    deployment.steps shouldBe empty

    deployment.create(request.copy(executionName = "x" * 128))
    executions.loneElement.getName should have length 128
  }

  // ---- replay ----

  it should "say in the row and in the plan where the replay log goes, when logs are kept" in {
    val deployment = new Deployment(replayLogRoot = Some(URI.create("file:/logs/")))

    val eid = deployment.create(request)

    val log = s"file:/logs/$wid/$eid/"
    executions.loneElement.getLogLocation shouldBe log
    deployment.startedPlan.replayLog shouldBe Some(URI.create(log))
  }

  it should "replay the log of an earlier execution of the workflow" in {
    val earlier =
      insertWorkflowExecution(latestVersion, owner, logLocation = Some("file:///logs/earlier/"))
    val deployment = new Deployment()

    deployment.create(
      request.copy(replayFromExecution =
        Some(ReplayExecutionInfo(earlier.getEid.longValue(), "interaction-3"))
      )
    )

    deployment.startedPlan.replay shouldBe Some(
      ReplaySource(URI.create("file:///logs/earlier/"), "interaction-3")
    )
  }

  it should "refuse to replay what the workflow has no log of" in {
    val withoutLog = insertWorkflowExecution(latestVersion, owner).getEid.longValue()
    val ofAnotherWorkflow = insertWorkflowExecution(
      insertWorkflowVersion(otherWid).getVid,
      owner,
      logLocation = Some("file:///logs/other/")
    ).getEid.longValue()
    val deployment = new Deployment()

    Seq(withoutLog, ofAnotherWorkflow, 999999L, Long.MaxValue).foreach { eid =>
      deployment.refusalOf(
        request.copy(replayFromExecution = Some(ReplayExecutionInfo(eid, "interaction-3")))
      ) shouldBe (400, s"Workflow $wid has no execution $eid with a replay log.")
    }
    deployment
      .refusalOf(
        request.copy(replayFromExecution = Some(ReplayExecutionInfo(withoutLog, " ")))
      )
      ._1 shouldBe 400
    deployment.steps shouldBe empty
  }

  // ---- failures ----

  it should "create no execution of a workflow with errors, and say which operators have them" in {
    val errors = objectMapper.createObjectNode()
    errors.put("message", "1 operator has an error.")
    errors.putObject("operatorErrors").putObject("limit-1").put("message", "no input")
    val deployment = new Deployment(
      whenCompiling = throw new ServiceClient.Refused(400, "1 operator has an error.", errors)
    )

    val refused = intercept[WorkflowNotCompiled](deployment.create(request))

    refused.getResponse.getStatus shouldBe 400
    refused.getMessage shouldBe "1 operator has an error."
    refused.operatorErrors shouldBe errors.get("operatorErrors")
    deployment.steps.toList shouldBe List("compile (not recorded)")
    executions shouldBe empty
  }

  it should "create no execution of a workflow that has an error, but no operator with one" in {
    val error = objectMapper.createObjectNode().put("message", "The links form a cycle.")
    val deployment =
      new Deployment(whenCompiling = throw new ServiceClient.Refused(400, "a cycle", error))

    intercept[WorkflowNotCompiled](deployment.create(request)).operatorErrors shouldBe
      objectMapper.createObjectNode()
    executions shouldBe empty
  }

  it should "create no execution when the workflow could not be compiled for another reason" in {
    val noAnswer = objectMapper.missingNode()
    def statusWhen(failure: => Nothing): Int = {
      val status = new Deployment(whenCompiling = failure).refusalOf(request)._1
      executions shouldBe empty
      status
    }

    statusWhen(throw new ServiceClient.Refused(500, "broken", noAnswer)) shouldBe 502
    statusWhen(throw new ServiceClient.Unanswered(timedOut = false, "not there", null)) shouldBe 503
    statusWhen(throw new ServiceClient.Unanswered(timedOut = true, "too slow", null)) shouldBe 504
    statusWhen(throw new IllegalStateException("no plan")) shouldBe 500
  }

  it should "record the execution as failed and say why when the unit does not start it" in {
    val noAnswer = objectMapper.missingNode()
    def refusalWhen(failure: => Nothing): (Int, String) = {
      val deployment = new Deployment(whenStarting = failure)
      val refusal = deployment.refusalOf(request)
      // A unit that only answered too late may have started it, and says so in its log.
      deployment.revoked shouldBe empty
      val failed = executions.loneElement
      failed.getStatus.intValue() shouldBe 4
      failed.getLastUpdateTime should not be null
      failed.getRuntimeStatsUri shouldBe null
      workflowExecutionsDao.deleteById(failed.getEid)
      refusal
    }

    refusalWhen(throw new ServiceClient.Refused(500, "out of memory", noAnswer)) shouldBe
      (502, "out of memory")
    refusalWhen(
      throw new ServiceClient.Refused(409, "Execution 43 was started.", noAnswer)
    ) shouldBe
      (409, "Execution 43 was started.")
    refusalWhen(
      throw new ServiceClient.Unanswered(timedOut = false, "The unit is not there.", null)
    ) shouldBe (503, "The unit is not there.")
    refusalWhen(
      throw new ServiceClient.Unanswered(timedOut = true, "The unit is too slow.", null)
    ) shouldBe (504, "The unit is too slow.")
  }

  it should "record the execution as failed and not start it when its plan cannot be completed" in {
    val deployment =
      new Deployment(whenLinking = throw new IllegalStateException("The file is gone."))

    deployment.refusalOf(request) shouldBe (500, "The file is gone.")

    deployment.steps.last shouldBe "link (recorded)"
    executions.loneElement.getStatus.intValue() shouldBe 4
  }

  it should "record the execution as failed and say why when a dataset cannot be mounted" in {
    val noAnswer = objectMapper.missingNode()
    val deployment = new Deployment(
      whenMounting = throw new ServiceClient.Refused(503, "Mounting is not enabled.", noAnswer)
    )

    deployment.refusalOf(request) shouldBe (502, "Mounting is not enabled.")

    deployment.steps.last shouldBe "mount (recorded)"
    executions.loneElement.getStatus.intValue() shouldBe 4
  }

  it should "start an execution all the same when what was there before cannot be dropped" in {
    val deployment =
      new Deployment(whenDroppingNamespace = throw new IllegalStateException("One is left."))

    deployment.create(request)

    deployment.started should have size 1
  }

  it should "record the execution as failed and not start it when it gets no namespace" in {
    val deployment =
      new Deployment(whenCreatingNamespace = throw new IllegalStateException("No catalog."))

    deployment.refusalOf(request) shouldBe (500, "No catalog.")

    deployment.started shouldBe empty
    executions.loneElement.getStatus.intValue() shouldBe 4
  }

  it should "leave the status to a unit that started the execution but did not answer in time" in {
    val running = 1.toShort
    val deployment = new Deployment(whenStarting = {
      val execution = executions.loneElement
      execution.setStatus(running)
      workflowExecutionsDao.update(execution)
      throw new ServiceClient.Unanswered(timedOut = true, "too slow", null)
    })

    deployment.refusalOf(request)._1 shouldBe 504

    executions.loneElement.getStatus shouldBe running
  }
}
