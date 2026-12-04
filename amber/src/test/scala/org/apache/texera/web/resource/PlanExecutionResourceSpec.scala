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

package org.apache.texera.web.resource

import com.fasterxml.jackson.databind.node.ObjectNode
import io.dropwizard.Configuration
import io.dropwizard.setup.Bootstrap
import io.reactivex.rxjava3.subjects.BehaviorSubject
import org.apache.texera.amber.core.executor.{OpExecWithClassName, OpExecWithCode}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{
  ExecutionPlan,
  OperatorUpdate,
  PhysicalOp,
  PhysicalPlan,
  PhysicalPlanCodec,
  RepositoryMounts,
  WorkflowContext
}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.ComputingUnitUserAccessDao
import org.apache.texera.dao.jooq.generated.tables.pojos.{ComputingUnitUserAccess, User}
import org.apache.texera.web.service.{
  EmailNotifier,
  ExecutionReconfigurationService,
  WorkflowEmailNotifier,
  WorkflowExecutionService,
  WorkflowService
}
import org.apache.texera.web.storage.ExecutionStateStore
import org.apache.texera.web.{ComputingUnitMaster, ExecutionDatabaseTestSupport, InMemoryApi}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable

/** What a computing unit does when the Dashboard Service asks it to execute a plan. */
class PlanExecutionResourceSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB
    with ExecutionDatabaseTestSupport {

  // The unit remembers what it has started for as long as it runs, and so does this JVM. The ids are
  // those of no other suite.
  private val wid = 9501
  private val cuid = 9502
  private var nextExecutionId = 950100L
  private def newExecutionId(): Long = {
    nextExecutionId += 1
    nextExecutionId
  }

  private lazy val owner =
    insertUser(9503, "plan_execution_owner", "plan-owner@x.com", Some(UserRoleEnum.REGULAR))
  private lazy val reader =
    insertUser(9504, "plan_execution_reader", "plan-reader@x.com", Some(UserRoleEnum.REGULAR))

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    initializeDBAndReplaceDSLContext()
    insertWorkflow(wid, "Flights")
    insertComputingUnit(owner.getUid, "plan-execution-unit", cuidOpt = Some(cuid))
    new ComputingUnitUserAccessDao(getDSLContext.configuration())
      .insert(new ComputingUnitUserAccess(cuid, reader.getUid, PrivilegeEnum.READ))
  }

  override protected def afterAll(): Unit = {
    try closeConnectionPool()
    finally super.afterAll()
  }

  private val mapper = {
    val application = new ComputingUnitMaster
    val bootstrap = new Bootstrap[Configuration](application)
    application.initialize(bootstrap)
    bootstrap.getObjectMapper
  }

  /** The routes, which note the executions that they are to start, and then do `starting`. */
  private class Routes(starting: => Unit = ()) {
    val started: mutable.Buffer[(ExecutionPlan, Option[EmailNotifier])] = mutable.Buffer()

    private val api = new InMemoryApi(
      mapper,
      new PlanExecutionResource((execution, emailNotifier) => {
        started += ((execution, emailNotifier))
        starting
      })
    )

    def post(path: String, body: ObjectNode, as: Option[User] = Some(owner)): (Int, String) = {
      val (status, answer) = api.post(path, body.put("computingUnitId", cuid).toString, as)
      (status, answer.path("message").asText())
    }

    def start(plan: String, as: Option[User] = Some(owner)): (Int, String) =
      post("/execution/start", objectMapper.createObjectNode().put("plan", plan), as)
  }

  /** The plan of one Python UDF, which reads the datasets of `mounts`. */
  private def planOf(executionId: Long, mounts: String*): String = {
    val udf = PhysicalOp(
      PhysicalOpIdentity(OperatorIdentity("udf"), "main"),
      WorkflowIdentity(wid),
      ExecutionIdentity(executionId),
      OpExecWithCode("# the code", "python")
    ).withRepositoryMounts(Option.when(mounts.nonEmpty)(RepositoryMounts(mounts.toSet)))
    PhysicalPlanCodec.toJson(
      PhysicalPlanCodec.encode(
        ExecutionPlan(
          new WorkflowContext(WorkflowIdentity(wid), ExecutionIdentity(executionId)),
          PhysicalPlan(Set(udf), Set.empty)
        )
      )
    )
  }

  "POST /api/execution/start" should "start the execution of the plan, as one of this unit" in {
    val routes = new Routes
    val executionId = newExecutionId()

    routes.start(planOf(executionId)) shouldBe ((204, ""))

    val Seq((execution, emailNotifier)) = routes.started.toSeq: @unchecked
    execution.context.workflowId shouldBe WorkflowIdentity(wid)
    execution.context.executionId shouldBe ExecutionIdentity(executionId)
    execution.context.cuid shouldBe Some(cuid)
    emailNotifier shouldBe None
  }

  it should "start an execution only once" in {
    val routes = new Routes
    val executionId = newExecutionId()
    routes.start(planOf(executionId))

    routes.start(planOf(executionId)) shouldBe
      ((409, s"Execution $executionId was already started."))
    // Not even after the application has made a new resource, which it does for each request.
    new Routes().start(planOf(executionId))._1 shouldBe 409

    routes.started should have size 1
  }

  it should "not start an execution after a later one of the workflow" in {
    val routes = new Routes(throw new WorkflowService.AlreadyReplaced(ExecutionIdentity(43)))
    routes.start(planOf(newExecutionId())) shouldBe
      ((409, "Execution 43 of this workflow was started in the meantime."))
  }

  it should "answer why it cannot execute a plan that names a dataset" in {
    // Nothing is mounted here, and neither is it on a local unit.
    val routes = new Routes()
    routes.start(planOf(newExecutionId(), "dataset-1:abc")) shouldBe
      ((500, "TEXERA_MOUNT_IN_POD_ROOT is not set in this computing unit."))
    routes.started shouldBe empty
  }

  it should "answer why an execution could not be started" in {
    val routes = new Routes(throw new IllegalStateException("The lake is closed."))
    routes.start(planOf(newExecutionId())) shouldBe ((500, "The lake is closed."))

    val silent = new Routes(throw new NullPointerException())
    silent.start(planOf(newExecutionId())) shouldBe ((500, "java.lang.NullPointerException"))
  }

  it should "send e-mails with links to where the user works, when they want some" in {
    val routes = new Routes
    val request = objectMapper
      .createObjectNode()
      .put("plan", planOf(newExecutionId()))
      .put("emailLinkBase", "http://texera.example.com/")

    routes.post("/execution/start", request)._1 shouldBe 204

    routes.started.head._2.get shouldBe a[WorkflowEmailNotifier]
  }

  it should "refuse what this version cannot execute" in {
    val routes = new Routes
    routes.start("""{"formatVersion": 2}""") shouldBe
      ((400, "The plan is in format version 2, but only version 1 is read."))
    routes.start("a plan")._1 shouldBe 400
    routes.started shouldBe empty
  }

  it should "start nothing for a user who may not execute workflows on the unit" in {
    val routes = new Routes
    routes.start(planOf(newExecutionId()), as = Some(reader)) shouldBe
      ((403, s"You have no write access to computing unit $cuid."))
    routes.start(planOf(newExecutionId()), as = None)._1 shouldBe 401
    routes.started shouldBe empty
  }

  // ---------------------------------------------------------------------------

  private val opId = PhysicalOpIdentity(OperatorIdentity("limit"), "main")

  private def updateOf(executionId: Long): ObjectNode =
    objectMapper
      .createObjectNode()
      .put(
        "update",
        OperatorUpdate(
          ExecutionIdentity(executionId),
          opId,
          OpExecWithClassName("org.example.LimitOpExec", """{"limit":7}"""),
          None
        ).toJson
      )

  /** Runs `body` while the unit has execution `executionId`, whose operators are changed by `change`. */
  private def whileExecuting(executionId: Long)(change: OperatorUpdate => Unit)(
      body: => Unit
  ): Unit = {
    val context =
      new WorkflowContext(WorkflowIdentity(wid), ExecutionIdentity(executionId), cuid = Some(cuid))
    val stateStore = new ExecutionStateStore()
    val execution = new WorkflowExecutionService(
      ExecutionPlan(context, PhysicalPlan(Set.empty, Set.empty)),
      null,
      stateStore,
      _ => ()
    )
    execution.executionReconfigurationService =
      new ExecutionReconfigurationService(client = null, stateStore, workflow = null) {
        override def modifyOperator(update: OperatorUpdate): Unit = change(update)
        override protected def registerWorkerCompletionCallback(): Unit = ()
        override protected def registerCompletionDiffHandler(): Unit = ()
      }
    val service = WorkflowService.getOrCreate(WorkflowIdentity(wid), cuid)
    service.executionService.onNext(execution)
    try body
    finally service.executionService = BehaviorSubject.create()
  }

  "POST /api/execution/update" should "change an operator of the execution" in {
    val executionId = newExecutionId()
    val updates = mutable.Buffer.empty[OperatorUpdate]
    whileExecuting(executionId)(updates += _) {
      new Routes().post("/execution/update", updateOf(executionId)) shouldBe ((204, ""))
    }
    updates.map(update => (update.executionId.id, update.opId)) shouldBe Seq((executionId, opId))
  }

  it should "answer why the operator cannot be changed now" in {
    val executionId = newExecutionId()
    whileExecuting(executionId)(_ => throw new IllegalStateException("It is not paused.")) {
      new Routes().post("/execution/update", updateOf(executionId)) shouldBe
        ((409, "It is not paused."))
      new Routes().post("/execution/update", updateOf(executionId + 1000)) shouldBe
        ((409, s"The computing unit does not have execution ${executionId + 1000} any more."))
      new Routes().post(
        "/execution/update",
        objectMapper.createObjectNode().put("update", """{"formatVersion": 2}""")
      ) shouldBe
        (
          (
            400,
            "The change of an operator is in format version 2, but only version 1 is read."
          )
        )
    }
  }

  it should "change nothing for a user who may not execute workflows on the unit" in {
    val executionId = newExecutionId()
    whileExecuting(executionId)(_ => fail("the operator was changed")) {
      new Routes()
        .post("/execution/update", updateOf(executionId), as = Some(reader))
        ._1 shouldBe 403
    }
  }
}
