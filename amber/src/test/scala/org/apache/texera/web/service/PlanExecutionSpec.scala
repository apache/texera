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

package org.apache.texera.web.service

import com.fasterxml.jackson.databind.node.ObjectNode
import io.reactivex.rxjava3.subjects.BehaviorSubject
import org.apache.pekko.actor.Props
import org.apache.texera.amber.clustering.SingleNodeListener
import org.apache.texera.amber.core.storage.{ExecutionResultUris, IcebergExecutionNamespaces}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{PhysicalPlanCodec, PortIdentity, WorkflowContext}
import org.apache.texera.amber.engine.common.AmberSerdeTestSupport
import org.apache.texera.amber.operator.TestOperators
import org.apache.texera.amber.operator.limit.LimitOpDesc
import org.apache.texera.amber.operator.source.scan.text.TextInputSourceOpDesc
import org.apache.texera.auth.SessionUser
import org.apache.texera.common.compiler.model.{LogicalLink, LogicalPlanPojo}
import org.apache.texera.common.compiler.{CompileFor, WorkflowCompiler}
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.ExecutionDatabaseTestSupport
import org.apache.texera.web.model.http.request.execution.StartExecutionRequest
import org.apache.texera.web.resource.{
  PlanExecutionResource,
  SyncExecutionRequest,
  SyncExecutionResource,
  SyncExecutionResult
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import scala.jdk.CollectionConverters.CollectionHasAsScala

/**
  * A computing unit with its engine, from the plan that it is sent to the results: what the specs of the
  * single classes replace by something of their own.
  */
class PlanExecutionSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB
    with ExecutionDatabaseTestSupport
    with AmberSerdeTestSupport {

  // Ids of no other suite: they are in the names of the tables, and the unit remembers what it started.
  private val (wid, uid, cuid) = (9601, 9602, 9603)
  private val (firstEid, secondEid) = (960101, 960102)

  private val user: User = new User
  user.setUid(uid)
  private lazy val service = WorkflowService.getOrCreate(WorkflowIdentity(wid), cuid)
  private val namespaces = new IcebergExecutionNamespaces()

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    initializeDBAndReplaceDSLContext()
    testSystem.actorOf(Props[SingleNodeListener](), "cluster-info")
    insertUser(uid, "plan_execution", "plan_execution@example.com")
    insertWorkflow(wid, "plan_execution")
    val version = insertWorkflowVersion(wid)
    insertComputingUnit(uid, "plan_execution", cuidOpt = Some(cuid))
    Seq(firstEid, secondEid).foreach { eid =>
      insertWorkflowExecution(version.getVid, uid, eidOpt = Some(eid), cuidOpt = Some(cuid))
    }
    // Somebody has the workflow open, so that it is not cleaned up.
    service.lifeCycleManager.increaseUserCount()
  }

  override protected def afterAll(): Unit = {
    service.unsubscribeAll()
    service.executionService = BehaviorSubject.create()
    Seq(firstEid, secondEid).foreach(eid => namespaces.drop(ExecutionIdentity(eid), None))
    try closeConnectionPool()
    finally super.afterAll()
  }

  private val text = new TextInputSourceOpDesc
  text.textInput = "a\nb\nc"
  private val limit = new LimitOpDesc

  /** Starts an execution that outputs `rows` lines, as the Dashboard Service does, and waits for it. */
  private def execute(eid: Int, rows: Int): SyncExecutionResult = {
    limit.limit = rows
    val plan = new WorkflowCompiler(
      new WorkflowContext(WorkflowIdentity(wid), ExecutionIdentity(eid)),
      CompileFor.Execution(TestOperators.fixtureFileResolver, _ => fail("nothing is mounted"))
    ).compile(
      LogicalPlanPojo(
        List(text, limit),
        List(
          LogicalLink(
            text.operatorIdentifier,
            PortIdentity(),
            limit.operatorIdentifier,
            PortIdentity()
          )
        ),
        List.empty,
        List.empty
      )
    ).executionPlanOrThrow
    val namespace = namespaces.create(plan.context.executionId, plan.context.warehouse)
    val sent =
      PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(plan.copy(namespace = Some(namespace))))

    new PlanExecutionResource().start(StartExecutionRequest(sent, cuid), new SessionUser(user))

    new SyncExecutionResource().awaitExecution(
      wid,
      cuid,
      SyncExecutionRequest(eid, List(limit.operatorIdentifier.id), 60, 10000, 1000),
      new SessionUser(user)
    )
  }

  private def linesOf(result: SyncExecutionResult): Seq[String] =
    result.operators(limit.operatorIdentifier.id).result match {
      case Some(rows: java.util.List[_]) =>
        rows.asScala.toSeq.map(_.asInstanceOf[ObjectNode].get("line").asText())
      case other => fail(s"there is no result, but $other: $result")
    }

  private def latest: Option[ExecutionIdentity] =
    WorkflowExecutionService.getLatestExecutionId(WorkflowIdentity(wid), cuid)

  "A computing unit" should "execute the plan that it is sent, and clear the execution before" in {
    latest shouldBe None

    val first = execute(firstEid, rows = 2)

    first.state shouldBe "Completed"
    linesOf(first) shouldBe Seq("a", "b")
    // It is the latest one, although a later one has been created.
    latest shouldBe Some(ExecutionIdentity(firstEid))

    val second = execute(secondEid, rows = 1)

    linesOf(second) shouldBe Seq("a")
    latest shouldBe Some(ExecutionIdentity(secondEid))
    ExecutionResultUris.getResultUrisByExecutionId(ExecutionIdentity(firstEid)) shouldBe empty
  }

  it should "not clean a workflow up while an execution of it is started" in {
    // Nobody else has it open, and it would be cleaned up after a second.
    val workflowId = WorkflowIdentity(wid + 90)
    val idle = WorkflowService.getOrCreate(workflowId, cuid, cleanupTimeout = 1)
    def isThere: Boolean = WorkflowService.getAllWorkflowServices.exists(_ eq idle)

    WorkflowService.withService(workflowId, cuid) { service =>
      service should be theSameInstanceAs idle
      // The last session closes.
      idle.lifeCycleManager.increaseUserCount()
      idle.disconnect()
      Thread.sleep(2000)
      isThere shouldBe true
    }
    eventually(timeout(Span(20, Seconds)))(isThere shouldBe false)

    // A start after that has a service that can be found.
    WorkflowService.withService(workflowId, cuid) { service =>
      service should not be theSameInstanceAs(idle)
      WorkflowService.getAllWorkflowServices.exists(_ eq service) shouldBe true
    }
  }
}
