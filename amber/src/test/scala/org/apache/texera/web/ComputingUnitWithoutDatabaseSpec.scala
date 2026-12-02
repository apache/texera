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

package org.apache.texera.web

import com.fasterxml.jackson.databind.JsonNode
import io.dropwizard.Configuration
import io.dropwizard.setup.Bootstrap
import org.apache.pekko.actor.Props
import org.apache.texera.amber.clustering.SingleNodeListener
import org.apache.texera.amber.core.storage.VFSResourceType.{
  CONSOLE_MESSAGES,
  RESULT,
  RUNTIME_STATISTICS
}
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  ExecutionTable,
  ExecutionTables,
  IcebergExecutionNamespaces,
  VFSURIFactory
}
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode.SET_SNAPSHOT
import org.apache.texera.amber.core.workflow.{PortIdentity, WorkflowContext}
import org.apache.texera.amber.engine.common.AmberSerdeTestSupport
import org.apache.texera.amber.engine.e2e.TestUtils
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.sleep.SleepOpDesc
import org.apache.texera.amber.operator.source.scan.text.TextInputSourceOpDesc
import org.apache.texera.amber.operator.udf.java.JavaUDFOpDesc
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.util.HeaderField
import org.apache.texera.common.compiler.model.LogicalLink
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.InMemoryApi.authorizationOf
import org.apache.texera.web.auth.ComputingUnitToken
import org.apache.texera.web.model.websocket.request.{
  ResultPaginationRequest,
  TexeraWebSocketRequest,
  WorkflowKillRequest,
  WorkflowPauseRequest,
  WorkflowResumeRequest
}
import org.apache.texera.web.resource.{
  PlanExecutionResource,
  SyncExecutionRequest,
  SyncExecutionResource,
  WorkflowWebsocketResource
}
import org.apache.texera.web.service.{EndExecutionsOnStop, WorkflowService}
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.{Failed, Outcome}

import java.lang.reflect.Proxy
import java.util.concurrent.ConcurrentLinkedQueue
import javax.websocket.{RemoteEndpoint, Session}
import scala.jdk.CollectionConverters._

/**
  * Executes workflows on a computing unit, which has no database: from the request of the Dashboard
  * Service, over what the user and the agent see of the execution, to what it leaves in its namespace.
  *
  * A test fails if anything asked for the database meanwhile, also if that went on without an answer.
  */
class ComputingUnitWithoutDatabaseSpec
    extends AnyFlatSpec
    with Matchers
    with Eventually
    with AmberSerdeTestSupport {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(60, Seconds), interval = Span(50, Millis))

  /** Where something asked for the database. */
  private val uses = new ConcurrentLinkedQueue[Throwable]

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    testSystem.actorOf(Props[SingleNodeListener](), "cluster-info")
    SqlServer.withoutDatabase {
      val use = ComputingUnitMaster.askedForDatabase()
      uses.add(use)
      use
    }
  }

  override protected def afterAll(): Unit = {
    SqlServer.withoutDatabase(new IllegalStateException("This suite has ended."))
    super.afterAll()
  }

  override def withFixture(test: NoArgTest): Outcome = {
    val outcome = super.withFixture(test)
    Option(uses.poll()).fold(outcome)(Failed("The computing unit asked for the database.", _))
  }

  // The unit remembers what it has started for as long as it runs, and so does this JVM. The ids are
  // those of no other suite.
  private val cuid = 98325

  private val user = {
    val user = new User
    user.setUid(98325)
    user.setName("unit_without_database_user")
    user.setEmail("unit-without-database@example.com")
    user.setRole(UserRoleEnum.REGULAR)
    user
  }

  private val unit = {
    val application = new ComputingUnitMaster
    val bootstrap = new Bootstrap[Configuration](application)
    application.initialize(bootstrap)
    new InMemoryApi(
      bootstrap.getObjectMapper,
      new PlanExecutionResource,
      new SyncExecutionResource
    )
  }

  /** The workspace of the user, who has the workflow `id` open. */
  private class Workspace(id: Int) {
    private val received = new ConcurrentLinkedQueue[JsonNode]
    private val endpoint = new WorkflowWebsocketResource

    private val session: Session = {
      val remote = answering[RemoteEndpoint.Async] {
        case ("sendText", text: String) => received.add(objectMapper.readTree(text)); null
      }
      answering[Session] {
        case ("getId", _) => s"session-of-workflow-$id"
        case ("getRequestParameterMap", _) =>
          Map("wid" -> List(id.toString).asJava, "cuid" -> List(cuid.toString).asJava).asJava
        case ("getUserProperties", _) =>
          Map[String, AnyRef](
            HeaderField.UserComputingUnitAccess -> PrivilegeEnum.WRITE.getLiteral,
            classOf[User].getName -> user
          ).asJava
        case ("getAsyncRemote", _) => remote
      }
    }

    endpoint.myOnOpen(session, null)

    def send(request: TexeraWebSocketRequest): Unit =
      endpoint.myOnMsg(session, objectMapper.writeValueAsString(request))

    def receivedOf(event: String): List[JsonNode] =
      received.asScala.filter(_.path("type").asText() == event).toList

    /** The states that the user has seen an execution in. */
    def statesOf(execution: Execution): List[String] =
      receivedOf("WorkflowStateEvent")
        .filter(_.path("executionId").asLong() == execution.identity.id)
        .map(_.path("state").asText())

    /** Has the unit execute the workflow, as the Dashboard Service does when the user asks for it. */
    def execute(
        executionId: Int,
        operators: List[LogicalOp],
        links: List[LogicalLink] = List()
    ): Execution = {
      val context = new WorkflowContext(WorkflowIdentity(id), ExecutionIdentity(executionId))
      new IcebergExecutionNamespaces().create(context.executionId, warehouse = None)
      val request = objectMapper
        .createObjectNode()
        .put("plan", TestUtils.planOf(operators, links, context))
        .put("computingUnitId", cuid)
      val dashboardService = ComputingUnitToken.of(authorizationOf(user), cuid)
      unit.postWith(Some(dashboardService), "/execution/start", request.toString)._1 shouldBe 204
      new Execution(context)
    }

    def close(): Unit = endpoint.myOnClose(session, null)
  }

  private class Execution(context: WorkflowContext) {
    val identity: ExecutionIdentity = context.executionId

    /** What the agent of the user is answered, once the execution has ended. */
    def awaitAsAgent(): JsonNode = {
      val request = SyncExecutionRequest(identity.id, List(), timeoutSeconds = 60, 10000, 1000)
      val (status, answer) = unit.post(
        s"/execution/${context.workflowId.id}/$cuid/run",
        objectMapper.writeValueAsString(request),
        Some(user)
      )
      status shouldBe 200
      answer
    }

    /** The log, as the Dashboard Service finds it. */
    def loggedStatuses: List[String] =
      DocumentFactory
        .openDocument(VFSURIFactory.createExecutionLogURI(context.workflowId, context.executionId))
        ._1
        .asInstanceOf[VirtualDocument[Tuple]]
        .get()
        .map(_.getField[String]("status"))
        .toList

    /** The tables, as the Dashboard Service finds them. */
    def tables: List[ExecutionTable] =
      ExecutionTables.of(context.workflowId, context.executionId, warehouse = None)
  }

  private def answering[T](
      answers: PartialFunction[(String, Any), Any]
  )(implicit interface: reflect.ClassTag[T]): T =
    Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(interface.runtimeClass),
        (_, method, arguments) =>
          answers
            .applyOrElse(
              (method.getName, Option(arguments).flatMap(_.headOption).orNull),
              (call: (String, Any)) => fail(s"The unit called ${call._1} unexpectedly.")
            )
            .asInstanceOf[AnyRef]
      )
      .asInstanceOf[T]

  private def inWorkspace(workflowId: Int)(test: Workspace => Any): Unit = {
    val workspace = new Workspace(workflowId)
    try test(workspace)
    finally workspace.close()
  }

  private def linesSource(lines: Int): TextInputSourceOpDesc = {
    val source = new TextInputSourceOpDesc()
    source.setOperatorId("source")
    source.textInput = (1 to lines).map(line => s"line $line").mkString("\n")
    source
  }

  /** Takes `seconds` for each row. It cannot sleep for less than 0 seconds, so it fails then. */
  private def sleep(seconds: Int): SleepOpDesc = {
    val sleep = new SleepOpDesc()
    sleep.setOperatorId("sleep")
    sleep.sleepTime = seconds
    sleep
  }

  private def linkTo(operator: LogicalOp): List[LogicalLink] =
    List(
      LogicalLink(
        OperatorIdentity("source"),
        PortIdentity(),
        operator.operatorIdentifier,
        PortIdentity()
      )
    )

  "A computing unit without a database" should "execute a workflow, show its results, and record all of it" in
    inWorkspace(983251) { workspace =>
      val execution = workspace.execute(9832511, List(linesSource(7)))

      val answer = execution.awaitAsAgent()
      answer.path("success").asBoolean() shouldBe true
      answer.path("state").asText() shouldBe "Completed"
      answer.path("operators").path("source").path("totalRowCount").asInt() shouldBe 7
      workspace.statesOf(execution) shouldBe List("Initializing", "Running", "Completed")

      workspace.send(ResultPaginationRequest("page", "source", pageIndex = 2, pageSize = 5))
      val List(page) = workspace.receivedOf("PaginatedResultEvent"): @unchecked
      page.path("table").elements().asScala.map(_.path("line").asText()).toList shouldBe
        List("line 6", "line 7")
      page.path("totalTuples").asInt() shouldBe 7

      // The end is recorded before the agent is answered, and all else before the end.
      execution.loggedStatuses shouldBe List("READY", "RUNNING", "COMPLETED")
      val tables = execution.tables.groupBy(_.kind)
      tables.keySet shouldBe Set(RESULT, RUNTIME_STATISTICS)
      tables(RESULT).map(table => (table.rowCount, table.outputMode)) shouldBe
        List((7, Some(SET_SNAPSHOT)))
      tables(RUNTIME_STATISTICS).map(_.rowCount).sum should be > 0L
    }

  it should "pause, resume and kill an execution" in
    inWorkspace(983252) { workspace =>
      val execution =
        workspace.execute(9832521, List(linesSource(120), sleep(1)), linkTo(sleep(1)))
      def state: String = workspace.statesOf(execution).last

      eventually(state shouldBe "Running")
      workspace.send(WorkflowPauseRequest())
      eventually(state shouldBe "Paused")
      workspace.send(WorkflowResumeRequest())
      eventually(state shouldBe "Running")
      workspace.send(WorkflowKillRequest())
      state shouldBe "Killed"

      execution.awaitAsAgent().path("state").asText() shouldBe "Killed"
      execution.loggedStatuses shouldBe List("READY", "RUNNING", "PAUSED", "RUNNING", "KILLED")
    }

  it should "put an execution in the place of the one before" in
    inWorkspace(983253) { workspace =>
      val first = workspace.execute(9832531, List(linesSource(120), sleep(1)), linkTo(sleep(1)))
      eventually(workspace.statesOf(first).last shouldBe "Running")
      val second = workspace.execute(9832532, List(linesSource(2)))

      second.awaitAsAgent().path("state").asText() shouldBe "Completed"
      second.loggedStatuses.last shouldBe "COMPLETED"
      workspace.send(ResultPaginationRequest("page", "source", pageIndex = 1, pageSize = 5))
      workspace.receivedOf("PaginatedResultEvent").map(_.path("totalTuples").asInt()) shouldBe List(
        2
      )

      // Nobody can use the first one any more. What it left is for the Dashboard Service to delete.
      eventually(first.loggedStatuses.last shouldBe "KILLED")
      first.tables should not be empty
    }

  it should "fail an execution whose operator cannot be set up" in
    inWorkspace(983254) { workspace =>
      val broken = new JavaUDFOpDesc()
      broken.setOperatorId("broken")
      broken.code = "public class JavaUDFOpExec { this is not Java }"
      val execution = workspace.execute(9832541, List(linesSource(3), broken), linkTo(broken))

      val answer = execution.awaitAsAgent()
      answer.path("state").asText() shouldBe "Failed"
      answer.path("errors").get(0).asText() should include("Error at line")
      workspace.statesOf(execution).last shouldBe "Failed"
      execution.loggedStatuses.last shouldBe "FAILED"
    }

  it should "record the end of an execution when it is stopped itself" in
    inWorkspace(983256) { workspace =>
      val execution =
        workspace.execute(9832561, List(linesSource(120), sleep(1)), linkTo(sleep(1)))
      eventually(workspace.statesOf(execution).last shouldBe "Running")

      new EndExecutionsOnStop(() => WorkflowService.findExecution(execution.identity, cuid)).stop()

      execution.loggedStatuses.last shouldBe "FAILED"
      workspace.statesOf(execution).last shouldBe "Failed"
      workspace.receivedOf("WorkflowErrorEvent").last.toString should include(
        "The computing unit was stopped."
      )
    }

  it should "keep what an operator says about a row that it cannot process" in
    inWorkspace(983255) { workspace =>
      val execution =
        workspace.execute(9832551, List(linesSource(3), sleep(-1)), linkTo(sleep(-1)))

      // The agent does not wait for what the user does about the error.
      val answer = execution.awaitAsAgent()
      answer.path("state").asText() shouldBe "Failed"
      val List(message) = answer
        .path("operators")
        .path("sleep")
        .path("consoleLogs")
        .elements()
        .asScala
        .toList: @unchecked
      message.path("title").asText() should include("timeout value is negative")
      execution.loggedStatuses.last shouldBe "KILLED"
      execution.tables.filter(_.kind == CONSOLE_MESSAGES).map(_.owner) shouldBe List("sleep")
    }
}
