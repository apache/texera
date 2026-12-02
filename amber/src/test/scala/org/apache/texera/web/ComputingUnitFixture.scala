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
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  ExecutionLogStore,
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
import org.apache.texera.amber.core.workflow.{PortIdentity, WorkflowContext, WorkflowSettings}
import org.apache.texera.amber.engine.common.AmberSerdeTestSupport
import org.apache.texera.amber.engine.e2e.TestUtils
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.sleep.SleepOpDesc
import org.apache.texera.amber.operator.source.scan.text.TextInputSourceOpDesc
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.util.HeaderField
import org.apache.texera.common.compiler.model.LogicalLink
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.InMemoryApi.authorizationOf
import org.apache.texera.web.auth.ComputingUnitToken
import org.apache.texera.web.model.websocket.request.TexeraWebSocketRequest
import org.apache.texera.web.resource.{
  PlanExecutionResource,
  SyncExecutionRequest,
  SyncExecutionResource,
  WorkflowWebsocketResource
}
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.{Failed, Outcome, TestSuite}

import java.lang.reflect.Proxy
import java.util.concurrent.ConcurrentLinkedQueue
import javax.websocket.{RemoteEndpoint, Session}
import scala.jdk.CollectionConverters._

/**
  * A computing unit with its engine, which has no database, and those who use it: the Dashboard Service,
  * which has it execute workflows, and a user in the workspace with their agent.
  *
  * A test fails if anything asked for the database meanwhile, also if that went on without an answer.
  */
trait ComputingUnitFixture
    extends TestSuite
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
  protected val cuid = 98325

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

  /**
    * Does what an execution needs before it starts, as the Dashboard Service does, and answers the token
    * with which it signs in to the catalog. None where nobody signs in.
    */
  protected def prepare(context: WorkflowContext): Option[String] = {
    new IcebergExecutionNamespaces().create(context.executionId, warehouse = None)
    None
  }

  /** The workspace of the user, who has the workflow `id` open. */
  protected class Workspace(id: Int) {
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
        links: List[LogicalLink] = List(),
        settings: WorkflowSettings = WorkflowSettings()
    ): Execution = {
      val context =
        new WorkflowContext(WorkflowIdentity(id), ExecutionIdentity(executionId), settings)
      val request = objectMapper
        .createObjectNode()
        .put("plan", TestUtils.planOf(operators, links, context))
        .put("computingUnitId", cuid)
      prepare(context).foreach(request.put("catalogToken", _))
      val dashboardService = ComputingUnitToken.of(authorizationOf(user), cuid)
      unit.postWith(Some(dashboardService), "/execution/start", request.toString)._1 shouldBe 204
      new Execution(context)
    }

    def close(): Unit = endpoint.myOnClose(session, null)
  }

  protected class Execution(context: WorkflowContext) {
    val identity: ExecutionIdentity = context.executionId
    private val log = VFSURIFactory.createExecutionLogURI(context.workflowId, identity)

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

    /** All statuses in the log. */
    def loggedStatuses: List[String] =
      DocumentFactory
        .openDocument(log)
        ._1
        .asInstanceOf[VirtualDocument[Tuple]]
        .get()
        .map(_.getField[String]("status"))
        .toList

    /** The last status, as the Dashboard Service finds it. */
    def lastStatus: Option[String] = ExecutionLogStore.head(log).flatMap(_.latest).map(_.status)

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

  protected def inWorkspace(workflowId: Int)(test: Workspace => Any): Unit = {
    val workspace = new Workspace(workflowId)
    try test(workspace)
    finally workspace.close()
  }

  protected def linesSource(lines: Int): TextInputSourceOpDesc = {
    val source = new TextInputSourceOpDesc()
    source.setOperatorId("source")
    source.textInput = (1 to lines).map(line => s"line $line").mkString("\n")
    source
  }

  /** Takes `seconds` for each row. It cannot sleep for less than 0 seconds, so it fails then. */
  protected def sleep(seconds: Int): SleepOpDesc = {
    val sleep = new SleepOpDesc()
    sleep.setOperatorId("sleep")
    sleep.sleepTime = seconds
    sleep
  }

  protected def linkTo(operator: LogicalOp): List[LogicalLink] =
    List(
      LogicalLink(
        OperatorIdentity("source"),
        PortIdentity(),
        operator.operatorIdentifier,
        PortIdentity()
      )
    )
}
