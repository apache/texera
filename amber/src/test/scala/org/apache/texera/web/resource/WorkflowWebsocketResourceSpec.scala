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

import com.fasterxml.jackson.databind.exc.InvalidTypeIdException
import com.google.protobuf.timestamp.Timestamp
import org.apache.texera.amber.clustering.ClusterListener
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.{
  COMPILATION_ERROR,
  EXECUTION_FAILURE
}
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  COMPLETED,
  FAILED
}
import org.apache.texera.amber.operator.limit.LimitOpDesc
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.util.HeaderField
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.SessionState
import org.apache.texera.web.model.websocket.event.{
  PaginatedResultEvent,
  TexeraWebSocketEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.model.websocket.request.{
  HeartBeatRequest,
  ModifyLogicRequest,
  ResultPaginationRequest,
  RetryRequest,
  TexeraWebSocketRequest,
  WorkflowExecuteRequest,
  WorkflowKillRequest
}
import org.apache.texera.web.model.websocket.response.ModifyLogicResponse
import org.apache.texera.web.service.{
  ExecutionQueue,
  ExecutionReconfigurationService,
  ExecutionResultService,
  FullQueue,
  Hold,
  TestQueues,
  WorkflowExecutionService,
  WorkflowService
}
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.scalamock.scalatest.MockFactory
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import io.reactivex.rxjava3.disposables.Disposable

import java.net.URI
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, Future => JFuture}
import javax.websocket.{RemoteEndpoint, Session}
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.{
  CollectionHasAsScala,
  IteratorHasAsScala,
  MapHasAsJava,
  SeqHasAsJava
}

/**
  * Unit tests for the websocket endpoint's message handling.
  *
  * The endpoint itself is thin, but two pieces of it are real logic that nothing else guards:
  *
  *   - the write-access gate on `WorkflowExecuteRequest`. It is the only consumer of the privilege
  *     `myOnOpen` parsed off the handshake, and denying it must both surface an error to the client
  *     and rethrow. Note this branch is unreachable in single-node mode, where
  *     `ServletAwareConfigurator` hard-codes WRITE, but live under Kubernetes where the privilege
  *     comes from the `x-user-computing-unit-access` header.
  *   - the catch-all error mapper, which turns any exception into a `WorkflowFatalError`, routes it
  *     either to the execution's metadata store or (with no execution, a torn-down one, or a run
  *     that is starting) straight to the socket, and
  *     then rethrows so the container sees it too. Both halves are asserted: dropping either the
  *     send or the rethrow would leave the other silently missing. `objectMapper.readValue` runs
  *     INSIDE the guarded region, so an unparseable frame is reported through that same mapper
  *     rather than escaping un-mapped with the client told nothing; both of the mapper's routing
  *     arms are asserted for a parse failure as well as for a handler failure.
  *   - the answer to a `WorkflowExecuteRequest`. The events of a run go to every session and name no
  *     run, so this answer is all that tells a sender which run is its own. It must come for every
  *     such request, exactly once: a sender without one waits until it gives up.
  *   - the three-state distinction every execution-scoped arm has to make: no workflow, a workflow
  *     with no execution yet, and a live execution. `executionService` is a `BehaviorSubject`
  *     created without an initial value, so `getValue` is null until one is published, and reading
  *     it through `workflowStateOpt.map(...)` yields `Some(null)` — a shape that slips past a `case
  *     None` guard and NPEs on the next dereference. The middle state is covered for both
  *     `ModifyLogicRequest` and the `case other` fall-through; it is also the only input that tells
  *     `workflowStateOpt` apart from `executionStateOpt`, so it is what pins each guard's condition.
  *
  * Everything here drives a mocked `javax.websocket.Session` (the pattern `CollaborationResourceSpec`
  * established) and registers a `SessionState` directly, so no real workflow is created.
  *
  * Deliberately not covered, because each would pin an accidental failure rather than a contract:
  *   - `myOnOpen`'s missing-`wid`/`cuid` and bogus-privilege paths, which fail with NPE /
  *     IndexOutOfBounds / IllegalArgumentException. A harmless improvement (a default, or a clear
  *     message) would break such a test.
  *   - `ResultPaginationRequest`'s real payload, which needs a DB; only the request/response
  *     pass-through is asserted here, against a stubbed result service.
  *   - what the mapper itself accepts and rejects, already owned by `TexeraWebSocketRequestSpec`;
  *     the malformed-frame cases here are about the endpoint's handling, not the binding rules.
  */
class WorkflowWebsocketResourceSpec
    extends AnyFlatSpec
    with Matchers
    with MockFactory
    with BeforeAndAfterEach {

  private var resource: WorkflowWebsocketResource = _
  private val registeredSessions = ArrayBuffer[String]()

  override protected def beforeEach(): Unit = {
    resource = new WorkflowWebsocketResource()
  }

  // SessionState's registry is a JVM-global map. Remove only the ids this test registered, so the
  // suite cannot disturb (or be disturbed by) SessionStateSpec running in the same JVM.
  //
  // Best-effort: `getState` throws NoSuchElementException on an id that is already gone, and the
  // myOnClose test removes its own entry by design.
  //
  // This runs the real production teardown — `removeState` disposes the session's rx subscriptions
  // and calls `WorkflowService.disconnect` — rather than swapping in a workflow-less stand-in
  // first. That matters: a swap removes the registry entry but leaves the ORIGINAL state's
  // subscription undisposed, so the mock session stays reachable from the workflow's state store
  // for the life of the JVM. The reason a swap looked necessary is that `disconnect` drops the user
  // count to zero and reaches `AmberRuntime.scheduleCallThroughActorSystem`, whose actor system is
  // null in a unit JVM; the myOnOpen tests take a user count of their own on the service they
  // create precisely so that this call never reaches zero. See `holdWorkflowService`.
  override protected def afterEach(): Unit = {
    registeredSessions.foreach { id =>
      scala.util.Try(SessionState.removeState(id))
      // Checked, not assumed. `removeState` unsubscribes BEFORE it removes, so anything that throws
      // in `unsubscribe` — a user count reaching zero and touching the null actor system being the
      // one that bites here — leaves the mock session in the JVM-global registry for the rest of
      // the run, where a later suite's cluster broadcast would call an expired mock.
      withClue(s"session $id was still registered after afterEach: ") {
        scala.util.Try(SessionState.getState(id)).isFailure shouldBe true
      }
    }
    registeredSessions.clear()
  }

  /**
    * Returns the shared `WorkflowService` for `wid`, creating it if needed, and takes a user count
    * on it that is never released.
    *
    * Two things follow, both wanted. `myOnOpen` must JOIN this instance rather than build its own,
    * which is what makes the identity assertions below meaningful; and the count never reaches zero
    * in `afterEach`, so the real teardown can run without touching a null actor system.
    *
    * The cost is one `WorkflowService` per wid left in `WorkflowService.workflowServiceMapping` with
    * a user count of 1 for the life of the JVM. Nothing test-scoped is reachable from it once the
    * session is removed, and the wid namespace 9701xx is reserved for this suite — note that
    * `getOrCreate` keys that map on the workflow id ALONE (`mkWorkflowStateId`), so a sibling suite
    * reusing one of these ids would silently get this instance back.
    */
  private def holdWorkflowService(wid: Long, cuid: Int): WorkflowService = {
    val service = WorkflowService.getOrCreate(WorkflowIdentity(wid), cuid)
    service.lifeCycleManager.increaseUserCount()
    service
  }

  /**
    * A mocked session. `sent` collects everything the endpoint writes back, which is the only
    * observable for most of these handlers.
    */
  private def mockSession(
      id: String = UUID.randomUUID().toString,
      uid: Option[Int] = None,
      cuAccess: String = PrivilegeEnum.WRITE.name(),
      wid: Long = 1L,
      cuid: Int = 1
  ): (Session, ArrayBuffer[String]) = {
    val sent = ArrayBuffer[String]()

    val async = mock[RemoteEndpoint.Async]
    (async
      .sendText(_: String))
      .expects(*)
      .onCall { (text: String) =>
        sent += text
        null.asInstanceOf[JFuture[Void]]
      }
      .anyNumberOfTimes()

    val properties = new java.util.HashMap[String, Object]()
    properties.put(HeaderField.UserComputingUnitAccess, cuAccess)
    uid.foreach { u =>
      val user = new User()
      user.setUid(Integer.valueOf(u))
      properties.put(classOf[User].getName, user)
    }

    // What `myOnOpen` parses the workflow and computing-unit ids out of.
    val parameters: java.util.Map[String, java.util.List[String]] =
      Map("wid" -> Seq(wid.toString).asJava, "cuid" -> Seq(cuid.toString).asJava).asJava

    val session = mock[Session]
    (() => session.getId).expects().returning(id).anyNumberOfTimes()
    (() => session.getAsyncRemote).expects().returning(async).anyNumberOfTimes()
    (() => session.getUserProperties).expects().returning(properties).anyNumberOfTimes()
    (() => session.getRequestParameterMap).expects().returning(parameters).anyNumberOfTimes()
    (() => session.getRequestURI)
      .expects()
      .returning(new URI("ws://localhost/wsapi/workflow-websocket"))
      .anyNumberOfTimes()

    (session, sent)
  }

  /** Registers a SessionState for `session` and remembers it for cleanup. */
  private def registerState(session: Session, access: PrivilegeEnum): SessionState = {
    val state = new SessionState(session)
    state.setUserComputingUnitAccess(access)
    SessionState.setState(session.getId, state)
    registeredSessions += session.getId
    state
  }

  /**
    * Stands in for a real WorkflowService. Overriding the three subscription members keeps the
    * lifecycle manager out of it: a real `disconnect()` drops the user count to zero and reaches
    * `AmberRuntime.scheduleCallThroughActorSystem`, whose actor system is null in a unit JVM.
    */
  private class TestWorkflowService(
      id: Long,
      queue: ExecutionQueue[WorkflowIdentity] = TestQueues.unlimited()
  ) extends WorkflowService(WorkflowIdentity(id), 1, 10, queue) {
    var initCalls: List[(WorkflowExecuteRequest, Option[User], URI)] = Nil

    /** Runs inside `initExecutionService`, before anything else it does. */
    var onStart: () => Unit = () => ()

    /** Runs when a kill tries to remove a queued run, before the removal. */
    var beforeCancel: () => Unit = () => ()

    /** When set, `initExecutionService` fails before it publishes any execution. */
    var failToStart = false

    /**
      * When set, `initExecutionService` publishes this execution and then fails — the shape a real
      * `executeWorkflow()` failure takes, and the only way to reach the endpoint's catch arm with an
      * execution that did NOT exist when the frame arrived.
      */
    var publishThenFail: Option[WorkflowExecutionService] = None

    /** Replayed to a session that subscribes to the current execution, as the real store does. */
    var replayedOnConnect: Seq[TexeraWebSocketEvent] = Seq.empty

    val results = new StubResultService(workflowId, computingUnitId, stateStore)
    override val resultService: ExecutionResultService = results

    override def connect(onNext: TexeraWebSocketEvent => Unit): Disposable =
      runStartEvents.subscribe { evt: TexeraWebSocketEvent => onNext(evt) }
    override def connectToExecution(onNext: TexeraWebSocketEvent => Unit): Disposable = {
      replayedOnConnect.foreach(onNext)
      Disposable.empty()
    }
    override def disconnect(): Unit = ()

    override def cancelQueuedExecution(): Boolean = {
      beforeCancel()
      super.cancelQueuedExecution()
    }

    override def initExecutionService(
        req: WorkflowExecuteRequest,
        userOpt: Option[User],
        sessionUri: URI,
        releaseSlot: () => Unit
    ): Unit = {
      initCalls = initCalls :+ ((req, userOpt, sessionUri))
      onStart()
      if (failToStart) throw new IllegalStateException("failed while starting the execution")
      publishThenFail.foreach { execution =>
        executionService.onNext(execution)
        throw new IllegalStateException("failed while starting the execution")
      }
    }
  }

  /**
    * The real `handleResultPagination` resolves the latest execution out of the database and opens
    * an Iceberg document; the endpoint's own contribution is only that the request travels in and
    * the returned event travels back out. The echoed fields make both directions observable.
    *
    * The table and schema carry values on purpose. Production ships a companion
    * `PaginatedResultEvent(req, table, schema)` that rebuilds requestID/operatorID/pageIndex FROM the
    * request, so an endpoint that called the service and then constructed its own event would match
    * on those three fields anyway. These two payload fields are the only ones that can only have
    * come from the returned event.
    */
  private class StubResultService(
      workflowId: WorkflowIdentity,
      computingUnitId: Int,
      stateStore: WorkflowStateStore
  ) extends ExecutionResultService(workflowId, computingUnitId, stateStore) {
    var captured: Option[ResultPaginationRequest] = None

    override def handleResultPagination(request: ResultPaginationRequest): TexeraWebSocketEvent = {
      captured = Some(request)
      PaginatedResultEvent(
        request.requestID,
        request.operatorID,
        request.pageIndex,
        List(objectMapper.createObjectNode().put("c", 5)),
        List(new Attribute("c", AttributeType.INTEGER)),
        request.portIndex,
        1
      )
    }
  }

  /**
    * Production only builds an `ExecutionReconfigurationService` inside `executeWorkflow()`, but
    * the field it lands in is a public var, so a test can put a stub there directly. The two
    * `register*` overrides are the seams the service already ships for constructing it without a
    * live `AmberClient` (see `ExecutionReconfigurationServiceSpec`).
    */
  private class CapturingReconfigurationService(stateStore: ExecutionStateStore)
      extends ExecutionReconfigurationService(client = null, stateStore, workflow = null) {
    var captured: Option[ModifyLogicRequest] = None

    override protected def registerWorkerCompletionCallback(): Unit = ()
    override protected def registerCompletionDiffHandler(): Unit = ()

    override def modifyOperatorLogic(request: ModifyLogicRequest): TexeraWebSocketEvent = {
      captured = Some(request)
      // Both fields are derived from the request that arrived, so the response the endpoint
      // forwards proves which request the service actually saw.
      ModifyLogicResponse(
        request.operator.operatorIdentifier.id,
        isValid = true,
        errorMessage = request.operator.asInstanceOf[LimitOpDesc].limit.toString
      )
    }
  }

  /**
    * A real execution, built the way `WorkflowExecutionServiceSpec`/`WorkflowServiceSpec` do:
    * construction does no external work, so the coordinator config and result service can be null.
    * With `engineRunsOn`, it never counts as ended, like a run marked FAILED by a callback error
    * while its engine keeps running.
    */
  private def newExecution(
      engineRunsOn: Boolean = false,
      executionId: Long = 1L
  ): WorkflowExecutionService =
    new WorkflowExecutionService(
      null,
      new WorkflowContext(executionId = ExecutionIdentity(executionId)),
      null,
      executeRequest,
      new ExecutionStateStore(),
      (_: Throwable) => (),
      Integer.valueOf(1), // uid; these tests never resolve a file
      None,
      new URI("vfs:///test")
    ) {
      override def hasEnded: Boolean = !engineRunsOn && super.hasEnded
    }

  /**
    * Frees `full`'s slot on a new thread and returns once the queued run is starting and has
    * published `publishedFirst`, as a real start does before its engine is up. The start continues
    * when the returned latch is released, and publishes `publishedLast`.
    */
  private def holdStart(
      full: FullQueue,
      workflow: TestWorkflowService,
      publishedFirst: Option[WorkflowExecutionService] = None,
      publishedLast: Option[WorkflowExecutionService] = None
  ): (Thread, Hold) = {
    val finish = new Hold
    workflow.onStart = () => {
      publishedFirst.foreach(workflow.executionService.onNext)
      finish.here()
      publishedLast.foreach(workflow.executionService.onNext)
    }
    val starter = new Thread(() => full.releaseHolder())
    starter.start()
    finish.awaitHeld()
    (starter, finish)
  }

  /** The executions a kill reaches, in order. */
  private def recordKills(
      executions: WorkflowExecutionService*
  ): ConcurrentLinkedQueue[WorkflowExecutionService] = {
    val killed = new ConcurrentLinkedQueue[WorkflowExecutionService]()
    executions.foreach(execution =>
      execution.wsInput.subscribe[WorkflowKillRequest]((_, _) => killed.add(execution))
    )
    killed
  }

  /** A session state holding `workflow`, with `execution` published into it when given. */
  private def attach(
      session: Session,
      access: PrivilegeEnum,
      workflow: TestWorkflowService,
      execution: Option[WorkflowExecutionService] = None
  ): SessionState = {
    val state = registerState(session, access)
    state.subscribe(workflow)
    execution.foreach(workflow.executionService.onNext)
    state
  }

  private def executeRequest: WorkflowExecuteRequest =
    objectMapper
      .readValue(
        """{"type":"WorkflowExecuteRequest","executionName":"exec","engineVersion":"v",
          |"logicalPlan":{"operators":[],"links":[],"opsToViewResult":[],"opsToReuseResult":[]},
          |"workflowSettings":{},"emailNotificationEnabled":false,"computingUnitId":1}""".stripMargin,
        classOf[TexeraWebSocketRequest]
      )
      .asInstanceOf[WorkflowExecuteRequest]

  private def frameOf(request: TexeraWebSocketRequest): String =
    objectMapper.writeValueAsString(request)

  /** Shared by the "forwarded" and "no workflow attached" halves of each guarded arm. */
  private val modifyLogicFrame =
    """{"type":"ModifyLogicRequest","operator":{"operatorType":"Limit","limit":7}}"""

  private val paginationFrame =
    """{"type":"ResultPaginationRequest","requestID":"req-77","operatorID":"op-88",
      |"pageIndex":3,"pageSize":25}""".stripMargin

  /** The `type` discriminator of each frame the endpoint wrote back. */
  private def sentTypes(sent: ArrayBuffer[String]): Seq[String] =
    sent.toSeq.map(objectMapper.readTree(_).get("type").asText())

  private def fatalErrorMessages(sent: ArrayBuffer[String]): Seq[String] =
    sent.toSeq
      .map(objectMapper.readTree)
      .filter(_.get("type").asText() == "WorkflowErrorEvent")
      .flatMap(_.get("fatalErrors").elements().asScala)
      .map(_.get("message").asText())

  /** The answers to execute requests: the id of the started run's execution, or why there is none. */
  private def executeAnswers(sent: ArrayBuffer[String]): Seq[Either[String, Long]] =
    sent.toSeq
      .map(objectMapper.readTree)
      .filter(_.get("type").asText() == "WorkflowExecuteResponse")
      .map(answer =>
        Option(answer.get("executionId"))
          .map(_.asLong())
          .toRight(answer.get("errorMessage").asText())
      )

  /** The states sent, with a queued run as "Queued #<position>". */
  private def sentStates(sent: ArrayBuffer[String]): Seq[String] =
    sent.toSeq.map(objectMapper.readTree).collect {
      case event if event.get("type").asText() == "WorkflowStateEvent" =>
        event.get("state").asText()
      case event if event.get("type").asText() == "WorkflowQueuedEvent" =>
        s"Queued #${event.get("position").asInt()}"
    }

  // -- heartbeat ----------------------------------------------------------------

  "myOnMsg" should "answer a heartbeat without needing a workflow" in {
    val (session, sent) = mockSession()
    registerState(session, PrivilegeEnum.WRITE)

    resource.myOnMsg(session, frameOf(HeartBeatRequest()))

    sentTypes(sent) shouldBe Seq("HeartBeatResponse")
  }

  // -- the write-access gate ----------------------------------------------------

  it should "refuse a WorkflowExecuteRequest when the session has no write access" in {
    // READ, not WRITE: the gate must fire before any workflow lookup. The handler both reports the
    // failure to the client AND rethrows, so the container sees it too — assert both halves,
    // because dropping the rethrow (or the send) would leave one of them silently missing.
    val (session, sent) = mockSession(uid = Some(42))
    registerState(session, PrivilegeEnum.READ)

    val ex = intercept[IllegalStateException] {
      resource.myOnMsg(session, frameOf(executeRequest))
    }
    ex.getMessage should include("write access")

    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent", "WorkflowExecuteResponse")
    val errors = objectMapper.readTree(sent.head).get("fatalErrors")
    errors.size() shouldBe 1
    // Every mapped error is stamped COMPILATION_ERROR with a placeholder operator; the frontend's
    // error panel keys on both.
    // The scalapb enum does not serialize as a bare string: it becomes an object, so the client
    // reads `type.name`. Pinning the nested shape is the point — flattening it would break the
    // frontend's error panel silently.
    errors.get(0).get("type").get("name").asText() shouldBe "COMPILATION_ERROR"
    errors.get(0).get("operatorId").asText() shouldBe "unknown operator"
    errors.get(0).get("message").asText() should include("write access")
    errors.get(0).get("details").asText() should not be empty
  }

  it should "refuse a WorkflowExecuteRequest with write access but no workflow attached" in {
    // WRITE, so the gate passes; the request then has nowhere to go. A distinct message is what
    // proves the gate is its own branch rather than the same failure reported twice.
    val (session, sent) = mockSession(uid = Some(42))
    registerState(session, PrivilegeEnum.WRITE)

    val ex = intercept[IllegalStateException] {
      resource.myOnMsg(session, frameOf(executeRequest))
    }
    ex.getMessage should include("workflow is not initialized")

    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent", "WorkflowExecuteResponse")
    fatalErrorMessages(sent).head should include("workflow is not initialized")
  }

  it should "announce Initializing before handing the request to the workflow" in {
    val (session, sent) = mockSession(uid = Some(42))
    val state = registerState(session, PrivilegeEnum.WRITE)
    val workflow = new TestWorkflowService(9101L)
    var sentBeforeStart = Seq.empty[String]
    workflow.onStart = () => sentBeforeStart = sentStates(sent)
    state.subscribe(workflow)

    val request = executeRequest
    resource.myOnMsg(session, frameOf(request))

    // Order matters: the frontend flips its run button on this event, so it has to go out before
    // the (synchronous, potentially slow) init call rather than after it.
    sentStates(sent) shouldBe Seq("Initializing")
    sentBeforeStart shouldBe Seq("Initializing")

    workflow.initCalls should have size 1
    val (forwardedReq, forwardedUser, forwardedUri) = workflow.initCalls.head
    forwardedReq.executionName shouldBe request.executionName
    // The uid is read out of the session's user-properties map; a wrong key would silently
    // degrade every execution to anonymous.
    forwardedUser.map(_.getUid.intValue()) shouldBe Some(42)
    forwardedUri.toString should endWith("/wsapi/workflow-websocket")
  }

  // -- the answer to an execute request -----------------------------------------

  it should "answer an execute request with the id of its execution, to the sender alone" in {
    val workflow = new TestWorkflowService(9128L)
    val (sender, senderSent) = mockSession(uid = Some(42))
    val (other, otherSent) = mockSession(uid = Some(43))
    attach(sender, PrivilegeEnum.WRITE, workflow)
    attach(other, PrivilegeEnum.WRITE, workflow)
    workflow.onStart = () => workflow.executionService.onNext(newExecution(executionId = 57L))

    resource.myOnMsg(sender, frameOf(executeRequest))

    // Last, so that what the sender got before it can be about another run, and what follows is
    // about its own.
    sentTypes(senderSent) shouldBe Seq("WorkflowStateEvent", "WorkflowExecuteResponse")
    executeAnswers(senderSent) shouldBe Seq(Right(57L))
    sentTypes(otherSent) shouldBe Seq("WorkflowStateEvent")
  }

  it should "answer the execute request of a run that waits in the queue only once it has started" in {
    val full = new FullQueue
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9129L, full.queue)
    workflow.onStart = () => workflow.executionService.onNext(newExecution(executionId = 57L))
    attach(session, PrivilegeEnum.WRITE, workflow, Some(newExecution(executionId = 56L)))

    resource.myOnMsg(session, frameOf(executeRequest))
    executeAnswers(sent) shouldBe empty

    full.releaseHolder()
    executeAnswers(sent) shouldBe Seq(Right(57L))
  }

  it should "tell the sender of a waiting run that a newer run took its place" in {
    // The sender would otherwise take the newer run for its own, and could kill it.
    val full = new FullQueue
    val workflow = new TestWorkflowService(9130L, full.queue)
    val (first, firstSent) = mockSession(uid = Some(42))
    val (second, secondSent) = mockSession(uid = Some(43))
    attach(first, PrivilegeEnum.WRITE, workflow)
    attach(second, PrivilegeEnum.WRITE, workflow)
    workflow.onStart = () => workflow.executionService.onNext(newExecution(executionId = 57L))

    resource.myOnMsg(first, frameOf(executeRequest))
    new WorkflowWebsocketResource().myOnMsg(second, frameOf(executeRequest))
    full.releaseHolder()

    executeAnswers(firstSent) shouldBe Seq(Left("a newer run took this run's place"))
    executeAnswers(secondSent) shouldBe Seq(Right(57L))
  }

  it should "tell the sender of a waiting run that it was stopped in the queue" in {
    val full = new FullQueue
    val workflow = new TestWorkflowService(9131L, full.queue)
    val (submitter, submitterSent) = mockSession(uid = Some(42))
    val (killer, _) = mockSession(uid = Some(43))
    attach(submitter, PrivilegeEnum.WRITE, workflow)
    attach(killer, PrivilegeEnum.WRITE, workflow)

    resource.myOnMsg(submitter, frameOf(executeRequest))
    new WorkflowWebsocketResource().myOnMsg(killer, frameOf(WorkflowKillRequest()))

    executeAnswers(submitterSent) shouldBe
      Seq(Left("the run was stopped while it waited in the queue"))
  }

  it should "answer an execute request it refuses, also one that cannot be read, with the reason" in {
    val workflow = new TestWorkflowService(9132L)
    val unreadable = """{"type":"WorkflowExecuteRequest","computingUnitId":"not a number"}"""
    Seq(
      (PrivilegeEnum.READ, frameOf(executeRequest), "write access"),
      (PrivilegeEnum.WRITE, unreadable, "not a number")
    ).foreach {
      case (access, frame, reason) =>
        withClue(s"$reason: ") {
          val (session, sent) = mockSession(uid = Some(42))
          attach(session, access, workflow)

          intercept[Exception](resource.myOnMsg(session, frame))

          executeAnswers(sent) should have size 1
          executeAnswers(sent).head.left.getOrElse("") should include(reason)
        }
    }
    workflow.initCalls shouldBe empty
  }

  // -- the default dispatch arm -------------------------------------------------

  it should "report a runtime command that arrives before any workflow is attached" in {
    // Anything that is not one of the four named requests falls through to `wsInput`, which only
    // exists once an execution has been created. This is the no-workflow state; the workflow-but-no-
    // execution state is the next case, and both have to report the same thing.
    val (session, sent) = mockSession(uid = Some(42))
    registerState(session, PrivilegeEnum.WRITE)

    val ex = intercept[IllegalStateException] {
      resource.myOnMsg(session, """{"type":"WorkflowPauseRequest"}""")
    }
    ex.getMessage should include("workflow execution is not initialized")

    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent")
    fatalErrorMessages(sent).head should include("workflow execution is not initialized")
  }

  it should "report a kill request that arrives before any workflow is attached" in {
    // Reported, not silently dropped like a second Stop: with no workflow, no run ever existed.
    val (session, sent) = mockSession(uid = Some(42))
    registerState(session, PrivilegeEnum.WRITE)

    intercept[IllegalStateException] {
      resource.myOnMsg(session, frameOf(WorkflowKillRequest()))
    }

    fatalErrorMessages(sent).head should include("workflow execution is not initialized")
  }

  it should "hand an unrecognised runtime command to the execution's websocket input" in {
    // The other half of the same arm: with an execution attached the command is forwarded rather
    // than rejected, and the sender's uid rides along with it.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9102L)
    val execution = newExecution()
    attach(session, PrivilegeEnum.WRITE, workflow, Some(execution))

    val received = ArrayBuffer.empty[(TexeraWebSocketRequest, Option[Integer])]
    execution.wsInput.subscribe[TexeraWebSocketRequest]((req, uid) => received += ((req, uid)))

    // A payload-carrying request, deliberately. `WorkflowPauseRequest` is a field-less case class,
    // so its generated equals matches ANY instance: asserting on one would stay green with the
    // deserialized request dropped and a fresh constant forwarded in its place.
    resource.myOnMsg(session, """{"type":"RetryRequest","workers":["worker-a","worker-b"]}""")

    received should have size 1
    received.head._1 shouldBe RetryRequest(Seq("worker-a", "worker-b"))
    // Some(42), not None: None is what a missing user-properties entry yields anyway, so asserting
    // it would be green with the whole uid lookup deleted.
    received.head._2 shouldBe Some(Integer.valueOf(42))
    // Forwarding is the whole handling — nothing goes back to the socket, and no exception escapes.
    sent shouldBe empty
  }

  it should "report a runtime command that arrives with a workflow but no execution" in {
    // The third state of this arm, between the two above: a workflow IS attached, but nothing has
    // published an execution into it yet. `executionService` is a `BehaviorSubject` created without
    // an initial value, so `getValue` is null, and this is the input that pins how the arm reads it:
    // `workflowStateOpt.map(_.executionService.getValue)` would wrap that null into `Some(null)` and
    // walk straight past the `case None` guard that exists to report this very situation, NPEing on
    // `value.wsInput` instead. The message has to be the same one the no-workflow case above
    // produces: the client cannot act on the difference, and an NPE tells it nothing at all.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9107L)
    attach(session, PrivilegeEnum.WRITE, workflow)

    val ex = intercept[IllegalStateException] {
      resource.myOnMsg(session, """{"type":"WorkflowPauseRequest"}""")
    }
    ex.getMessage should include("workflow execution is not initialized")

    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent")
    fatalErrorMessages(sent).head should include("workflow execution is not initialized")
  }

  // -- the computing unit's execution queue (#10065) -----------------------------

  it should "take a run that waits in the queue out of it on a kill request" in {
    // A queued run has no execution to kill; without removing it from the queue, it would start
    // once a slot freed, even though the user stopped it.
    val full = new FullQueue
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9110L, full.queue)
    attach(session, PrivilegeEnum.WRITE, workflow)

    resource.myOnMsg(session, frameOf(executeRequest))
    workflow.initCalls shouldBe empty

    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))
    // No Initializing before the run starts: it would clear the console of the last run. Killed
    // enables the run button again.
    sentStates(sent) shouldBe Seq("Queued #1", "Killed")

    // A second Stop finds nothing to kill and no execution: it is dropped, not shown as failed.
    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))
    sentStates(sent) shouldBe Seq("Queued #1", "Killed")
    fatalErrorMessages(sent) shouldBe empty

    full.releaseHolder()
    workflow.initCalls shouldBe empty
  }

  it should "leave the finished run before a waiting one alone on a second kill request" in {
    // A double click on Stop, or two sessions stopping at once: the second kill finds no queued
    // run, and killing the previous, finished run would overwrite its final state.
    val full = new FullQueue
    val (session, _) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9124L, full.queue)
    val previous = newExecution()
    previous.executionStateStore.metadataStore.updateState(_.withState(COMPLETED))
    attach(session, PrivilegeEnum.WRITE, workflow, Some(previous))
    val killed = recordKills(previous)
    resource.myOnMsg(session, frameOf(executeRequest))

    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))
    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))

    killed shouldBe empty
    workflow.hasRunWaiting shouldBe false
  }

  it should "start a run that waited in the queue once a slot frees" in {
    val full = new FullQueue
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9111L, full.queue)
    attach(session, PrivilegeEnum.WRITE, workflow)

    resource.myOnMsg(session, frameOf(executeRequest))
    workflow.initCalls shouldBe empty

    full.releaseHolder()
    workflow.initCalls should have size 1
    workflow.initCalls.head._2.map(_.getUid.intValue()) shouldBe Some(42)
    sentStates(sent) shouldBe Seq("Queued #1", "Initializing")
  }

  it should "report a run that fails to start after waiting in the queue" in {
    // The request handler returned long ago, so its catch block cannot report the failure, and the
    // previous execution's store was torn down by the start. The failure must be sent directly, or
    // the run stays Queued forever.
    val full = new FullQueue
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9112L, full.queue)
    workflow.failToStart = true
    attach(session, PrivilegeEnum.WRITE, workflow, Some(newExecution()))

    noException should be thrownBy resource.myOnMsg(session, frameOf(executeRequest))
    full.releaseHolder()

    sentTypes(sent) shouldBe Seq(
      "WorkflowQueuedEvent",
      "WorkflowStateEvent",
      "WorkflowErrorEvent",
      "WorkflowExecuteResponse"
    )
    fatalErrorMessages(sent).head should include("failed while starting the execution")
  }

  it should "tell every session of the workflow about a waiting run and its kill" in {
    // All sessions, not just the sender: any session can kill the run, and the sender must not stay
    // Queued after another session killed it.
    val full = new FullQueue
    val workflow = new TestWorkflowService(9115L, full.queue)
    val (submitter, submitterSent) = mockSession(uid = Some(42))
    val (killer, killerSent) = mockSession(uid = Some(43))
    attach(submitter, PrivilegeEnum.WRITE, workflow)
    attach(killer, PrivilegeEnum.WRITE, workflow)

    resource.myOnMsg(submitter, frameOf(executeRequest))
    new WorkflowWebsocketResource().myOnMsg(killer, frameOf(WorkflowKillRequest()))

    Seq(submitterSent, killerSent).foreach(sentStates(_) shouldBe Seq("Queued #1", "Killed"))
  }

  it should "tell every session that a newer run took a waiting run's place" in {
    val full = new FullQueue
    val workflow = new TestWorkflowService(9116L, full.queue)
    val (first, firstSent) = mockSession(uid = Some(42))
    val (second, secondSent) = mockSession(uid = Some(43))
    attach(first, PrivilegeEnum.WRITE, workflow)
    attach(second, PrivilegeEnum.WRITE, workflow)

    resource.myOnMsg(first, frameOf(executeRequest))
    new WorkflowWebsocketResource().myOnMsg(second, frameOf(executeRequest))

    // The newer run takes the first one's queue position. No Killed for the first run: the newer
    // run's Queued already replaces it, and a Killed sent from another thread could arrive after.
    Seq(firstSent, secondSent).foreach(sentStates(_) shouldBe Seq("Queued #1", "Queued #1"))
  }

  it should "hand a command sent while a run that waited is starting to that run" in {
    // The run was dequeued, so the kill cannot remove it. Sent to the execution present when the
    // frame arrived, it would reach the previous run, and the new run would keep going.
    val full = new FullQueue
    val (session, _) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9118L, full.queue)
    val previous = newExecution()
    val next = newExecution()
    attach(session, PrivilegeEnum.WRITE, workflow, Some(previous))
    val killed = recordKills(previous, next)
    resource.myOnMsg(session, frameOf(executeRequest))

    val (starter, finish) = holdStart(full, workflow, publishedLast = Some(next))
    val killer = new Thread(() => resource.myOnMsg(session, frameOf(WorkflowKillRequest())))
    killer.start()
    TestQueues.awaitWaiting(killer)
    finish.release()
    starter.join(10000)
    killer.join(10000)

    killed.asScala.toSeq shouldBe Seq(next)
  }

  it should "hand a kill to the run that left the queue just before the kill could take it out" in {
    // Too late to dequeue, so the kill must reach the starting run, not the previous, finished
    // one; a kill to a finished run is dropped.
    val full = new FullQueue
    val (session, _) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9119L, full.queue)
    val previous = newExecution()
    previous.executionStateStore.metadataStore.updateState(_.withState(COMPLETED))
    val next = newExecution()
    attach(session, PrivilegeEnum.WRITE, workflow, Some(previous))
    val killed = recordKills(previous, next)
    workflow.onStart = () => workflow.executionService.onNext(next)
    resource.myOnMsg(session, frameOf(executeRequest))

    workflow.beforeCancel = () => full.releaseHolder()
    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))

    killed.asScala.toSeq shouldBe Seq(next)
  }

  it should "hand a kill request to a failed run whose engine runs on" in {
    // The engine still holds the slot, and only the kill frees it. A kill to an ended run is
    // dropped instead.
    val (session, _) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9126L)
    val execution = newExecution(engineRunsOn = true)
    execution.executionStateStore.metadataStore.updateState(_.withState(FAILED))
    attach(session, PrivilegeEnum.WRITE, workflow, Some(execution))
    val killed = recordKills(execution)

    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))

    killed.asScala.toSeq shouldBe Seq(execution)
  }

  it should "drop a kill request to a failed run whose engine has stopped" in {
    // Nothing is running; the kill would overwrite the run's Failed with Killed.
    val (session, _) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9127L)
    val execution = newExecution()
    execution.executionStateStore.metadataStore.updateState(_.withState(FAILED))
    attach(session, PrivilegeEnum.WRITE, workflow, Some(execution))
    val killed = recordKills(execution)

    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))

    killed shouldBe empty
  }

  it should "hand a kill request to the execution when no run is waiting" in {
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9113L)
    val execution = newExecution()
    attach(session, PrivilegeEnum.WRITE, workflow, Some(execution))
    val received = ArrayBuffer.empty[WorkflowKillRequest]
    execution.wsInput.subscribe[WorkflowKillRequest]((req, _) => received += req)

    resource.myOnMsg(session, frameOf(WorkflowKillRequest()))

    received should have size 1
    sent shouldBe empty
  }

  // -- reconfiguration ----------------------------------------------------------

  it should "forward a ModifyLogicRequest to the execution's reconfiguration service" in {
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9103L)
    val execution = newExecution()
    val reconfiguration = new CapturingReconfigurationService(execution.executionStateStore)
    execution.executionReconfigurationService = reconfiguration
    attach(session, PrivilegeEnum.WRITE, workflow, Some(execution))

    resource.myOnMsg(session, modifyLogicFrame)

    // The deserialized operator has to arrive intact: asserting only that SOME ModifyLogicResponse
    // came back would stay green with a different (or default) request forwarded.
    val captured = reconfiguration.captured.getOrElse(fail("no request reached the service"))
    captured.operator shouldBe a[LimitOpDesc]
    captured.operator.asInstanceOf[LimitOpDesc].limit shouldBe 7

    sentTypes(sent) shouldBe Seq("ModifyLogicResponse")
    val response = objectMapper.readTree(sent.head)
    // Both values were computed by the stub FROM the request it received, so this pins the whole
    // round trip rather than the shape of a canned reply.
    response.get("opId").asText() shouldBe captured.operator.operatorIdentifier.id
    response.get("errorMessage").asText() shouldBe "7"
  }

  it should "ignore a ModifyLogicRequest that arrives before any workflow is attached" in {
    // The `if (workflowStateOpt.isDefined)` guard, observed false. Without this case the guard could
    // be replaced by `if (true)` and nothing would notice: the `.get` on the empty Option would
    // throw NoSuchElementException, the catch-all would turn it into a WorkflowErrorEvent, and the
    // rethrow would escape — so both assertions here have teeth.
    //
    // Silence is the assertion, and it is what separates this from the next case: with no workflow
    // there is nothing to reconfigure and nothing to say, whereas a workflow whose execution has not
    // started yet is a state the client can act on and is reported.
    val (session, sent) = mockSession(uid = Some(42))
    registerState(session, PrivilegeEnum.WRITE)

    noException should be thrownBy resource.myOnMsg(session, modifyLogicFrame)

    sent shouldBe empty
  }

  it should "report a ModifyLogicRequest that arrives before any execution exists" in {
    // The input that separates `workflowStateOpt.isDefined` from the execution actually being there:
    // a workflow with nothing published into its `executionService`. Reconfiguration needs the
    // execution, not the workflow, so the guard has to be about the execution — reading
    // `executionService.getValue` behind a workflow-shaped guard yields null and NPEs one dereference
    // later. Same message as the `case other` arm, for the same reason.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9108L)
    attach(session, PrivilegeEnum.WRITE, workflow)

    val ex = intercept[IllegalStateException] {
      resource.myOnMsg(session, modifyLogicFrame)
    }
    ex.getMessage should include("workflow execution is not initialized")

    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent")
    fatalErrorMessages(sent).head should include("workflow execution is not initialized")
  }

  // -- pagination ---------------------------------------------------------------

  it should "answer a pagination request with what the result service returns" in {
    val (session, sent) = mockSession()
    val workflow = new TestWorkflowService(9104L)
    attach(session, PrivilegeEnum.WRITE, workflow)

    resource.myOnMsg(session, paginationFrame)

    // Four distinct field values, so the request cannot have been rebuilt from defaults on the way
    // in; the endpoint has to pass the deserialized one straight through.
    val captured =
      workflow.results.captured.getOrElse(fail("no request reached the result service"))
    captured.requestID shouldBe "req-77"
    captured.operatorID shouldBe "op-88"
    captured.pageIndex shouldBe 3
    captured.pageSize shouldBe 25

    sentTypes(sent) shouldBe Seq("PaginatedResultEvent")
    val event = objectMapper.readTree(sent.head)
    event.get("requestID").asText() shouldBe "req-77"
    event.get("operatorID").asText() shouldBe "op-88"
    event.get("pageIndex").asInt() shouldBe 3
    // The other direction, and the half the three fields above cannot see: those are all
    // reconstructible from the request, and production has a `PaginatedResultEvent(req, ...)`
    // companion that does exactly that. The table and schema exist only in the event the service
    // returned, so they are what proves the endpoint forwards the RETURN VALUE.
    event.get("table").get(0).get("c").asInt() shouldBe 5
    event.get("schema").get(0).get("attributeName").asText() shouldBe "c"
  }

  it should "ignore a pagination request that arrives before any workflow is attached" in {
    // `workflowStateOpt.foreach(...)`, observed empty. Replacing that with
    // `workflowStateOpt.get.resultService...` throws NoSuchElementException here, which the
    // catch-all turns into a WorkflowErrorEvent and then rethrows — so both assertions bite.
    val (session, sent) = mockSession()
    registerState(session, PrivilegeEnum.WRITE)

    noException should be thrownBy resource.myOnMsg(session, paginationFrame)

    sent shouldBe empty
  }

  // -- the error mapper and unparseable frames ----------------------------------

  it should "report an unparseable frame instead of letting it escape unmapped" in {
    // A stale or typo'd client sends an id nothing binds to. The mapper's own rejection is already
    // pinned by `TexeraWebSocketRequestSpec`; what this asserts is that the failure travels through
    // the endpoint's error mapper on its way out, exactly like a failure raised by a handler. The
    // rethrow AND the send are both asserted, for the same reason as the write-access gate: losing
    // either one leaves the other silently missing.
    val (session, sent) = mockSession(uid = Some(42))
    registerState(session, PrivilegeEnum.WRITE)

    val ex = intercept[InvalidTypeIdException] {
      resource.myOnMsg(session, """{"type":"NoSuchWebSocketRequest"}""")
    }
    ex.getMessage should include("NoSuchWebSocketRequest")

    // No execution is attached, so the mapper's socket arm is the one that runs.
    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent")
    // The offending id has to reach the client: a generic "bad frame" would leave a stale frontend
    // with nothing to debug against.
    fatalErrorMessages(sent).head should include("NoSuchWebSocketRequest")
  }

  it should "report a frame that fails while a run starts to its sender, not the starting run" in {
    // E.g. a page read that fails because the starting run is clearing the results, or another
    // session's invalid request. Written into the starting run, every session would show it Failed.
    val full = new FullQueue
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9121L, full.queue)
    attach(session, PrivilegeEnum.WRITE, workflow, Some(newExecution()))
    resource.myOnMsg(session, frameOf(executeRequest))
    val next = newExecution()
    val (starter, finish) = holdStart(full, workflow, publishedFirst = Some(next))

    intercept[InvalidTypeIdException] {
      resource.myOnMsg(session, """{"type":"NoSuchWebSocketRequest"}""")
    }
    // Reported while the start is still blocked, so the report did not wait for the start.
    workflow.hasRunWaiting shouldBe true
    finish.release()
    starter.join(10000)

    fatalErrorMessages(sent).head should include("NoSuchWebSocketRequest")
    next.executionStateStore.metadataStore.getState.fatalErrors shouldBe empty
  }

  it should "report a frame that fails while a run waits to its sender, not the run before" in {
    // Written into the previous run, the error would reach every session and show the queued run
    // as failed, re-enabling Run and disabling Kill while it is still queued.
    val full = new FullQueue
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9123L, full.queue)
    val previous = newExecution()
    attach(session, PrivilegeEnum.WRITE, workflow, Some(previous))
    resource.myOnMsg(session, frameOf(executeRequest))

    intercept[InvalidTypeIdException] {
      resource.myOnMsg(session, """{"type":"NoSuchWebSocketRequest"}""")
    }

    fatalErrorMessages(sent).head should include("NoSuchWebSocketRequest")
    previous.executionStateStore.metadataStore.getState.fatalErrors shouldBe empty
  }

  it should "record an unparseable frame in the execution's metadata store when one exists" in {
    // The other half of the mapper, reached by a parse failure rather than a handler failure: with an
    // execution attached the error is written to its metadata store and nothing goes to the socket.
    // Without this case, a fix that reported parse failures by sending directly from the parse site
    // instead of routing them through the mapper would look correct.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9109L)
    val execution = newExecution()
    attach(session, PrivilegeEnum.WRITE, workflow, Some(execution))

    intercept[InvalidTypeIdException] {
      resource.myOnMsg(session, """{"type":"NoSuchWebSocketRequest"}""")
    }

    val errors = execution.executionStateStore.metadataStore.getState.fatalErrors
    errors.map(_.`type`) shouldBe Seq(COMPILATION_ERROR)
    errors.head.message should include("NoSuchWebSocketRequest")
    sent shouldBe empty
  }

  // -- the error mapper's metadata-store arm ------------------------------------

  it should "record a failure in the execution's metadata store, replacing the stale compilation error" in {
    // With an execution attached the mapper writes into its metadata store instead of the socket,
    // and drops any earlier COMPILATION_ERROR so the panel shows one compilation failure at a time.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9105L)
    val execution = newExecution()
    attach(session, PrivilegeEnum.READ, workflow, Some(execution))

    val store = execution.executionStateStore.metadataStore
    // Two seeded errors of two different types. With only the new error in play the filter would
    // have nothing to remove, so deleting it entirely would leave the test green.
    store.updateState(
      _.addFatalErrors(
        WorkflowFatalError(
          COMPILATION_ERROR,
          Timestamp(Instant.now),
          "stale compilation",
          "",
          "op-a"
        ),
        WorkflowFatalError(EXECUTION_FAILURE, Timestamp(Instant.now), "runtime failure", "", "op-b")
      )
    )

    // READ access, so the write-access gate throws inside the try.
    intercept[IllegalStateException] {
      resource.myOnMsg(session, frameOf(executeRequest))
    }

    val errors = store.getState.fatalErrors
    // The unrelated execution failure survives; only the compilation error is superseded.
    errors.map(_.message) should contain("runtime failure")
    errors.map(_.message) should not contain "stale compilation"
    val compilationErrors = errors.filter(_.`type` == COMPILATION_ERROR)
    compilationErrors should have size 1
    compilationErrors.head.message should include("write access")
    // `details` is what the frontend's error panel shows a developer, and it has to be the stack
    // trace, not the message again: naming the throwing frame is what separates
    // `getStackTraceWithAllCauses(err)` from `err.toString` / `err.getMessage`, both of which would
    // satisfy any "is non-empty" check.
    compilationErrors.head.details should include("WorkflowWebsocketResource.myOnMsg")
    // A real clock reading, not `Timestamp.defaultInstance` — the panel orders errors by this.
    compilationErrors.head.timestamp.seconds should be > 0L

    // No WorkflowErrorEvent reaches the socket: this is the arm that replaces its send.
    sentTypes(sent) shouldBe Seq("WorkflowExecuteResponse")
  }

  it should "report a failure on the socket when the execution was torn down" in {
    // A start that tore down the previous execution and then failed leaves that execution current,
    // but its store sends nothing; an error written there would never reach the client.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9120L)
    val execution = newExecution()
    execution.unsubscribeAll()
    attach(session, PrivilegeEnum.READ, workflow, Some(execution))

    intercept[IllegalStateException] {
      resource.myOnMsg(session, frameOf(executeRequest))
    }

    execution.executionStateStore.metadataStore.getState.fatalErrors shouldBe empty
    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent", "WorkflowExecuteResponse")
  }

  it should "report a failure on the socket when a start tore the execution down meanwhile" in {
    // Torn down after the catch block checked, as it writes the error: the store may send nothing.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9122L)
    val execution = newExecution()
    execution.executionStateStore.metadataStore.getStateObservable
      .subscribe(state => if (state.fatalErrors.nonEmpty) execution.unsubscribeAll())
    attach(session, PrivilegeEnum.READ, workflow, Some(execution))

    intercept[IllegalStateException] {
      resource.myOnMsg(session, frameOf(executeRequest))
    }

    execution.isTornDown shouldBe true
    sentTypes(sent) shouldBe Seq("WorkflowErrorEvent", "WorkflowExecuteResponse")
    fatalErrorMessages(sent).head should include("write access")
  }

  it should "report a run that fails to start at once on the socket, not in an execution's store" in {
    // The start tore down the previous execution, whose store sends nothing now, and the client is
    // not yet attached to the execution the start published before failing.
    val (session, sent) = mockSession(uid = Some(42))
    val workflow = new TestWorkflowService(9106L)
    val previous = newExecution()
    val published = newExecution()
    workflow.publishThenFail = Some(published)
    attach(session, PrivilegeEnum.WRITE, workflow, Some(previous))

    noException should be thrownBy resource.myOnMsg(session, frameOf(executeRequest))

    workflow.executionService.getValue shouldBe published
    Seq(previous, published).foreach(
      _.executionStateStore.metadataStore.getState.fatalErrors shouldBe empty
    )
    sentTypes(sent) shouldBe
      Seq("WorkflowStateEvent", "WorkflowErrorEvent", "WorkflowExecuteResponse")
    fatalErrorMessages(sent).head should include("failed while starting the execution")
  }

  // -- session lifecycle --------------------------------------------------------

  "myOnOpen" should "bind the session to the requested workflow, computing unit and privilege" in {
    // Two rows, because one cannot tell a real parse from a constant: the ids differ from each
    // other and from 1, and the privilege differs between rows.
    Seq((970101L, 7, PrivilegeEnum.READ), (970102L, 13, PrivilegeEnum.WRITE)).foreach {
      case (wid, cuid, access) =>
        withClue(s"wid=$wid cuid=$cuid access=$access: ") {
          val (session, sent) = mockSession(cuAccess = access.name(), wid = wid, cuid = cuid)
          // The service this call has to JOIN. Created up front so the assertion below can be about
          // instance identity rather than field values.
          val shared = holdWorkflowService(wid, cuid)
          // Registered before the call so afterEach still cleans up if myOnOpen throws.
          registeredSessions += session.getId

          // A sentinel node count, so the event's payload is pinned to the global the endpoint is
          // supposed to read rather than to 0, which is that global's initializer. Restored in a
          // finally, the way ClusterListenerSpec handles the same var — amber serialises its suites
          // (root build.sbt: `Test / parallelExecution := false`), so the window is this call alone.
          val previousNodeCount = ClusterListener.numWorkerNodesInCluster
          ClusterListener.numWorkerNodesInCluster = 4242
          try resource.myOnOpen(session, null)
          finally ClusterListener.numWorkerNodesInCluster = previousNodeCount

          val state = SessionState.getState(session.getId)
          // The same INSTANCE, not merely the same ids. `WorkflowService.getOrCreate` is what makes
          // one workflow shared by every client that opens it; `new WorkflowService(...)` in its
          // place would satisfy every field assertion below while silently handing each websocket a
          // private workflow of its own — i.e. deleting multi-user collaboration.
          state.getCurrentWorkflowState.getOrElse(
            fail("no workflow bound")
          ) should be theSameInstanceAs shared
          state.getCurrentWorkflowState.map(s => (s.workflowId.id, s.computingUnitId)) shouldBe
            Some((wid, cuid))
          // READ/WRITE, never NONE: NONE is SessionState's own field default, so feeding it would
          // pass with the privilege never being set at all.
          state.getUserComputingUnitAccess shouldBe access

          // Ordered, not merely present. The state event is the "hack to refresh frontend run
          // button state" and has to go out before the workflow subscription is established.
          sentTypes(sent) shouldBe Seq("WorkflowStateEvent", "ClusterStatusUpdateEvent")
          objectMapper.readTree(sent.head).get("state").asText() shouldBe "Uninitialized"
          objectMapper.readTree(sent(1)).get("numWorkers").asInt() shouldBe 4242
        }
    }
  }

  it should "join a workflow that already exists, ignoring the computing unit it was opened with" in {
    // The cached arm of `getOrCreate`, which the rows above never take. `workflowServiceMapping` is
    // keyed on `mkWorkflowStateId(workflowId)` — the workflow id ALONE — so `computingUnitId` is
    // used only when the entry is constructed and is silently dropped for every later opener.
    //
    // This is characterization, not endorsement: a second websocket asking for the same workflow on
    // a DIFFERENT computing unit is bound to the first one's, with nothing reported. Recorded here
    // because it is the behaviour the endpoint actually has, and because the test above cannot see
    // it — both of its rows construct.
    val existing = holdWorkflowService(wid = 970103L, cuid = 5)
    val (session, _) = mockSession(cuAccess = PrivilegeEnum.WRITE.name(), wid = 970103L, cuid = 99)
    registeredSessions += session.getId

    resource.myOnOpen(session, null)

    val bound = SessionState
      .getState(session.getId)
      .getCurrentWorkflowState
      .getOrElse(fail("no workflow bound"))
    // Identity is the assertion, deliberately: it is what pins the cached arm (keying `getOrCreate`
    // on wid+cuid would construct a second service and fail this). The dropped computing unit id is
    // described above but NOT asserted -- pinning it would turn a defect into a contract and make
    // this spec an obstacle to fixing it.
    bound should be theSameInstanceAs existing
  }

  it should "tell a session that opens while a run waits in the queue its place in line" in {
    // Otherwise a reloaded page or a joining collaborator would see the previous run's state, with
    // no way to kill the queued run.
    val wid = 970104L
    val workflow = new TestWorkflowService(wid, new FullQueue().queue)
    // Registered where `getOrCreate` looks, since only this test's own queue puts the run in the
    // queue.
    val services = WorkflowService.workflowServiceMapping
    val key = WorkflowService.mkWorkflowStateId(WorkflowIdentity(wid))
    services.put(key, workflow)
    try {
      val user = new User
      user.setUid(42)
      workflow.submitExecution(executeRequest, Some(user), new URI("vfs:///test"))
      // The previous run's state, replayed first to a joining session and superseded by Queued.
      workflow.replayedOnConnect = Seq(WorkflowStateEvent("Completed"))
      val (session, sent) = mockSession(wid = wid)
      registeredSessions += session.getId

      resource.myOnOpen(session, null)

      sentStates(sent) shouldBe Seq("Uninitialized", "Completed", "Queued #1")
    } finally services.remove(key)
  }

  "myOnClose" should "drop the state registered under that session id" in {
    val (session, _) = mockSession()
    val state = registerState(session, PrivilegeEnum.WRITE)
    SessionState.getState(session.getId) shouldBe state

    resource.myOnClose(session, null)

    // getState throws once the entry is gone, which is how the endpoint's own handlers would fail
    // if a frame arrived after close.
    a[NoSuchElementException] should be thrownBy SessionState.getState(session.getId)
  }
}
