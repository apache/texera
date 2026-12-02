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

import com.google.protobuf.timestamp.Timestamp
import io.reactivex.rxjava3.disposables.Disposable
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit
import org.apache.texera.amber.core.executor.OpExecWithClassName
import org.apache.texera.amber.core.storage.IcebergExecutionNamespaces
import org.apache.texera.amber.core.virtualidentity.{
  EmbeddedControlMessageIdentity,
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{
  ExecutionPlan,
  PhysicalOp,
  PhysicalPlan,
  PhysicalPlanCodec,
  ReplaySource,
  WorkflowContext
}
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.EXECUTION_FAILURE
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.coordinator.CoordinatorConfig
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  COMPLETED,
  FAILED,
  RUNNING
}
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.{
  FaultToleranceConfig,
  StateRestoreConfig
}
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.web.{ExecutionDatabaseTestSupport, WebsocketInput}
import org.apache.texera.web.model.websocket.event.{
  TexeraWebSocketEvent,
  WorkflowErrorEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.storage.ExecutionStateStore
import org.apache.texera.web.storage.ExecutionStateStore.updateWorkflowState
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.time.Instant
import scala.collection.mutable

/**
  * Regression guard for the consolidated init-error reporting path (#5921):
  * `WorkflowExecutionService` registers its metadata-store diff handler at
  * construction, so a fatalErrors update -- e.g. the one `errorHandler` records
  * when `executeWorkflow` fails -- surfaces as a `WorkflowErrorEvent` through the
  * normal websocket-event observable.
  *
  * The unused `resultService` is passed as `null` on purpose: construction must stay
  * side-effect-free (all throwing work is in `executeWorkflow`), so a future change
  * that dereferences it during construction would fail here.
  *
  * The suite also owns `unsubscribeAll`, the session-teardown contract. This is what
  * makes the suite carry a TestKit `ActorSystem` and `MockTexeraDB`: the method walks
  * the four runtime services, and `ExecutionStatsService`'s constructor creates its
  * iceberg runtime-statistics table and stamps the URI onto a `workflow_executions`
  * row, so a non-null value for that field cannot be had more cheaply. There is no
  * second home for the test -- one spec file per source class -- and stubbing the
  * services out would leave the four teardown calls unobserved, which is the entire
  * content of the method.
  *
  * The runtime half of `executeWorkflow` (everything from `createAmberRuntime` on) is
  * out of reach here: it builds an `AmberClient` on `AmberRuntime.actorSystem`, which
  * is null outside a started coordinator, and whatever another suite left behind inside
  * the shared serial JVM. It is exercised by the integration suites.
  *
  * Two further gaps are deliberately described and NOT pinned, because a test that
  * froze the current behaviour would cement it:
  *
  *   - A recovery that ends in failure. `createStateEvent` carves out COMPLETED only,
  *     while the flag itself is lowered only by a `WorkflowRecoveryStatus(false)` from
  *     the engine, which an execution that dies mid-recovery need not ever send. Such an
  *     execution reaches FAILED with the flag still raised and is announced as
  *     "Recovering" from then on.
  *
  *   - `ExecutionReconfigurationService.registerWorkerCompletionCallback` discards the
  *     `Disposable` its `registerCallback` returns instead of handing it to
  *     `addSubscription`, so that one callback outlives the teardown below. Not this
  *     class's defect, and not this suite's to pin.
  */
class WorkflowExecutionServiceSpec
    extends TestKit(ActorSystem("WorkflowExecutionServiceSpec"))
    with AnyFlatSpecLike
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB
    with ExecutionDatabaseTestSupport {

  // Distinct from every other suite's ids: the statistics URI is derived from wid/eid and
  // `createDocument` truncates whatever table already sits at it (ExecutionStatsServiceSpec
  // owns 9107/9108).
  private val testUid: Integer = 9207
  private val testWid: Integer = 9207
  private val testEid: Integer = 9208

  /**
    * The computing unit the fixture execution ran on. A different literal from `testWid` on
    * purpose: `getLatestExecutionID(wid, cuid)` binds two bare `Integer`s into one predicate, so a
    * fixture that reused one number for both would make a transposition of the two arguments
    * produce byte-identical SQL.
    */
  private val testCuid: Integer = 9209

  /** A computing unit with no executions, so the cuid leg of the predicate is not vacuous. */
  private val otherCuid: Integer = 9210

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    initializeDBAndReplaceDSLContext()

    insertUser(testUid, "workflow-execution-test-user", s"u$testUid@example.com")
    insertWorkflow(testWid, s"workflow-execution-test-$testWid")
    val version = insertWorkflowVersion(testWid)

    List(testCuid -> "workflow-execution-test-unit", otherCuid -> "workflow-execution-idle-unit")
      .foreach {
        case (cuid, name) => insertComputingUnit(testUid, name, cuidOpt = Some(cuid))
      }

    // `ExecutionStatsService`'s constructor stamps the runtime-statistics URI onto this row,
    // reaching it from the workflow through workflow_version. `cuid` is set because
    // `getLatestExecutionID` matches on it and a NULL cuid matches no value at all.
    insertWorkflowExecution(
      vid = version.getVid,
      uid = testUid,
      eidOpt = Some(testEid),
      cuidOpt = Some(testCuid),
      name = "workflow-execution-test-execution",
      runtimeStatsUri = Some(s"vfs:///wid/$testWid/eid/$testEid/runtimestatistics")
    )
    // The unit has not started this one, or could not.
    insertWorkflowExecution(
      vid = version.getVid,
      uid = testUid,
      eidOpt = Some(testEid + 1),
      cuidOpt = Some(testCuid),
      name = "workflow-execution-test-not-started"
    )
    new IcebergExecutionNamespaces().create(ExecutionIdentity(testEid.longValue()), None)
  }

  override protected def afterAll(): Unit = {
    try {
      TestKit.shutdownActorSystem(system)
    } finally {
      closeConnectionPool()
      super.afterAll()
    }
  }

  private def emptyPlan: ExecutionPlan =
    ExecutionPlan(
      new WorkflowContext(executionId = ExecutionIdentity(testEid.longValue())),
      PhysicalPlan(Set.empty, Set.empty)
    )

  private def buildService(
      store: ExecutionStateStore,
      errorHandler: Throwable => Unit = (_: Throwable) => ()
  ): WorkflowExecutionService =
    new WorkflowExecutionService(emptyPlan, null, store, errorHandler)

  /** Subscribe to the metadata store's websocket-event stream and collect events. */
  private def collectEvents(
      store: ExecutionStateStore
  ): mutable.ArrayBuffer[TexeraWebSocketEvent] = {
    val events = mutable.ArrayBuffer.empty[TexeraWebSocketEvent]
    store.metadataStore.getWebsocketEventObservable.subscribe {
      (evts: Iterable[TexeraWebSocketEvent]) => events ++= evts
    }
    events
  }

  /** A subscription whose only job is to report whether the manager holding it let it go. */
  private final class Tracker {
    var disposed = false
    val disposable: Disposable = Disposable.fromAction(() => disposed = true)
  }

  "WorkflowExecutionService" should
    "surface a recorded fatal error as a WorkflowErrorEvent via the metadata-store handler" in {
    val store = new ExecutionStateStore()
    buildService(store) // registers the diff handler at construction
    val events = collectEvents(store)

    val err =
      WorkflowFatalError(EXECUTION_FAILURE, Timestamp(Instant.now), "boom during init", "", "", "")
    store.metadataStore.updateState(_.addFatalErrors(err))

    val errorEvents = events.collect { case e: WorkflowErrorEvent => e }
    errorEvents should have size 1
    errorEvents.head.fatalErrors should contain(err)
    // The other half of the handler's contract: an update that moves only `fatalErrors` must not
    // also announce a state. `StateStore` filters out updates that change nothing at all, so the
    // guard's whole job is this case -- a write that moves some other field while `state` and
    // `isRecovering` stand still. Without it, recording an error also republishes a redundant
    // WorkflowStateEvent to the session.
    events.collect { case e: WorkflowStateEvent => e } shouldBe empty
  }

  it should "report fatal errors recorded at successive phases through the same handler" in {
    val store = new ExecutionStateStore()
    // Mirror WorkflowService's real errorHandler, which records into the
    // metadata store. This same handler is invoked at every phase (runtime
    // creation, startWorkflow failure), so invoking it repeatedly here stands
    // in for failures arising at different phases.
    val recordError: Throwable => Unit = t =>
      store.metadataStore.updateState(metadataStore =>
        updateWorkflowState(FAILED, metadataStore).addFatalErrors(
          WorkflowFatalError(EXECUTION_FAILURE, Timestamp(Instant.now), t.toString, "", "", "")
        )
      )
    buildService(store, recordError)
    val events = collectEvents(store)

    recordError(new RuntimeException("init phase"))
    recordError(new RuntimeException("runtime phase"))

    val errorEvents = events.collect { case e: WorkflowErrorEvent => e }
    errorEvents should have size 2
    errorEvents.last.fatalErrors.map(_.message) should contain allOf (
      "java.lang.RuntimeException: init phase",
      "java.lang.RuntimeException: runtime phase"
    )
  }

  it should "emit a WorkflowStateEvent when the execution state changes" in {
    val store = new ExecutionStateStore()
    buildService(store)
    val events = collectEvents(store)

    store.metadataStore.updateState(_.withState(RUNNING))

    events.collect { case e: WorkflowStateEvent => e } should not be empty
    // The mirror of the assertion in the fatal-error test: a state-only update must not push an
    // empty WorkflowErrorEvent at the frontend. This is the suite's only update that leaves
    // `fatalErrors` alone, so it is the only place the errors guard can be observed suppressing.
    events.collect { case e: WorkflowErrorEvent => e } shouldBe empty
  }

  it should "report a recovering execution as Recovering instead of as its aggregated state" in {
    // Recovery is a banner the frontend keeps up over whatever the engine is otherwise doing:
    // the execution really is RUNNING throughout, and the three updates are kept apart so that the
    // recovery flag has to carry the second and third events on its own -- the aggregated state
    // does not move with it, and a handler that only watched `state` would go quiet exactly when
    // the banner needs to go up.
    //
    // The flag is driven in BOTH directions on purpose. Raising it is what a guard that merely
    // read `newState.isRecovering` would also do; only clearing it separates that from the
    // `!=` the guard actually needs, and a missing third event is the banner never coming down.
    val store = new ExecutionStateStore()
    buildService(store)
    val events = collectEvents(store)

    store.metadataStore.updateState(_.withState(RUNNING))
    store.metadataStore.updateState(_.withIsRecovering(true))
    store.metadataStore.updateState(_.withIsRecovering(false))

    events.collect { case e: WorkflowStateEvent => e } shouldBe
      Seq(
        WorkflowStateEvent("Running", Some(testEid.longValue())),
        WorkflowStateEvent("Recovering", Some(testEid.longValue())),
        WorkflowStateEvent("Running", Some(testEid.longValue()))
      )
  }

  it should "report the aggregated state of a completed execution still marked as recovering" in {
    // The recovery flag is not cleared on the way to COMPLETED, so without the COMPLETED
    // carve-out a finished execution would be announced as still recovering and the frontend
    // would never take the banner down.
    //
    // COMPLETED is the only sentinel this pins, and deliberately so. `createStateEvent`'s
    // carve-out lists exactly that one terminal state, so an execution that dies mid-recovery
    // (FAILED / KILLED with the flag still raised) is still announced as "Recovering" -- see the
    // note in the class header. Adding FAILED to the expectation here would cement that; adding
    // it to the guard is a production question, not this suite's to answer.
    val store = new ExecutionStateStore()
    buildService(store)
    val events = collectEvents(store)

    store.metadataStore.updateState(_.withState(COMPLETED).withIsRecovering(true))

    events.collect { case e: WorkflowStateEvent => e } shouldBe
      Seq(WorkflowStateEvent("Completed", Some(testEid.longValue())))
  }

  it should "set the engine up with the replay and the replay log of the plan" in {
    final class EngineNotStarted(val config: CoordinatorConfig) extends RuntimeException
    def configOf(plan: ExecutionPlan): CoordinatorConfig = {
      val service =
        new WorkflowExecutionService(plan, null, new ExecutionStateStore(), err => fail(err)) {
          override protected def createAmberRuntime(config: CoordinatorConfig): AmberClient =
            throw new EngineNotStarted(config)
        }
      // What goes wrong with the setup is thrown: it is the answer to the Dashboard Service.
      intercept[EngineNotStarted](service.executeWorkflow()).config
    }

    val (log, earlierLog) = (new URI("file:///logs/7/42/"), new URI("file:///logs/7/41/"))
    configOf(
      emptyPlan.copy(replay = Some(ReplaySource(earlierLog, "Replay_1")), replayLog = Some(log))
    ) shouldBe
      CoordinatorConfig.default.copy(
        stateRestoreConfOpt =
          Some(StateRestoreConfig(earlierLog, EmbeddedControlMessageIdentity("Replay_1"))),
        faultToleranceConfOpt = Some(FaultToleranceConfig(log))
      )
    configOf(emptyPlan) shouldBe CoordinatorConfig.default
  }

  "WorkflowExecutionService.readPlan" should
    "read the execution of a plan, as one of this computing unit" in {
    val limit = PhysicalOp(
      PhysicalOpIdentity(OperatorIdentity("limit"), "main"),
      emptyPlan.context.workflowId,
      emptyPlan.context.executionId,
      OpExecWithClassName("org.example.LimitOpExec", "")
    )
    val sent = emptyPlan.copy(
      plan = PhysicalPlan(Set(limit), Set.empty),
      replay = Some(ReplaySource(new URI("file:///logs/7/41/"), "Replay_1")),
      replayLog = Some(new URI("file:///logs/7/42/"))
    )

    val read = WorkflowExecutionService.readPlan(
      PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(sent)),
      Some(testCuid)
    )

    read.context.executionId shouldBe sent.context.executionId
    read.context.cuid shouldBe Some(testCuid)
    (read.replay, read.replayLog) shouldBe ((sent.replay, sent.replayLog))
  }

  it should "refuse a text that is not a plan" in {
    the[IllegalArgumentException] thrownBy
      WorkflowExecutionService.readPlan("{}", None) should have message
      "The plan does not say which format version it is in."
    the[IllegalArgumentException] thrownBy
      WorkflowExecutionService.readPlan("""{"formatVersion": 2}""", None) should have message
      "The plan is in format version 2, but only version 1 is read."
  }

  "WorkflowExecutionService" should "shut the client down and unsubscribe every runtime service on teardown" in {
    // The end of a websocket session. Everything the execution owns has to be let go here:
    // the engine client, and the four services that hold callbacks on it and diff handlers on
    // the shared state store. A survivor keeps publishing into a store nobody reads.
    //
    // What is asserted is the SET of teardown effects, not their order. `AmberClient.shutdown`
    // only flips a flag and posts a PoisonPill, so whether it runs before or after the four
    // unsubscribes changes only a race against the client actor's mailbox -- nothing a
    // deterministic test can observe, and not an order any contract here states.
    val store = new ExecutionStateStore()
    val service = buildService(store)
    val events = collectEvents(store)

    val client = new RecordingExecutionClient(system)
    val wsInput = new WebsocketInput(_ => ())
    // `workflow` is only dereferenced by the reconfiguration diff handler when a
    // reconfiguration actually completes, which is not what this test drives.
    val reconfigurationService =
      new ExecutionReconfigurationService(client, store, workflow = null)
    val statsService = new ExecutionStatsService(
      client,
      store,
      new WorkflowContext(
        workflowId = WorkflowIdentity(testWid.longValue()),
        executionId = ExecutionIdentity(testEid.longValue())
      )
    )
    val runtimeService = new ExecutionRuntimeService(
      client,
      store,
      wsInput,
      reconfigurationService,
      logConf = None,
      emailNotifier = None
    )
    val consoleService = new ExecutionConsoleService(client, store, wsInput, new WorkflowContext())

    service.client = client
    service.executionReconfigurationService = reconfigurationService
    service.executionStatsService = statsService
    service.executionRuntimeService = runtimeService
    service.executionConsoleService = consoleService

    // One tracker per manager, so a teardown call that goes missing names its own service.
    val ownTracker = new Tracker
    val reconfigurationTracker = new Tracker
    val statsTracker = new Tracker
    val runtimeTracker = new Tracker
    val consoleTracker = new Tracker
    service.addSubscription(ownTracker.disposable)
    reconfigurationService.addSubscription(reconfigurationTracker.disposable)
    statsService.addSubscription(statsTracker.disposable)
    runtimeService.addSubscription(runtimeTracker.disposable)
    consoleService.addSubscription(consoleTracker.disposable)

    service.unsubscribeAll()

    withClue("the engine client: ") { client.shutdownCount shouldBe 1 }
    withClue("the execution's own subscriptions: ") { ownTracker.disposed shouldBe true }
    withClue("executionRuntimeService: ") { runtimeTracker.disposed shouldBe true }
    withClue("executionConsoleService: ") { consoleTracker.disposed shouldBe true }
    withClue("executionStatsService: ") { statsTracker.disposed shouldBe true }
    withClue("executionReconfigurationService: ") {
      reconfigurationTracker.disposed shouldBe true
    }

    // The constructor-registered diff handler is part of "its own subscriptions": after teardown
    // the store is inert, which is what stops a closed session from still producing websocket
    // events for its (now disconnected) client.
    events.clear()
    store.metadataStore.updateState(_.withState(RUNNING))
    events shouldBe empty
  }

  it should "let go of what there is of an execution that could not be set up" in {
    // Otherwise the next execution of the workflow, which takes its place, could not start either.
    Seq(None, Some(new RecordingExecutionClient(system))).foreach { client =>
      val store = new ExecutionStateStore()
      val service = buildService(store)
      val events = collectEvents(store)
      client.foreach(service.client = _)
      val ownTracker = new Tracker
      service.addSubscription(ownTracker.disposable)

      service.unsubscribeAll()

      client.foreach(_.shutdownCount shouldBe 1)
      ownTracker.disposed shouldBe true
      store.metadataStore.updateState(_.withState(RUNNING))
      events shouldBe empty
    }
  }

  // The companion's one expression, exercised directly rather than only through the two result
  // services that call it. Transposing its two arguments -- both bare `Integer`s bound into one
  // predicate -- does reach those siblings, and hard (30 of their tests fail on it), so this is not
  // a hole in the module's coverage. It is the class that owns the method stating its own contract,
  // and failing first and by name when that contract breaks.
  "WorkflowExecutionService.getLatestExecutionId" should
    "resolve the newest execution of a workflow that a given computing unit has started" in {
    WorkflowExecutionService.getLatestExecutionId(
      WorkflowIdentity(testWid.longValue()),
      testCuid.intValue()
    ) shouldBe Some(ExecutionIdentity(testEid.longValue()))
  }

  it should "find no execution for a computing unit the workflow has not run on" in {
    // Same workflow row as the case above, so only the cuid leg can produce this None -- which is
    // what keeps that leg from being vacuous. The transposition of the two arguments dies in the
    // case above, where the swapped pair selects no row at all.
    WorkflowExecutionService.getLatestExecutionId(
      WorkflowIdentity(testWid.longValue()),
      otherCuid.intValue()
    ) shouldBe None
  }
}
