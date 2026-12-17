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

package org.apache.texera.amber.engine.architecture.worker

import com.fasterxml.jackson.annotation.JsonProperty
import org.apache.arrow.memory.RootAllocator
import org.apache.texera.amber.core.executor.{
  ColumnarOperatorExecutor,
  ColumnarResult,
  ExecFactory,
  OpExecWithClassName,
  OperatorExecutor,
  SourceOperatorExecutor
}
import org.apache.texera.amber.core.state.{State, StateReferencing}
import org.apache.texera.amber.core.tuple.{AttributeType, Schema, Tuple, TupleLike}
import org.apache.texera.amber.core.virtualidentity._
import org.apache.texera.amber.core.workflow.{PhysicalLink, PortIdentity}
import org.apache.texera.amber.core.workflow.WorkflowContext.DEFAULT_WORKFLOW_ID
import org.apache.texera.amber.engine.architecture.sendsemantics.partitionings.OneToOnePartitioning
import org.apache.texera.amber.engine.architecture.logreplay.{ReplayLogManager, ReplayLogRecord}
import org.apache.texera.amber.engine.architecture.messaginglayer.WorkerTimerService
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  AsyncRPCContext,
  ConsoleMessageTriggeredRequest,
  ConsoleMessageType,
  ControlInvocation => ControlInvocationMessage,
  EmbeddedControlMessage,
  EmbeddedControlMessageType,
  EmptyRequest,
  InitializeExecutorRequest
}
import org.apache.texera.amber.engine.architecture.rpc.workerservice.WorkerServiceGrpc.{
  METHOD_END_CHANNEL,
  METHOD_FLUSH_NETWORK_BUFFER,
  METHOD_INITIALIZE_EXECUTOR,
  METHOD_OPEN_EXECUTOR,
  METHOD_START_CHANNEL
}
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.{
  DPInputQueueElement,
  MainThreadDelegateMessage
}
import org.apache.texera.amber.engine.architecture.worker.statistics.WorkerState.READY
import org.apache.texera.amber.engine.common.ambermessage.{
  VectorFrame,
  DataFrame,
  LocalColumnarBatch,
  StateFrame,
  WorkflowFIFOMessage
}
import org.apache.texera.amber.util.ArrowUtils
import org.apache.texera.amber.engine.common.rpc.AsyncRPCClient.ControlInvocation
import org.apache.texera.amber.engine.common.storage.SequentialRecordStorage
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.amber.operator.ifStatement.{IfOpDesc, IfOpExec}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.amber.util.VirtualIdentityUtils
import org.scalamock.scalatest.MockFactory
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.LinkedBlockingQueue
import scala.collection.mutable.ArrayBuffer

class DataProcessorSpec extends AnyFlatSpec with MockFactory with Matchers {

  import DataProcessorSpec._

  private val testOpId = PhysicalOpIdentity(OperatorIdentity("testop"), "main")
  private val upstreamOpId = PhysicalOpIdentity(OperatorIdentity("sender"), "main")
  private val testWorkerId: ActorVirtualIdentity = VirtualIdentityUtils.createWorkerIdentity(
    DEFAULT_WORKFLOW_ID,
    testOpId,
    0
  )
  private val senderWorkerId: ActorVirtualIdentity = VirtualIdentityUtils.createWorkerIdentity(
    DEFAULT_WORKFLOW_ID,
    upstreamOpId,
    0
  )

  private val executor = mock[OperatorExecutor]
  private val inputPortId = PortIdentity()
  private val outputPortId = PortIdentity()
  private val outputHandler = mock[Either[MainThreadDelegateMessage, WorkflowFIFOMessage] => Unit]
  private val adaptiveBatchingMonitor = mock[WorkerTimerService]
  private val schema: Schema = Schema().add("field1", AttributeType.INTEGER)
  private val tuples: Array[Tuple] = (0 until 400)
    .map(i => TupleLike(i).enforceSchema(schema))
    .toArray
  private val logStorage = SequentialRecordStorage.getStorage[ReplayLogRecord](None)
  private val logManager: ReplayLogManager =
    ReplayLogManager.createLogManager(logStorage, "none", x => {})
  private val endChannelPayload = EmbeddedControlMessage(
    EmbeddedControlMessageIdentity("EndChannel"),
    EmbeddedControlMessageType.PORT_ALIGNMENT,
    Seq(),
    Map(
      testWorkerId.name ->
        ControlInvocation(
          METHOD_END_CHANNEL.getBareMethodName,
          EmptyRequest(),
          AsyncRPCContext(ActorVirtualIdentity(""), ActorVirtualIdentity("")),
          -1
        )
    )
  )

  def mkDataProcessor: DataProcessor = {
    val dp: DataProcessor = new DataProcessor(
      testWorkerId,
      outputHandler,
      inputMessageQueue = new LinkedBlockingQueue[DPInputQueueElement]()
    )
    dp.initTimerService(adaptiveBatchingMonitor)
    dp
  }

  "data processor" should "process data messages" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    (outputHandler.apply _).expects(*).once()
    (executor.open _).expects().once()
    tuples.foreach { x =>
      (
          (
              tuple: Tuple,
              input: Int
          ) => executor.processTupleMultiPort(tuple, input)
      )
        .expects(x, 0)
    }
    (
        (
          input: Int
        ) => executor.produceStateOnFinish(input)
    )
      .expects(0)
      .returning(None)
    (
        (
          input: Int
        ) => executor.onFinishMultiPort(input)
    )
      .expects(
        0
      )
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    (adaptiveBatchingMonitor.stopAdaptiveBatching _).expects().once()
    (() => executor.getWarnings).expects().returning(Seq.empty)
    (executor.close _).expects().once()
    (outputHandler.apply _).expects(*).anyNumberOfTimes()
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.processDCM(
      ChannelIdentity(COORDINATOR, testWorkerId, isControl = true),
      ControlInvocation(
        METHOD_OPEN_EXECUTOR,
        EmptyRequest(),
        AsyncRPCContext(COORDINATOR, testWorkerId),
        0
      )
    )
    dp.processDataPayload(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      DataFrame(tuples)
    )
    while (dp.inputManager.hasUnfinishedInput || dp.outputManager.hasUnfinishedOutput) {
      dp.continueDataProcessing()
    }
    dp.processECM(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      endChannelPayload,
      logManager
    )

    while (dp.inputManager.hasUnfinishedInput || dp.outputManager.hasUnfinishedOutput) {
      dp.continueDataProcessing()
    }
  }

  "data processor" should "process control messages during data processing" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    (outputHandler.apply _).expects(*).anyNumberOfTimes()
    (executor.open _).expects().once()
    tuples.foreach { x =>
      (
          (
              tuple: Tuple,
              input: Int
          ) => executor.processTupleMultiPort(tuple, input)
      )
        .expects(x, 0)
    }
    (
        (
          input: Int
        ) => executor.produceStateOnFinish(input)
    )
      .expects(0)
      .returning(None)
    (
        (
          input: Int
        ) => executor.onFinishMultiPort(input)
    )
      .expects(0)
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.processDCM(
      ChannelIdentity(COORDINATOR, testWorkerId, isControl = true),
      ControlInvocation(
        METHOD_OPEN_EXECUTOR,
        EmptyRequest(),
        AsyncRPCContext(COORDINATOR, testWorkerId),
        0
      )
    )
    dp.processDataPayload(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      DataFrame(tuples)
    )
    while (dp.inputManager.hasUnfinishedInput || dp.outputManager.hasUnfinishedOutput) {
      dp.processDCM(
        ChannelIdentity(COORDINATOR, testWorkerId, isControl = true),
        ControlInvocation(
          METHOD_FLUSH_NETWORK_BUFFER,
          EmptyRequest(),
          AsyncRPCContext(COORDINATOR, testWorkerId),
          1
        )
      )
      dp.continueDataProcessing()
    }
    (adaptiveBatchingMonitor.stopAdaptiveBatching _).expects().once()
    (() => executor.getWarnings).expects().returning(Seq.empty)
    (executor.close _).expects().once()
    dp.processECM(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      endChannelPayload,
      logManager
    )
    while (dp.inputManager.hasUnfinishedInput || dp.outputManager.hasUnfinishedOutput) {
      dp.continueDataProcessing()
    }
  }

  "data processor" should "process a state frame and emit the produced state" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    val emitted = scala.collection.mutable.ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(emitted += _); ()
      }
      .anyNumberOfTimes()
    val inputState = State(Map("field1" -> 1))
    (
        (
            state: State,
            port: Int
        ) => executor.processState(state, port)
    )
      .expects(inputState, 0)
      .returning(Some(inputState))
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    // A downstream partitioner makes emitState observable: the produced state is sent
    // downstream as a StateFrame, captured via the output handler.
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    dp.processDataPayload(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      StateFrame(inputState)
    )
    assert(emitted.exists(_.payload.isInstanceOf[StateFrame]))
  }

  "data processor" should "carry the loop envelope through a state pass-through unchanged" in {
    // Loop operators are Python-only, so a JVM operator inside a loop body
    // only ever FORWARDS the StateFrame loop envelope (loop_counter /
    // loop_start_id); the +1/-1 bookkeeping lives in the Python runtime.
    // A dropped envelope zeroes the counter and blanks the id, which breaks
    // the matching LoopEnd's back-jump ("no loop-back state URI configured
    // for LoopStart ''") -- so pin exact envelope equality on the emitted
    // frame, not just that a StateFrame came out.
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    val emitted = scala.collection.mutable.ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(emitted += _); ()
      }
      .anyNumberOfTimes()
    val inputState = State(Map("i" -> 1))
    (
        (
            state: State,
            port: Int
        ) => executor.processState(state, port)
    )
      .expects(inputState, 0)
      .returning(Some(inputState))
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    dp.processDataPayload(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      StateFrame(inputState, loopCounter = 2L, loopStartId = "outer-loop")
    )
    val stateFrames = emitted.map(_.payload).collect { case sf: StateFrame => sf }
    assert(
      stateFrames.toList == List(StateFrame(inputState, 2L, "outer-loop")),
      s"envelope must ride through unchanged, got: $stateFrames"
    )
  }

  "data processor" should "not emit when processState yields None" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    val emitted = scala.collection.mutable.ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(emitted += _); ()
      }
      .anyNumberOfTimes()
    val inputState = State(Map("field1" -> 2))
    (
        (
            state: State,
            port: Int
        ) => executor.processState(state, port)
    )
      .expects(inputState, 0)
      .returning(None)
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    // Same downstream partitioner as the emit test; because processState returns None,
    // no StateFrame must be emitted.
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    dp.processDataPayload(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      StateFrame(inputState)
    )
    assert(!emitted.exists(_.payload.isInstanceOf[StateFrame]))
  }

  "data processor" should "send a loop's state on unchanged when processState yields None for it" in {
    // Body operators send their loop's state on: a processState that returns None for a state
    // stamped with its Loop Start still has that state sent on unchanged, at the depth it arrived
    // at. A state without the stamp is not sent on.
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    val emitted = ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(emitted += _); ()
      }
      .anyNumberOfTimes()
    val loopState = State(Map("i" -> 0L))
    val ownState = State(Map("score" -> 1L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopState, 0)
      .returning(None)
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(ownState, 0)
      .returning(None)
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway.getChannel(senderChannel).setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    dp.processDataPayload(senderChannel, StateFrame(loopState, 1L, "loop"))
    dp.processDataPayload(senderChannel, StateFrame(ownState))

    val forwarded = emitted.map(_.payload).collect { case frame: StateFrame => frame }.toList
    assert(forwarded == List(StateFrame(loopState, 1L, "loop")))
    assert(!dp.pauseManager.isPaused)
  }

  "data processor" should "send nothing on for a loop's state whose processState throws" in {
    // A processState that throws hands nothing back: the error is reported, the worker pauses, and
    // the loop's state it got is not sent on.
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    val emitted = ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(emitted += _); ()
      }
      .anyNumberOfTimes()
    val loopState = State(Map("i" -> 0L))
    val error = new RuntimeException("boom on a loop's state")
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopState, 0)
      .throwing(error)
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway.getChannel(senderChannel).setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    dp.processDataPayload(senderChannel, StateFrame(loopState, 1L, "loop"))
    dp.outputManager.flush()

    assert(statesSent(emitted).isEmpty)
    assert(consoleTitles(emitted) == List(error.toString))
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "handle an exception thrown while processing a state frame" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    (outputHandler.apply _).expects(*).anyNumberOfTimes()
    val inputState = State(Map("field1" -> 3))
    (
        (
            state: State,
            port: Int
        ) => executor.processState(state, port)
    )
      .expects(inputState, 0)
      .throwing(new RuntimeException("boom on state"))
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    noException should be thrownBy {
      dp.processDataPayload(
        ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
        StateFrame(inputState)
      )
    }
    // handleExecutorException must engage an operator-logic pause.
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "handle an exception thrown while processing an input tuple" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    (outputHandler.apply _).expects(*).anyNumberOfTimes()
    (
        (
            tuple: Tuple,
            input: Int
        ) => executor.processTupleMultiPort(tuple, input)
    )
      .expects(tuples.head, 0)
      .throwing(new RuntimeException("boom on tuple"))
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    noException should be thrownBy {
      dp.processDataPayload(
        ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
        DataFrame(Array(tuples.head))
      )
    }
    // handleExecutorException must engage an operator-logic pause.
    dp.pauseManager.isPaused shouldBe true
  }

  // ---------------------------------------------------------------------------
  // An operator whose setting refers to a loop variable
  // ---------------------------------------------------------------------------

  private val senderChannel = ChannelIdentity(senderWorkerId, testWorkerId, isControl = false)
  private val coordinatorChannel = ChannelIdentity(COORDINATOR, testWorkerId, isControl = true)

  private val startChannelPayload = EmbeddedControlMessage(
    EmbeddedControlMessageIdentity("StartChannel"),
    EmbeddedControlMessageType.NO_ALIGNMENT,
    Seq(),
    Map(
      testWorkerId.name ->
        ControlInvocation(
          METHOD_START_CHANNEL.getBareMethodName,
          EmptyRequest(),
          AsyncRPCContext(ActorVirtualIdentity(""), ActorVirtualIdentity("")),
          -1
        )
    )
  )

  /**
    * A data processor whose executor is initialized the way the coordinator initializes a worker,
    * from `descString` for `LoopLimitExec`, with everything the worker sends collected.
    */
  private def initializedWith(
      descString: String
  ): (DataProcessor, LoopLimitExec, ArrayBuffer[WorkflowFIFOMessage]) = {
    val dp = mkDataProcessor
    val sent = ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(sent += _); ()
      }
      .anyNumberOfTimes()
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    dp.stateManager.transitTo(READY)
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway.getChannel(senderChannel).setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    dp.processDCM(
      coordinatorChannel,
      ControlInvocation(
        METHOD_INITIALIZE_EXECUTOR,
        InitializeExecutorRequest(
          totalWorkerCount = 1,
          opExecInitInfo = OpExecWithClassName(classOf[LoopLimitExec].getName, descString),
          isSource = false,
          loopStartPortUris = Map.empty,
          isLoopContinuation = false
        ),
        AsyncRPCContext(COORDINATOR, testWorkerId),
        0
      )
    )
    (dp, dp.executor.asInstanceOf[LoopLimitExec], sent)
  }

  private def openExecutor(dp: DataProcessor): Unit =
    dp.processDCM(
      coordinatorChannel,
      ControlInvocation(
        METHOD_OPEN_EXECUTOR,
        EmptyRequest(),
        AsyncRPCContext(COORDINATOR, testWorkerId),
        1
      )
    )

  private def drain(dp: DataProcessor): Unit =
    while (dp.inputManager.hasUnfinishedInput || dp.outputManager.hasUnfinishedOutput) {
      dp.continueDataProcessing()
    }

  private def statesSent(sent: ArrayBuffer[WorkflowFIFOMessage]): List[State] =
    sent.map(_.payload).collect { case frame: StateFrame => frame.frame }.toList

  private def tuplesSent(sent: ArrayBuffer[WorkflowFIFOMessage]): List[Tuple] =
    sent.map(_.payload).collect { case DataFrame(frame) => frame.toList }.flatten.toList

  private def consoleTitles(sent: ArrayBuffer[WorkflowFIFOMessage]): List[String] =
    sent
      .map(_.payload)
      .collect {
        case invocation: org.apache.texera.amber.engine.architecture.rpc.controlcommands.ControlInvocation =>
          invocation.command
      }
      .collect { case request: ConsoleMessageTriggeredRequest => request.consoleMessage.title }
      .toList

  "data processor" should "run an operator whose setting refers to a loop variable as any other, the variable written in as the state arrives" in {
    val (dp, exec, sent) = initializedWith(limitReferringToN)
    // The operator's own executor, built at worker start from the descString with its placeholder.
    assert(exec.setting.limit == 0)

    openExecutor(dp)
    dp.processECM(senderChannel, startChannelPayload, logManager)
    val first = State(Map("n" -> 2L))
    dp.processDataPayload(senderChannel, StateFrame(first, loopCounter = 1))
    dp.processDataPayload(senderChannel, DataFrame(tuples.take(5)))
    drain(dp)
    val later = State(Map("n" -> 9L))
    dp.processDataPayload(senderChannel, StateFrame(later))

    // open() and produceStateOnStart see the placeholder; each processState sees its message
    // registered and the variable written; a state after the first tuple no longer writes, even
    // one from a more deeply nested loop.
    assert(
      exec.calls.toList == List(
        ("open", 0, None),
        ("start", 0, None),
        ("state", 2, Some(first)),
        ("state", 2, Some(later))
      )
    )
    // What the worker sends on is what the operator returned for each callback.
    assert(
      statesSent(sent) == List(
        State(Map("start" -> 0)),
        State(Map("seen" -> 2L, "limit" -> 2)),
        State(Map("seen" -> 9L, "limit" -> 2))
      )
    )
    assert(tuplesSent(sent) == tuples.take(2).toList)
    assert(consoleTitles(sent).isEmpty)
    assert(!dp.pauseManager.isPaused)
  }

  "data processor" should "fail a state message from the same loop that changes a loop variable" in {
    val (dp, exec, sent) = initializedWith(limitReferringToN)
    openExecutor(dp)
    dp.processDataPayload(senderChannel, StateFrame(State(Map("n" -> 2L))))
    dp.processDataPayload(senderChannel, StateFrame(State(Map("n" -> 3L))))

    // The operator never sees the changed state.
    assert(exec.calls.map(_._1).toList == List("open", "state"))
    assert(
      consoleTitles(sent) == List(
        new IllegalStateException(
          "loop variable n got two different values in one iteration, 2 and 3: a loop's " +
            "variables must not change inside its body"
        ).toString
      )
    )
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "fail a loop's state that gives a loop variable another value after the first tuple" in {
    // Once the operator saw its first tuple, its setting keeps the value it bound, and a second
    // value of the variable in the same iteration still fails, where it arrives.
    val (dp, exec, sent) = initializedWith(limitReferringToN)
    openExecutor(dp)
    dp.processDataPayload(senderChannel, StateFrame(State(Map("n" -> 2L)), 0L, "loop"))
    dp.processDataPayload(senderChannel, DataFrame(tuples.take(5)))
    drain(dp)
    dp.processDataPayload(senderChannel, StateFrame(State(Map("n" -> 3L)), 0L, "loop"))

    assert(exec.calls.map(_._1).toList == List("open", "state"))
    assert(tuplesSent(sent) == tuples.take(2).toList)
    assert(consoleTitles(sent) == List(conflict("n", 2L, 3L)))
    dp.pauseManager.isPaused shouldBe true
  }

  // ---------------------------------------------------------------------------
  // A loop's states, set once per iteration
  //
  // A worker keeps, per loop depth, the value of each name the loop's states (the ones stamped with
  // their Loop Start) carried in the iteration it runs: a name it does not hold yet is added, an
  // equal value changes nothing, and another value fails where it arrives. A loop's state that brings
  // no name new to its input port is a copy and is dropped. A body operator sends its loop's state on
  // with the names its processState adds, and fails when processState changes one.
  // ---------------------------------------------------------------------------

  /** A worker running the mock `executor`, with one input and one output port, and what it sends. */
  private def mockWorker(): (DataProcessor, ArrayBuffer[WorkflowFIFOMessage]) = {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    val sent = ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(sent += _); ()
      }
      .anyNumberOfTimes()
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway.getChannel(senderChannel).setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    (dp, sent)
  }

  /** The state frames a worker sent. */
  private def framesSent(sent: ArrayBuffer[WorkflowFIFOMessage]): List[StateFrame] =
    sent.map(_.payload).collect { case frame: StateFrame => frame }.toList

  /** The console title of the error for loop variable `name` getting two values in one iteration. */
  private def conflict(name: String, earlier: Any, later: Any): String =
    new IllegalStateException(
      s"loop variable $name got two different values in one iteration, $earlier and $later: " +
        "a loop's variables must not change inside its body"
    ).toString

  "data processor" should "process a loop's state once per input port, and a state with a name new to the port" in {
    // Two body branches meet at this operator, or two workers upstream send it the same state:
    // Loop Start's state arrives twice on one input port, then a state with a name an operator
    // upstream added. A copy brings no name new to the port, so it is neither registered, handed
    // to processState nor sent again.
    val (dp, sent) = mockWorker()
    val loopStart = State(Map("K" -> 2L))
    val added = State(Map("K" -> 2L, "half" -> 1L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopStart, 0)
      .returning(Some(loopStart))
      .once()
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(added, 0)
      .returning(Some(added))
      .once()
    for (state <- List(loopStart, loopStart, added, loopStart, added))
      dp.processDataPayload(senderChannel, StateFrame(state, 0L, "loop"))

    assert(
      framesSent(sent) == List(StateFrame(loopStart, 0L, "loop"), StateFrame(added, 0L, "loop"))
    )
    assert(consoleTitles(sent).isEmpty)
    assert(!dp.pauseManager.isPaused)
  }

  "data processor" should "fail a loop's state that gives a loop variable another value, though no setting refers to it" in {
    // The second state fails where it arrives, before anything of it is registered, processed or
    // sent, and the worker pauses.
    val (dp, sent) = mockWorker()
    val first = State(Map("n" -> 2L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(first, 0)
      .returning(Some(first))
      .once()
    dp.processDataPayload(senderChannel, StateFrame(first, 0L, "loop"))
    dp.processDataPayload(senderChannel, StateFrame(State(Map("n" -> 3L)), 0L, "loop"))

    assert(framesSent(sent) == List(StateFrame(first, 0L, "loop")))
    assert(consoleTitles(sent) == List(conflict("n", 2L, 3L)))
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "keep one name at two depths apart" in {
    // An enclosing loop's n and an inner loop's n are two variables: neither fails, and each state
    // goes on at its own depth.
    val (dp, sent) = mockWorker()
    val outer = State(Map("n" -> 1L))
    val inner = State(Map("n" -> 2L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(outer, 0)
      .returning(Some(outer))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(inner, 0)
      .returning(Some(inner))
    dp.processDataPayload(senderChannel, StateFrame(outer, 1L, "outer"))
    dp.processDataPayload(senderChannel, StateFrame(inner, 0L, "inner"))

    assert(framesSent(sent) == List(StateFrame(outer, 1L, "outer"), StateFrame(inner, 0L, "inner")))
    assert(consoleTitles(sent).isEmpty)
  }

  "data processor" should "fail an operator whose processState changes a loop variable, and send nothing" in {
    val (dp, sent) = mockWorker()
    val loopState = State(Map("n" -> 2L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopState, 0)
      .returning(Some(State(Map("n" -> 3L))))
    dp.processDataPayload(senderChannel, StateFrame(loopState, 0L, "loop"))
    dp.outputManager.flush()

    assert(statesSent(sent).isEmpty)
    assert(
      consoleTitles(sent) == List(
        new IllegalStateException(
          "processState changed loop variable n from 2 to 3: a loop's variables must not change " +
            "inside its body; send the new value under a new name"
        ).toString
      )
    )
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "send a loop's state on with the names processState adds, and fail a later state that gives one another value" in {
    // processState returns n as 2.0, which equals the loop's 2, and a new name y: the loop's state
    // goes on with y, and with n as the 2 it holds. From then on y is held, so a later state of the
    // loop with y = false fails.
    val (dp, sent) = mockWorker()
    val loopState = State(Map("n" -> 2L, "m" -> "kept"))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopState, 0)
      .returning(Some(State(Map("n" -> 2.0, "y" -> true))))
    dp.processDataPayload(senderChannel, StateFrame(loopState, 1L, "loop"))
    dp.processDataPayload(senderChannel, StateFrame(State(Map("y" -> false)), 1L, "loop"))

    assert(
      framesSent(sent) == List(
        StateFrame(State(Map("n" -> 2L, "m" -> "kept", "y" -> true)), 1L, "loop")
      )
    )
    // 2.0 == 2L, so the frames above would be equal either way.
    assert(framesSent(sent).map(_.frame.values("n").getClass) == List(classOf[java.lang.Long]))
    assert(consoleTitles(sent) == List(conflict("y", true, false)))
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "take two copies of a loop's state that carry byte arrays as one, and tell other bytes apart" in {
    // Two copies of a state decode to two byte arrays, so they compare by content, also inside a
    // map and a list: the second copy is dropped with no error. Other bytes are another value.
    val (dp, sent) = mockWorker()
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(*, 0)
      .onCall((state: State, _: Int) => Some(state))
      .once()
    val stored = State(
      Map(
        "model" -> Map("weights" -> Array[Byte](1, 2, 3)),
        "history" -> List(Array[Byte](4))
      )
    ).toJson
    for (_ <- 1 to 2)
      dp.processDataPayload(senderChannel, StateFrame(State.fromJson(stored), 0L, "loop"))
    assert(framesSent(sent).size == 1)
    assert(consoleTitles(sent).isEmpty)

    dp.processDataPayload(
      senderChannel,
      StateFrame(State(Map("history" -> List(Array[Byte](5)))), 0L, "loop")
    )
    assert(consoleTitles(sent).size == 1)
    assert(consoleTitles(sent).head.contains("loop variable history got two different values"))
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "take two copies of a loop's state that carry NaN as one" in {
    // Two boxed NaNs differ under `==`, also inside a list, but a loop variable that holds NaN keeps
    // its value (`State.sameValue`): the second copy is dropped with no error. No loop's state
    // brings a JVM worker a Double NaN yet; this pins the rule.
    val (dp, sent) = mockWorker()
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(*, 0)
      .onCall((state: State, _: Int) => Some(state))
      .once()
    for (_ <- 1 to 2) {
      val copy = State(Map("best" -> Double.box(Double.NaN), "losses" -> List(0.5, Double.NaN)))
      dp.processDataPayload(senderChannel, StateFrame(copy, 0L, "loop"))
    }

    assert(framesSent(sent).size == 1)
    assert(consoleTitles(sent).isEmpty)
    assert(!dp.pauseManager.isPaused)
  }

  "data processor" should "tell an empty list and an empty map of one name apart" in {
    // Two branches add z, one as [] and one as {}: two values, as in Python's runtime, so the
    // second fails on arrival, naming z, and is not processed.
    val (dp, sent) = mockWorker()
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(*, 0)
      .onCall((state: State, _: Int) => Some(state))
      .once()
    for (z <- List("[]", "{}"))
      dp.processDataPayload(
        senderChannel,
        StateFrame(State.fromJson(s"""{"i":0,"z":$z}"""), 0L, "loop")
      )

    assert(framesSent(sent).size == 1)
    assert(consoleTitles(sent) == List(conflict("z", List(), Map())))
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "process states without a Loop Start stamp as they come" in {
    // Only a loop's states are taken write-once: two equal states without a stamp are processed and
    // sent twice, and a second value of a name no setting refers to passes.
    val (dp, sent) = mockWorker()
    val one = State(Map("m" -> 1L))
    val two = State(Map("m" -> 2L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(one, 0)
      .returning(Some(one))
      .twice()
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(two, 0)
      .returning(Some(two))
      .once()
    for (state <- List(one, one, two)) dp.processDataPayload(senderChannel, StateFrame(state))

    assert(statesSent(sent) == List(one, one, two))
    assert(consoleTitles(sent).isEmpty)
    assert(!dp.pauseManager.isPaused)
  }

  // The built-in If, run as the engine runs it: its data port (1) depends on its Condition port
  // (0), so the engine runs the Condition port first, before the If has any output port, and then
  // its data port. Each input port has a sender of its own, and each output port, False (0) and
  // True (1), a receiver of its own.

  private val conditionChannel =
    ChannelIdentity(ActorVirtualIdentity("condition-sender"), testWorkerId, isControl = false)
  private val dataChannel =
    ChannelIdentity(ActorVirtualIdentity("data-sender"), testWorkerId, isControl = false)
  private val falseReceiver = ActorVirtualIdentity("false-receiver")
  private val trueReceiver = ActorVirtualIdentity("true-receiver")

  /** A worker running the built-in If on `even`, with both input ports and no output port yet. */
  private def ifWorker(sent: ArrayBuffer[WorkflowFIFOMessage]): DataProcessor = {
    val ifDesc = new IfOpDesc()
    ifDesc.conditionName = "even"
    twoInputWorker(sent, new IfOpExec(objectMapper.writeValueAsString(ifDesc)))
  }

  /** A worker running `exec`, with both input ports and no output port yet. */
  private def twoInputWorker(
      sent: ArrayBuffer[WorkflowFIFOMessage],
      exec: OperatorExecutor
  ): DataProcessor = {
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    val dp = new DataProcessor(
      testWorkerId,
      (message: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        message.foreach(sent += _),
      inputMessageQueue = new LinkedBlockingQueue[DPInputQueueElement]()
    )
    dp.initTimerService(adaptiveBatchingMonitor)
    dp.stateManager.transitTo(READY)
    dp.executor = exec
    for (
      (port, channel) <- List(PortIdentity() -> conditionChannel, PortIdentity(1) -> dataChannel)
    ) {
      dp.inputManager.addPort(port, schema, List.empty, List.empty)
      dp.inputGateway.getChannel(channel).setPortId(port)
    }
    dp
  }

  /** Gives the If its output ports, as the engine does once the If has read its Condition port. */
  private def addIfOutputPorts(dp: DataProcessor): Unit =
    for (
      (port, receiver) <- List(PortIdentity() -> falseReceiver, PortIdentity(1) -> trueReceiver)
    ) {
      dp.outputManager.addPort(port, schema, None)
      dp.outputManager.addPartitionerWithPartitioning(
        PhysicalLink(testOpId, port, upstreamOpId, inputPortId),
        OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, receiver, isControl = false)))
      )
    }

  /** The tuples a worker sent, each with the receiver it went to. */
  private def tuplesTo(
      sent: ArrayBuffer[WorkflowFIFOMessage]
  ): List[(ActorVirtualIdentity, Tuple)] =
    sent.toList.flatMap {
      case WorkflowFIFOMessage(channel, _, DataFrame(frame)) => frame.map(channel.toWorkerId -> _)
      case _                                                 => Nil
    }

  /** The state frames a worker sent, each with the receiver it went to. */
  private def statesTo(
      sent: ArrayBuffer[WorkflowFIFOMessage]
  ): List[(ActorVirtualIdentity, StateFrame)] =
    sent.toList.collect {
      case WorkflowFIFOMessage(channel, _, frame: StateFrame) => channel.toWorkerId -> frame
    }

  "data processor" should "route an If by the condition an operator adds to the loop's state" in {
    // Inside a loop, an operator whose processState returns the If's condition adds it to the
    // loop's state, which makes one state. The If's Condition port gets it before the If has any
    // output port, and its data port gets it again and then the tuples. A worker running the
    // built-in If takes the route it sets, sends the tuples to the True port, and sends the state
    // on once to each port's receiver.
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    val addingSent = ArrayBuffer[WorkflowFIFOMessage]()
    val adding = new DataProcessor(
      testWorkerId,
      (message: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        message.foreach(addingSent += _),
      inputMessageQueue = new LinkedBlockingQueue[DPInputQueueElement]()
    )
    adding.initTimerService(adaptiveBatchingMonitor)
    adding.stateManager.transitTo(READY)
    adding.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    adding.inputGateway.getChannel(senderChannel).setPortId(inputPortId)
    adding.executor = executor
    val loopState = State(Map("i" -> 0L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopState, 0)
      .returning(Some(State(Map("even" -> true))))
    adding.outputManager.addPort(outputPortId, schema, None)
    adding.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    adding.processDataPayload(senderChannel, StateFrame(loopState, 0L, "loop"))
    val toIf = framesSent(addingSent)
    assert(toIf == List(StateFrame(State(Map("i" -> 0L, "even" -> true)), 0L, "loop")))

    val ifSent = ArrayBuffer[WorkflowFIFOMessage]()
    val branching = ifWorker(ifSent)
    toIf.foreach(branching.processDataPayload(conditionChannel, _))
    assert(ifSent.isEmpty)
    addIfOutputPorts(branching)
    toIf.foreach(branching.processDataPayload(dataChannel, _))
    branching.processDataPayload(dataChannel, DataFrame(tuples.take(2)))
    drain(branching)
    branching.outputManager.flush()

    assert(consoleTitles(ifSent).isEmpty)
    assert(!branching.pauseManager.isPaused)
    assert(tuplesTo(ifSent) == tuples.take(2).toList.map(trueReceiver -> _))
    for (receiver <- List(falseReceiver, trueReceiver)) {
      assert(statesTo(ifSent).filter(_._1 == receiver).map(_._2) == toIf)
    }
  }

  "data processor" should "send the loop's state on once from an If that reads its Condition port before it has output ports" in {
    // Loop Start's state reaches both ports of the If, and its condition sends the tuples to the
    // False port. Copies are told per input port: the If processes the state on its Condition port,
    // where what it sends reaches no one, and again on its data port once it has its output ports,
    // where it sends it on to each port's receiver; it drops a further copy.
    val ifSent = ArrayBuffer[WorkflowFIFOMessage]()
    val dp = ifWorker(ifSent)
    val loopState = StateFrame(State(Map("i" -> 1L, "even" -> false)), 0L, "loop")
    dp.processDataPayload(conditionChannel, loopState)
    assert(ifSent.isEmpty)
    addIfOutputPorts(dp)
    dp.processDataPayload(dataChannel, loopState)
    dp.processDataPayload(dataChannel, DataFrame(tuples.take(2)))
    drain(dp)
    dp.processDataPayload(dataChannel, loopState)
    dp.outputManager.flush()

    assert(consoleTitles(ifSent).isEmpty)
    assert(!dp.pauseManager.isPaused)
    assert(
      statesTo(ifSent).sortBy(_._1.name) == List(falseReceiver, trueReceiver).map(_ -> loopState)
    )
    assert(tuplesTo(ifSent) == tuples.take(2).toList.map(falseReceiver -> _))
  }

  "data processor" should "route an If by a name added on its Condition branch only, and send Loop Start's state on" in {
    // An operator on the Condition branch adds the condition, so the If's Condition port gets Loop
    // Start's state and the state with the condition, before the If has output ports. The data port
    // gets Loop Start's state, then the tuples. The If takes its route from the condition, keeps it
    // on Loop Start's state, which it sends on to each port's receiver, and sends the tuples to the
    // False port.
    val ifSent = ArrayBuffer[WorkflowFIFOMessage]()
    val dp = ifWorker(ifSent)
    val loopState = StateFrame(State(Map("i" -> 1L)), 0L, "loop")
    val added = StateFrame(State(Map("i" -> 1L, "even" -> false)), 0L, "loop")
    dp.processDataPayload(conditionChannel, loopState)
    dp.processDataPayload(conditionChannel, added)
    assert(ifSent.isEmpty)
    addIfOutputPorts(dp)
    dp.processDataPayload(dataChannel, loopState)
    dp.processDataPayload(dataChannel, DataFrame(tuples.take(2)))
    drain(dp)
    dp.outputManager.flush()

    assert(consoleTitles(ifSent).isEmpty)
    assert(!dp.pauseManager.isPaused)
    assert(tuplesTo(ifSent) == tuples.take(2).toList.map(falseReceiver -> _))
    assert(
      statesTo(ifSent).sortBy(_._1.name) == List(falseReceiver, trueReceiver).map(_ -> loopState)
    )
  }

  "data processor" should "not hold the names processState adds before the worker has output ports" in {
    // An operator whose port 1 depends on its port 0, as the If's data port depends on its
    // Condition port, reads port 0 before it has any output port, so what it sends then reaches no
    // one, and the names processState adds to a loop's state there are not held: on port 1,
    // processState may give them another value, which goes on. Here processState reports how often
    // it ran, as one that reports what the worker has seen so far would.
    val sent = ArrayBuffer[WorkflowFIFOMessage]()
    val dp = twoInputWorker(sent, executor)
    val loopState = State(Map("i" -> 0L))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopState, 0)
      .returning(Some(State(Map("runs" -> 1L))))
    ((state: State, port: Int) => executor.processState(state, port))
      .expects(loopState, 1)
      .returning(Some(State(Map("runs" -> 2L))))
    dp.processDataPayload(conditionChannel, StateFrame(loopState, 0L, "loop"))
    assert(sent.isEmpty)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    dp.processDataPayload(dataChannel, StateFrame(loopState, 0L, "loop"))
    dp.outputManager.flush()

    assert(consoleTitles(sent).isEmpty)
    assert(!dp.pauseManager.isPaused)
    assert(framesSent(sent) == List(StateFrame(State(Map("i" -> 0L, "runs" -> 2L)), 0L, "loop")))
  }

  "data processor" should "route an If outside a loop by a state that reached only its Condition port" in {
    // Outside a loop, the state an operator sends the If's Condition port has no Loop Start stamp.
    // The If takes its route from it before it has output ports and sends the tuples on its data
    // port to the False port.
    val ifSent = ArrayBuffer[WorkflowFIFOMessage]()
    val dp = ifWorker(ifSent)
    dp.processDataPayload(conditionChannel, StateFrame(State(Map("even" -> false))))
    assert(ifSent.isEmpty)
    addIfOutputPorts(dp)
    dp.processDataPayload(dataChannel, DataFrame(tuples.take(3)))
    drain(dp)
    dp.outputManager.flush()

    assert(consoleTitles(ifSent).isEmpty)
    assert(!dp.pauseManager.isPaused)
    assert(tuplesTo(ifSent) == tuples.take(3).toList.map(falseReceiver -> _))
  }

  "data processor" should "fail the first tuple of an operator whose setting refers to a loop variable no state message carried" in {
    val (dp, exec, sent) = initializedWith(limitReferringToN)
    openExecutor(dp)

    dp.processDataPayload(senderChannel, DataFrame(tuples.take(1)))

    // The operator never sees the tuple: it would be processed with the placeholder.
    assert(exec.tuplesSeen == 0)
    assert(
      consoleTitles(sent) == List(
        new IllegalStateException(
          "property /limit refers to loop variable n, but no state message carried it"
        ).toString
      )
    )
    dp.pauseManager.isPaused shouldBe true
  }

  "data processor" should "bind the references of an executor that replaces one already bound" in {
    // Reconfiguration and checkpoint restore install a new executor: its references are its own.
    val (dp, exec, sent) = initializedWith(limitReferringToN)
    openExecutor(dp)
    dp.processDataPayload(senderChannel, StateFrame(State(Map("n" -> 2L))))
    dp.processDataPayload(senderChannel, DataFrame(tuples.take(1)))
    drain(dp)
    assert(exec.tuplesSeen == 1)

    val replacement = loopLimitExec()
    dp.executor = replacement
    dp.processDataPayload(senderChannel, DataFrame(tuples.slice(1, 2)))

    assert(replacement.tuplesSeen == 0)
    assert(
      consoleTitles(sent) == List(
        new IllegalStateException(
          "property /limit refers to loop variable n, but no state message carried it"
        ).toString
      )
    )
  }

  "data processor" should "handle an exception thrown while advancing the output iterator" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    (outputHandler.apply _).expects(*).anyNumberOfTimes()
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    // Poison the output iterator: hasNext is true so continueDataProcessing routes
    // into outputOneTuple, but next() throws to exercise the catch branch.
    dp.outputManager.outputIterator.setTupleOutput(
      new Iterator[(TupleLike, Option[PortIdentity])] {
        override def hasNext: Boolean = true
        override def next(): (TupleLike, Option[PortIdentity]) =
          throw new RuntimeException("boom on next")
      }
    )
    assert(dp.outputManager.hasUnfinishedOutput)
    noException should be thrownBy {
      dp.continueDataProcessing()
    }
    // handleExecutorException must pause the operator and reset the output iterator to empty.
    dp.pauseManager.isPaused shouldBe true
    dp.outputManager.hasUnfinishedOutput shouldBe false
  }

  "data processor" should "emit executor warnings as PRINT console messages at finalize without pausing" in {
    val dp = mkDataProcessor
    dp.executor = executor
    dp.stateManager.transitTo(READY)
    val emitted = scala.collection.mutable.ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(emitted += _); ()
      }
      .anyNumberOfTimes()
    (executor.open _).expects().once()
    (
        (
            tuple: Tuple,
            input: Int
        ) => executor.processTupleMultiPort(tuple, input)
    )
      .expects(tuples.head, 0)
    (
        (
          input: Int
        ) => executor.produceStateOnFinish(input)
    )
      .expects(0)
      .returning(None)
    (
        (
          input: Int
        ) => executor.onFinishMultiPort(input)
    )
      .expects(0)
    val warningText = "WARNING: skipped row 3 - value 'oops' cannot be read as INTEGER"
    (() => executor.getWarnings).expects().returning(Seq(warningText))
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    (adaptiveBatchingMonitor.stopAdaptiveBatching _).expects().once()
    (executor.close _).expects().once()
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway
      .getChannel(ChannelIdentity(senderWorkerId, testWorkerId, isControl = false))
      .setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.processDCM(
      ChannelIdentity(COORDINATOR, testWorkerId, isControl = true),
      ControlInvocation(
        METHOD_OPEN_EXECUTOR,
        EmptyRequest(),
        AsyncRPCContext(COORDINATOR, testWorkerId),
        0
      )
    )
    dp.processDataPayload(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      DataFrame(Array(tuples.head))
    )
    while (dp.inputManager.hasUnfinishedInput || dp.outputManager.hasUnfinishedOutput) {
      dp.continueDataProcessing()
    }
    dp.processECM(
      ChannelIdentity(senderWorkerId, testWorkerId, isControl = false),
      endChannelPayload,
      logManager
    )
    while (dp.inputManager.hasUnfinishedInput || dp.outputManager.hasUnfinishedOutput) {
      dp.continueDataProcessing()
    }

    // The warning must reach the coordinator as a PRINT console message carrying the
    // executor's warning line as its title, and it must not pause the run.
    val consoleMessages = emitted.flatMap(_.payload match {
      case ControlInvocationMessage(_, req: ConsoleMessageTriggeredRequest, _, _) =>
        Some(req.consoleMessage)
      case _ => None
    })
    assert(
      consoleMessages.exists(m => m.msgType == ConsoleMessageType.PRINT && m.title == warningText)
    )
    dp.pauseManager.isPaused shouldBe false
  }

  // ---------------------------------------------------------------------------
  // Columnar wire: routing a VectorFrame to a ColumnarOperatorExecutor
  // ---------------------------------------------------------------------------

  // A batchSize-1 OneToOne partitioner flushes every output tuple immediately as a
  // DataFrame (columnar wire is off by default), so what the operator emits is
  // observable through the output handler without an explicit flush.
  private def columnarSetup(
      exec: OperatorExecutor
  ): (DataProcessor, ArrayBuffer[WorkflowFIFOMessage]) = {
    val dp = mkDataProcessor
    val sent = ArrayBuffer[WorkflowFIFOMessage]()
    (outputHandler.apply _)
      .expects(*)
      .onCall { (m: Either[MainThreadDelegateMessage, WorkflowFIFOMessage]) =>
        m.foreach(sent += _); ()
      }
      .anyNumberOfTimes()
    (adaptiveBatchingMonitor.startAdaptiveBatching _).expects().anyNumberOfTimes()
    dp.executor = exec
    dp.stateManager.transitTo(READY)
    dp.inputManager.addPort(inputPortId, schema, List.empty, List.empty)
    dp.inputGateway.getChannel(senderChannel).setPortId(inputPortId)
    dp.outputManager.addPort(outputPortId, schema, None)
    dp.outputManager.addPartitionerWithPartitioning(
      PhysicalLink(testOpId, outputPortId, upstreamOpId, inputPortId),
      OneToOnePartitioning(1, Seq(ChannelIdentity(testWorkerId, senderWorkerId, isControl = false)))
    )
    (dp, sent)
  }

  private val columnarBatch: Array[Tuple] = tuples.take(5)
  private def columnarFrame: VectorFrame =
    VectorFrame(
      ArrowUtils.serializeTuples(schema, columnarBatch),
      columnarBatch.length,
      schema
    )

  "data processor" should "materialize an Emit result to tuples when the output edge is not columnar" in {
    val exec = new DataProcessorSpec.EmitAllColumnarExec
    val (dp, sent) = columnarSetup(exec)
    // Columnar output is off by default, so the Emit falls back to the row output path.
    dp.processDataPayload(senderChannel, columnarFrame)
    drain(dp)
    // Emit(root): the emitted Arrow batch is materialized to output tuples. The
    // executor consumed the batch natively, so processTuple was never called.
    assert(tuplesSent(sent) == columnarBatch.toList)
    assert(exec.processTupleCalls == 0)
    assert(exec.columnarCalls == 1)
    assert(dp.statisticsManager.getInputTupleCount == columnarBatch.length.toLong)
    exec.close()
  }

  "data processor" should "ship an Emit result downstream as a VectorFrame with no round-trip on an eligible edge" in {
    val exec = new DataProcessorSpec.EmitAllColumnarExec
    val (dp, sent) = columnarSetup(exec)
    // One-to-one edge, no storage: enable columnar output so the fast path applies.
    dp.outputManager.setColumnarOutput(true)
    dp.processDataPayload(senderChannel, columnarFrame)
    drain(dp)
    // The batch goes out as a single VectorFrame (not decoded to tuples and
    // re-encoded), decoding back to the input rows, and processTuple never ran.
    val frames = sent.map(_.payload).collect { case cf: VectorFrame => cf }
    assert(frames.size == 1)
    assert(frames.head.rowCount == columnarBatch.length)
    assert(ArrowUtils.deserializeTuples(frames.head.arrowIpcBytes).toList == columnarBatch.toList)
    assert(tuplesSent(sent).isEmpty)
    assert(exec.processTupleCalls == 0)
    assert(dp.statisticsManager.getOutputTupleCount == columnarBatch.length.toLong)
    exec.close()
  }

  "data processor" should "emit the rows a ColumnarOperatorExecutor returns via EmitRows" in {
    val rows = columnarBatch.toList.map(t => (t: TupleLike, None: Option[PortIdentity]))
    val exec = new DataProcessorSpec.EmitRowsColumnarExec(rows.iterator)
    val (dp, sent) = columnarSetup(exec)
    dp.processDataPayload(senderChannel, columnarFrame)
    drain(dp)
    assert(tuplesSent(sent) == columnarBatch.toList)
    assert(exec.processTupleCalls == 0)
  }

  "data processor" should "emit nothing for a blocking ColumnarOperatorExecutor that returns Consumed" in {
    val exec = new DataProcessorSpec.ConsumedColumnarExec
    val (dp, sent) = columnarSetup(exec)
    dp.processDataPayload(senderChannel, columnarFrame)
    drain(dp)
    // Consumed: the batch was accumulated, nothing emitted now, and the row path
    // (processTuple) was not taken. Input statistics still count the whole batch.
    assert(tuplesSent(sent).isEmpty)
    assert(exec.processTupleCalls == 0)
    assert(exec.columnarCalls == 1)
    assert(dp.statisticsManager.getInputTupleCount == columnarBatch.length.toLong)
  }

  "data processor" should "fall back to the row path when a ColumnarOperatorExecutor returns Unsupported" in {
    val exec = new DataProcessorSpec.UnsupportedColumnarExec
    val (dp, sent) = columnarSetup(exec)
    dp.processDataPayload(senderChannel, columnarFrame)
    drain(dp)
    // Unsupported: the frame is decoded to tuples and processed tuple by tuple, so
    // the echoing processTuple sees every row and emits it.
    assert(tuplesSent(sent) == columnarBatch.toList)
    assert(exec.processTupleCalls == columnarBatch.length)
    assert(exec.columnarCalls == 1)
  }

  "data processor" should "consume a local live root via processColumnarRoot and free it" in {
    val exec = new DataProcessorSpec.EmitAllColumnarExec
    val (dp, sent) = columnarSetup(exec)
    dp.outputManager.setColumnarOutput(true)
    val alloc = new RootAllocator()
    val root =
      ArrowUtils.deserializeRootOwned(ArrowUtils.serializeTuples(schema, columnarBatch), alloc)
    dp.processDataPayload(senderChannel, LocalColumnarBatch(root, columnarBatch.length, schema))
    drain(dp)
    // The executor consumed the live root natively (processColumnarRoot, not processTuple),
    // and the received root was closed by the receiver (the allocator is back to zero).
    assert(exec.columnarRootCalls == 1)
    assert(exec.processTupleCalls == 0)
    assert(dp.statisticsManager.getInputTupleCount == columnarBatch.length.toLong)
    assert(alloc.getAllocatedMemory == 0L, "the received live root must be freed by the receiver")
    alloc.close()
    exec.close()
  }

  "data processor" should "decode a VectorFrame to tuples for a non-columnar operator" in {
    val exec = new DataProcessorSpec.RowOnlyExec
    val (dp, sent) = columnarSetup(exec)
    dp.processDataPayload(senderChannel, columnarFrame)
    drain(dp)
    // A plain OperatorExecutor cannot consume Arrow, so the frame is decoded and
    // processed through the row path.
    assert(tuplesSent(sent) == columnarBatch.toList)
    assert(exec.processTupleCalls == columnarBatch.length)
  }

  "data processor" should "ship a columnar source's Arrow batch downstream without building rows" in {
    val alloc = new RootAllocator()
    val root = ArrowUtils.rootFromTuples(schema, columnarBatch, alloc)
    val exec = new DataProcessorSpec.ColumnarSourceExec(Seq(root))
    val (dp, sent) = columnarSetup(exec)
    // Wire off: the source is not columnar-eligible, so it would take the row path.
    assert(dp.sourceColumnarOutput().isEmpty)
    // Wire on: the source emits its native Arrow batch; produceTuple is never called.
    dp.outputManager.setColumnarOutput(true)
    dp.outputManager.outputIterator.setTupleOutput(dp.sourceColumnarOutput().get)
    drain(dp)
    val frames = sent.map(_.payload).collect { case cf: VectorFrame => cf }
    assert(frames.size == 1)
    assert(ArrowUtils.deserializeTuples(frames.head.arrowIpcBytes).toList == columnarBatch.toList)
    assert(exec.produceTupleCalls == 0, "a columnar source must not build rows")
    assert(dp.statisticsManager.getOutputTupleCount == columnarBatch.length.toLong)
    assert(alloc.getAllocatedMemory == 0L, "emitProducedRoot must close the shipped root")
    alloc.close()
  }

}

object DataProcessorSpec {

  /** Echoes each input tuple, counting the row-path calls. Base for the columnar fakes. */
  class EchoingExec extends OperatorExecutor {
    var processTupleCalls = 0
    override def processTuple(tuple: Tuple, port: Int): Iterator[TupleLike] = {
      processTupleCalls += 1
      Iterator.single(tuple)
    }
  }

  /** Consumes the Arrow batch and emits every row back (a pass-through filter). */
  class EmitAllColumnarExec extends EchoingExec with ColumnarOperatorExecutor {
    var columnarCalls = 0
    var columnarRootCalls = 0
    private val alloc = new RootAllocator()
    override def processColumnarBatch(arrowIpcBytes: Array[Byte], port: Int): ColumnarResult = {
      columnarCalls += 1
      ArrowUtils.deserializeRootFold(arrowIpcBytes, alloc)(emitAll)
    }
    // Zero-copy path: read the live root directly (selectRows copies, so the foreign root
    // is only read, not freed).
    override def processColumnarRoot(
        root: org.apache.arrow.vector.VectorSchemaRoot,
        port: Int
    ): ColumnarResult = {
      columnarRootCalls += 1
      emitAll(root)
    }
    private def emitAll(root: org.apache.arrow.vector.VectorSchemaRoot): ColumnarResult =
      ColumnarResult.Emit(ArrowUtils.selectRows(root, Array.fill(root.getRowCount)(true), alloc))
    override def close(): Unit = alloc.close()
  }

  /** Returns the given rows directly (a join-shaped output). */
  class EmitRowsColumnarExec(rows: Iterator[(TupleLike, Option[PortIdentity])])
      extends EchoingExec
      with ColumnarOperatorExecutor {
    override def processColumnarBatch(arrowIpcBytes: Array[Byte], port: Int): ColumnarResult =
      ColumnarResult.EmitRows(rows)
  }

  /** Accumulates with no per-batch output (a blocking operator). */
  class ConsumedColumnarExec extends EchoingExec with ColumnarOperatorExecutor {
    var columnarCalls = 0
    override def processColumnarBatch(arrowIpcBytes: Array[Byte], port: Int): ColumnarResult = {
      columnarCalls += 1
      ColumnarResult.Consumed
    }
  }

  /** Declines every batch, forcing the row fallback. */
  class UnsupportedColumnarExec extends EchoingExec with ColumnarOperatorExecutor {
    var columnarCalls = 0
    override def processColumnarBatch(arrowIpcBytes: Array[Byte], port: Int): ColumnarResult = {
      columnarCalls += 1
      ColumnarResult.Unsupported
    }
  }

  /** A plain operator with no columnar path. */
  class RowOnlyExec extends EchoingExec

  /** A source whose data is natively columnar: hands out the given Arrow roots and never
    * builds rows. produceTuple would signal a mis-route, so it counts its calls.
    */
  class ColumnarSourceExec(roots: Seq[org.apache.arrow.vector.VectorSchemaRoot])
      extends SourceOperatorExecutor {
    var produceTupleCalls = 0
    override def produceTuple(): Iterator[TupleLike] = { produceTupleCalls += 1; Iterator.empty }
    override def produceColumnarBatch(
        schema: org.apache.texera.amber.core.tuple.Schema,
        maxBatchRows: Int
    ): Option[Iterator[org.apache.arrow.vector.VectorSchemaRoot]] =
      Some(roots.iterator)
  }

  /** A descString whose `limit` refers to the loop variable `n`. */
  val limitReferringToN = """{"limit":0,"stateReferences":{"/limit":"n"}}"""

  /** Built as a worker builds it, from `limitReferringToN`. */
  def loopLimitExec(): LoopLimitExec =
    ExecFactory
      .newExecFromJavaClassName(classOf[LoopLimitExec].getName, limitReferringToN)
      .asInstanceOf[LoopLimitExec]

  /** A setting with one Int property, as Limit's. */
  class LimitSetting extends StateReferencing {
    @JsonProperty var limit: Int = _
  }

  /**
    * Passes the first `limit` tuples, as Limit does, and records each callback the worker makes with
    * the limit and the registered state at that moment. Public, for the factory's reflection.
    */
  class LoopLimitExec(descString: String) extends OperatorExecutor {
    val setting: LimitSetting = objectMapper.readValue(descString, classOf[LimitSetting])
    val calls: ArrayBuffer[(String, Int, Option[State])] = ArrayBuffer()
    var tuplesSeen = 0

    private def record(call: String): Unit = calls += ((call, setting.limit, state))

    override def open(): Unit = record("open")

    override def produceStateOnStart(port: Int): Option[State] = {
      record("start")
      Some(State(Map("start" -> setting.limit)))
    }

    // Transforms the state, so what the worker sends on shows whose return value it is.
    override def processState(incoming: State, port: Int): Option[State] = {
      record("state")
      Some(State(Map("seen" -> incoming.values("n"), "limit" -> setting.limit)))
    }

    override def processTuple(tuple: Tuple, port: Int): Iterator[TupleLike] = {
      tuplesSeen += 1
      if (tuplesSeen <= setting.limit) Iterator.single(tuple) else Iterator.empty
    }

    override def produceStateOnFinish(port: Int): Option[State] = {
      record("finish")
      None
    }
  }
}
