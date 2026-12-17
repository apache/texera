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

package org.apache.texera.amber.engine.architecture.worker.promisehandlers

import com.twitter.util.{Await, Duration, Future}
import org.apache.texera.amber.core.tuple.{
  AttributeType,
  FinalizeExecutor,
  Schema,
  Tuple,
  TupleLike
}
import org.apache.texera.amber.core.virtualidentity.{ActorVirtualIdentity, ChannelIdentity}
import org.apache.texera.amber.core.workflow.PortIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  AsyncRPCContext,
  EmptyRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.{
  EmptyReturn,
  ReturnInvocation
}
import org.apache.texera.amber.engine.architecture.rpc.workerservice.WorkerServiceGrpc.METHOD_QUERY_STATISTICS
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.{
  ActorCommandElement,
  DPInputQueueElement,
  FIFOMessageElement,
  MainThreadDelegateMessage
}
import org.apache.texera.amber.engine.architecture.worker.{
  DataProcessor,
  DataProcessorRPCHandlerInitializer,
  UserPause
}
import org.apache.texera.amber.engine.common.actormessage.Backpressure
import org.apache.texera.amber.engine.common.ambermessage.{DataFrame, WorkflowFIFOMessage}
import org.apache.texera.amber.engine.common.rpc.AsyncRPCClient.ControlInvocation
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.scalatest.flatspec.AnyFlatSpec

import java.util.concurrent.LinkedBlockingQueue

/**
  * `endWorker` is the coordinator's acknowledgement point before it sends actor-level `gracefulStop`.
  *
  * A successful reply means the worker has drained every queued workflow message. If the queue still contains work,
  * the handler must fail so the region execution manager can retry the kill instead of stopping the actor too early.
  */
class EndHandlerSpec extends AnyFlatSpec {
  private val workerId = ActorVirtualIdentity("Worker:WF1-test-op-main-0")
  private val rpcContext = AsyncRPCContext(COORDINATOR, workerId)
  private val awaitTimeout = Duration.fromSeconds(1)

  private def createEndHandlerForQueue(
      queue: LinkedBlockingQueue[DPInputQueueElement]
  ): DataProcessorRPCHandlerInitializer = {
    val outputHandler: Either[MainThreadDelegateMessage, WorkflowFIFOMessage] => Unit = _ => ()
    val dp = new DataProcessor(workerId, outputHandler, queue)
    new DataProcessorRPCHandlerInitializer(dp)
  }

  private def await[T](future: Future[T]): T = Await.result(future, awaitTimeout)

  private def assertEndWorkerFails(handler: DataProcessorRPCHandlerInitializer): String = {
    val exception = intercept[IllegalStateException] {
      await(handler.endWorker(EmptyRequest(), rpcContext))
    }
    val message = exception.getMessage
    assert(message.startsWith("worker still has unprocessed messages: "))
    message
  }

  private def assertEndWorkerFails(
      handler: DataProcessorRPCHandlerInitializer,
      reason: String
  ): Unit = {
    val message = assertEndWorkerFails(handler)
    assert(message.contains(reason))
  }

  private def queueWithFifoControlMessage(): LinkedBlockingQueue[DPInputQueueElement] = {
    val queue = new LinkedBlockingQueue[DPInputQueueElement]()
    queue.put(
      FIFOMessageElement(
        WorkflowFIFOMessage(
          ChannelIdentity(COORDINATOR, workerId, isControl = true),
          0,
          ControlInvocation(METHOD_QUERY_STATISTICS, EmptyRequest(), rpcContext, 1)
        )
      )
    )
    queue
  }

  private def queueWithActorCommand(): LinkedBlockingQueue[DPInputQueueElement] = {
    val queue = new LinkedBlockingQueue[DPInputQueueElement]()
    queue.put(ActorCommandElement(Backpressure(enableBackpressure = true)))
    queue
  }

  "EndHandler" should "reply successfully when there are no unprocessed messages" in {
    val handler = createEndHandlerForQueue(new LinkedBlockingQueue[DPInputQueueElement]())

    assert(await(handler.endWorker(EmptyRequest(), rpcContext)) == EmptyReturn())
  }

  it should "fail when a FIFO control message is still queued" in {
    val handler = createEndHandlerForQueue(queueWithFifoControlMessage())

    assertEndWorkerFails(handler)
  }

  it should "fail when an actor command is still queued" in {
    val handler = createEndHandlerForQueue(queueWithActorCommand())

    assertEndWorkerFails(handler)
  }

  /**
    * A reply to one of this worker's own requests is not work, and the coordinator cannot order
    * every reply it owes before `EndWorker`: it defers region advancement to a later control round
    * so `EndWorker` follows the requests it has already handled, but a request still queued at the
    * coordinator when that advance runs — `workerExecutionCompleted`, emitted right after the last
    * `portCompleted` — is replied to afterwards, and the coordinator selects input channels out of
    * a `HashMap`, so there is no cross-channel order. Such a reply must not block termination.
    */
  private def coordinatorReply(seq: Long, commandId: Long): DPInputQueueElement =
    FIFOMessageElement(
      WorkflowFIFOMessage(
        ChannelIdentity(COORDINATOR, workerId, isControl = true),
        seq,
        ReturnInvocation(commandId, EmptyReturn())
      )
    )

  it should "reply successfully when only a coordinator reply is queued" in {
    val queue = new LinkedBlockingQueue[DPInputQueueElement]()
    queue.put(coordinatorReply(seq = 0, commandId = 3))
    val handler = createEndHandlerForQueue(queue)

    assert(await(handler.endWorker(EmptyRequest(), rpcContext)) == EmptyReturn())
    // The reply is only inspected, never consumed: the DP thread still fulfills its promise.
    assert(queue.size() == 1)
  }

  it should "reply successfully when several coordinator replies are queued" in {
    val queue = new LinkedBlockingQueue[DPInputQueueElement]()
    queue.put(coordinatorReply(seq = 0, commandId = 3))
    queue.put(coordinatorReply(seq = 1, commandId = 4))
    val handler = createEndHandlerForQueue(queue)

    assert(await(handler.endWorker(EmptyRequest(), rpcContext)) == EmptyReturn())
    assert(queue.size() == 2)
  }

  it should "fail when work is queued behind a coordinator reply" in {
    // The scan must not stop at the head: a reply followed by a real request is still work.
    val queue = new LinkedBlockingQueue[DPInputQueueElement]()
    queue.put(coordinatorReply(seq = 0, commandId = 3))
    queue.put(
      FIFOMessageElement(
        WorkflowFIFOMessage(
          ChannelIdentity(COORDINATOR, workerId, isControl = true),
          1,
          ControlInvocation(METHOD_QUERY_STATISTICS, EmptyRequest(), rpcContext, 5)
        )
      )
    )
    val handler = createEndHandlerForQueue(queue)

    assertEndWorkerFails(handler)
    assert(queue.size() == 2)
  }

  it should "not consume queued messages when it fails" in {
    val queue = queueWithFifoControlMessage()
    val handler = createEndHandlerForQueue(queue)

    assertEndWorkerFails(handler)
    assert(queue.size() == 1)
  }

  /**
    * The DP thread moves the whole arrival queue into per-channel FIFO queues before it processes
    * anything, and it picks a queued control message ahead of the rest of an unfinished batch, so
    * when `EndWorker` runs, data can still sit in a data channel or be half processed while the
    * arrival queue is empty. Control channels are not inspected: a reply to one of this worker's
    * own requests can legitimately sit behind `EndWorker` there, as the control-channel reply test
    * below shows.
    */
  private val upstreamWorkerId = ActorVirtualIdentity("Worker:WF1-test-upstream-main-0")
  private val dataChannelId = ChannelIdentity(upstreamWorkerId, workerId, isControl = false)
  private val schema = Schema().add("field1", AttributeType.INTEGER)

  private def tuple(value: Int): Tuple = TupleLike(value).enforceSchema(schema)

  private def dataMessage(seq: Long): WorkflowFIFOMessage =
    WorkflowFIFOMessage(dataChannelId, seq, DataFrame(Array(tuple(seq.toInt))))

  private def handlerWithEmptyArrivalQueue(): DataProcessorRPCHandlerInitializer =
    createEndHandlerForQueue(new LinkedBlockingQueue[DPInputQueueElement]())

  it should "fail when data is queued in a data channel and the arrival queue is empty" in {
    val handler = handlerWithEmptyArrivalQueue()
    handler.dp.inputGateway.getChannel(dataChannelId).acceptMessage(dataMessage(0))
    assert(handler.dp.inputManager.inputMessageQueue.isEmpty)

    assertEndWorkerFails(handler, "queued in data channel")
  }

  it should "fail when data is stashed out of order in a data channel" in {
    val handler = handlerWithEmptyArrivalQueue()
    val channel = handler.dp.inputGateway.getChannel(dataChannelId)
    // seq 1 arrives while seq 0 is missing, so it is stashed rather than queued.
    channel.acceptMessage(dataMessage(1))
    assert(!channel.hasMessage)

    assertEndWorkerFails(handler, "stashed out of order")
  }

  it should "fail when data is queued in a paused data channel" in {
    val handler = handlerWithEmptyArrivalQueue()
    val channel = handler.dp.inputGateway.getChannel(dataChannelId)
    channel.acceptMessage(dataMessage(0))
    handler.dp.pauseManager.pause(UserPause)
    assert(!channel.isEnabled)

    assertEndWorkerFails(handler, "(paused)")
  }

  it should "fail while an input batch is half consumed" in {
    val handler = handlerWithEmptyArrivalQueue()
    // What processDataPayload does with a two-tuple frame before it yields to a control message.
    handler.dp.inputManager.initBatch(dataChannelId, Array(tuple(0), tuple(1)))
    handler.dp.inputManager.getNextTuple
    assert(handler.dp.inputManager.hasUnfinishedInput)

    assertEndWorkerFails(handler, "unfinished input batch")
  }

  it should "fail while output is unfinished" in {
    val handler = handlerWithEmptyArrivalQueue()
    val outputIterator = handler.dp.outputManager.outputIterator
    outputIterator.setTupleOutput(
      Iterator[(TupleLike, Option[PortIdentity])]((TupleLike(0), None), (TupleLike(1), None))
    )
    outputIterator.next()
    assert(handler.dp.outputManager.hasUnfinishedOutput)

    assertEndWorkerFails(handler, "unfinished output")
  }

  it should "reply successfully when a data channel exists but is empty" in {
    val handler = handlerWithEmptyArrivalQueue()
    val channel = handler.dp.inputGateway.getChannel(dataChannelId)
    channel.acceptMessage(dataMessage(0))
    channel.take

    assert(await(handler.endWorker(EmptyRequest(), rpcContext)) == EmptyReturn())
  }

  it should "reply successfully when a coordinator reply is queued in the control channel" in {
    val handler = handlerWithEmptyArrivalQueue()
    val dataChannel = handler.dp.inputGateway.getChannel(dataChannelId)
    dataChannel.acceptMessage(dataMessage(0))
    dataChannel.take
    val controlChannelId = ChannelIdentity(rpcContext.sender, workerId, isControl = true)
    val controlChannel = handler.dp.inputGateway.getChannel(controlChannelId)
    controlChannel.acceptMessage(
      WorkflowFIFOMessage(controlChannelId, 0, ReturnInvocation(3, EmptyReturn()))
    )

    assert(await(handler.endWorker(EmptyRequest(), rpcContext)) == EmptyReturn())
    assert(controlChannel.hasMessage)
  }

  it should "leave queued data in place when it fails" in {
    val handler = handlerWithEmptyArrivalQueue()
    val channel = handler.dp.inputGateway.getChannel(dataChannelId)
    val message = dataMessage(0)
    channel.acceptMessage(message)

    assertEndWorkerFails(handler, "queued in data channel")
    assert(channel.hasMessage)
    assert(channel.take eq message)
    assert(!channel.hasMessage)
  }

  private def handlerWithOnlyFinalizeExecutor(): DataProcessorRPCHandlerInitializer = {
    val handler = handlerWithEmptyArrivalQueue()
    val output = handler.dp.outputManager
    assert(output.isMissingOutputPort)
    output.finalizeOutput()
    assert(output.outputIterator.queue.toList == List((FinalizeExecutor(), None)))
    handler
  }

  it should "reply successfully when a paused worker holds only `FinalizeExecutor`" in {
    val handler = handlerWithOnlyFinalizeExecutor()
    val dp = handler.dp
    dp.pauseManager.pause(UserPause)
    assert(dp.outputManager.hasUnfinishedOutput && dp.pauseManager.isPaused)

    assert(await(handler.endWorker(EmptyRequest(), rpcContext)) == EmptyReturn())
  }

  it should "fail while it holds only `FinalizeExecutor` and is not paused" in {
    val handler = handlerWithOnlyFinalizeExecutor()
    val dp = handler.dp
    assert(dp.outputManager.hasUnfinishedOutput && !dp.pauseManager.isPaused)

    assertEndWorkerFails(handler, "unfinished output")
  }
}
