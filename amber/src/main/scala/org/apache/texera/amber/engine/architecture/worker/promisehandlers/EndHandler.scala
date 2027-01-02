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

import com.twitter.util.Future
import org.apache.texera.amber.engine.architecture.messaginglayer.AmberFIFOChannel
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  AsyncRPCContext,
  EmptyRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.{
  EmptyReturn,
  ReturnInvocation
}
import org.apache.texera.amber.engine.architecture.worker.DataProcessorRPCHandlerInitializer
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.{
  DPInputQueueElement,
  FIFOMessageElement
}

/**
  * The EndWorker control message is needed to ensure that a worker has no work left before
  * termination: nothing but replies in its arrival queue, nothing in its data channels, and no
  * input batch or output half processed. Control channels are not checked, nor is a paused
  * worker's output.
  */
trait EndHandler {
  this: DataProcessorRPCHandlerInitializer =>

  /**
    * The response of endWorker to the coordinator indicates that this worker has finished not only
    * the data processing logic, but also the processing of all the control messages.
    *
    * A queued reply to one of this worker's own requests does not count: it carries no work (see
    * `findUnprocessedWork`), and the coordinator cannot order all of its replies before `EndWorker`.
    * The coordinator defers region advancement to a later control round precisely so that
    * `EndWorker` follows the replies it owes (see `PortCompletedHandler`), but that only orders
    * requests it has already handled. A request of this worker's that is still queued at the
    * coordinator when the deferred advance runs — `workerExecutionCompleted`, which the worker
    * emits right after its last `portCompleted` — is replied to afterwards, and the coordinator
    * picks its input channels out of a `HashMap` (`NetworkInputGateway.tryPickControlChannel`), so
    * there is no cross-channel order to rely on.
    */
  override def endWorker(
      request: EmptyRequest,
      ctx: AsyncRPCContext
  ): Future[EmptyReturn] = {
    // Ensure this is really the last message that asks this worker to do anything.
    val pendingWork = findUnprocessedWork
    if (pendingWork.isDefined) {
      logger.warn(
        s"Received EndHandler before all messages are processed. Unprocessed work: " +
          s"${pendingWork.get}"
      )
      return Future.exception(
        new IllegalStateException(s"worker still has unprocessed messages: ${pendingWork.get}")
      )
    }
    // Now we can safely acknowledge that this worker can be terminated.
    EmptyReturn()
  }

  /**
    * A description of the first unprocessed work found, if any: an element of the arrival queue
    * that represents work, a message queued or stashed in a data channel, or an unfinished input
    * batch or output.
    *
    * A `ReturnInvocation` is excluded: processing one only fulfills a promise for a request this
    * worker already issued (`AmberProcessor.processDCM`), and every worker-to-coordinator call
    * discards its future, so nothing is pending on it. Everything else — control invocations, data,
    * embedded control messages, timer-based controls, actor commands — still blocks termination, so
    * the coordinator retries and this worker drains it first.
    *
    * The arrival queue (this worker's, not its actor mailbox) is not enough: the DP thread moves
    * all of it into per-channel queues before it processes anything, and it picks a queued
    * control message ahead of the rest of an unfinished batch. So every data channel is checked
    * too, paused or not, since a paused channel's data is still unprocessed. Control channels are
    * not: a reply to one of this worker's requests can legitimately sit behind `EndWorker` there
    * (see `endWorker`). At termination each of these holds at most a couple of elements.
    *
    * A paused worker's unfinished output is not counted: `DPThread` never continues output while
    * a worker is paused, and Resume skips completed regions, so `EndWorker` would fail until the
    * coordinator gives up. Once all ports in its region are complete, only `FinalizeExecutor` can
    * remain in the output iterator.
    */
  private def findUnprocessedWork: Option[String] = {
    val iterator = dp.inputManager.inputMessageQueue.iterator()
    while (iterator.hasNext) {
      val element = iterator.next()
      val isWork = element match {
        case FIFOMessageElement(message) => !message.payload.isInstanceOf[ReturnInvocation]
        case _                           => true
      }
      if (isWork) {
        return Some(describe(element))
      }
    }
    dp.inputGateway.getAllDataChannels.find(_.hasPendingMessage) match {
      case Some(channel)                              => Some(describe(channel))
      case None if dp.inputManager.hasUnfinishedInput => Some("unfinished input batch")
      case None if dp.outputManager.hasUnfinishedOutput && !dp.pauseManager.isPaused =>
        Some("unfinished output")
      case None => None
    }
  }

  /** Identifies a queued element without logging payload contents. */
  private def describe(element: DPInputQueueElement): String =
    element match {
      case FIFOMessageElement(message) =>
        s"${message.payload.getClass.getSimpleName} on ${message.channelId}"
      case other => other.getClass.getSimpleName
    }

  /** Identifies a data channel that still holds a message, without logging its contents. */
  private def describe(channel: AmberFIFOChannel): String = {
    val where = if (channel.hasMessage) "queued" else "stashed out of order"
    val paused = if (channel.isEnabled) "" else " (paused)"
    s"message $where in data channel ${channel.channelId}$paused"
  }
}
