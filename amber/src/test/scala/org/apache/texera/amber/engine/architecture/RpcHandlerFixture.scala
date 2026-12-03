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

package org.apache.texera.amber.engine.architecture

import org.apache.texera.amber.core.executor.OperatorExecutor
import org.apache.texera.amber.core.tuple.{Tuple, TupleLike}
import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.AsyncRPCContext
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.MainThreadDelegateMessage
import org.apache.texera.amber.engine.architecture.worker.{
  DataProcessor,
  DataProcessorRPCHandlerInitializer
}
import org.apache.texera.amber.engine.common.ambermessage.WorkflowFIFOMessage
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR

import java.util.concurrent.LinkedBlockingQueue
import scala.collection.mutable.ArrayBuffer

/** Setup shared by the coordinator-side and worker-side promise-handler specs. */
object RpcHandlerFixture {
  type OutputHandler = Either[MainThreadDelegateMessage, WorkflowFIFOMessage] => Unit

  /**
    * Builds a handler around an output handler that records every FIFO message and drops
    * main-thread hand-offs, and returns it with the recorded messages.
    */
  def captureOutput[T](create: OutputHandler => T): (T, ArrayBuffer[WorkflowFIFOMessage]) = {
    val sent = ArrayBuffer[WorkflowFIFOMessage]()
    (create(_.foreach(sent += _)), sent)
  }

  /** A worker's identity, the coordinator's RPC context for it, and handlers on a bare DP. */
  trait Worker {
    protected def workerId: ActorVirtualIdentity
    protected lazy val rpcContext: AsyncRPCContext = AsyncRPCContext(COORDINATOR, workerId)

    /** A handler on a `DataProcessor` with no actor around it and a fresh input queue. */
    protected def bareHandler(
        executor: OperatorExecutor = null,
        outputHandler: OutputHandler = _ => ()
    ): DataProcessorRPCHandlerInitializer = {
      val dp = new DataProcessor(workerId, outputHandler, new LinkedBlockingQueue())
      dp.executor = executor
      new DataProcessorRPCHandlerInitializer(dp)
    }
  }

  /**
    * Emits nothing. On its own it is neither a source nor `CheckpointSupport`, so a handler
    * takes its non-source and skip branches for it. Executors that add `CheckpointSupport`
    * extend it only for the empty `processTuple`.
    */
  class PlainExecutor extends OperatorExecutor {
    override def processTuple(tuple: Tuple, port: Int): Iterator[TupleLike] = Iterator.empty
  }
}
