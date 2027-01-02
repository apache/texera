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
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.EmbeddedControlMessageType.NO_ALIGNMENT
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  AsyncRPCContext,
  EmptyRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.EmptyReturn
import org.apache.texera.amber.engine.architecture.rpc.workerservice.WorkerServiceGrpc.METHOD_START_CHANNEL
import org.apache.texera.amber.engine.architecture.worker.DataProcessorRPCHandlerInitializer
import org.apache.texera.amber.error.ErrorUtils.safely

trait StartChannelHandler {
  this: DataProcessorRPCHandlerInitializer =>

  override def startChannel(
      request: EmptyRequest,
      ctx: AsyncRPCContext
  ): Future[EmptyReturn] = {
    val portId = dp.inputGateway.getChannel(dp.inputManager.currentChannelId).getPortId
    dp.sendECMToDataChannels(METHOD_START_CHANNEL, NO_ALIGNMENT)
    try {
      // A loop's states the worker emitted before it had an output port, on an input port that
      // another depends on, go on ahead of what it sends from this channel.
      dp.outputManager.emitHeldStates()
      val outputState = dp.executor.produceStateOnStart(portId.id)
      if (outputState.isDefined) {
        // Operator-ORIGINATED boundary state, so no LoopStart stamp
        // (loopCounter = 0, loopStartId = ""); see
        // `main_loop._process_state_frame` for how a Loop End treats it.
        dp.outputManager.emitState(outputState.get)
      }
    } catch safely {
      case e =>
        dp.handleExecutorException(e)
    }
    EmptyReturn()
  }
}
