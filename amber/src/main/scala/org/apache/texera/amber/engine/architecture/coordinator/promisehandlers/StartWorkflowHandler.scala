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

package org.apache.texera.amber.engine.architecture.coordinator.promisehandlers

import com.twitter.util.Future
import org.apache.texera.amber.engine.architecture.coordinator.CoordinatorAsyncRPCHandlerInitializer
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  AsyncRPCContext,
  EmptyRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.StartWorkflowResponse
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.RUNNING
import io.opentelemetry.api.trace.StatusCode

/** start the workflow by starting the source workers
  * note that this SHOULD only be called once per workflow
  *
  * possible sender: client
  */
trait StartWorkflowHandler {
  this: CoordinatorAsyncRPCHandlerInitializer =>

  override def startWorkflow(
      request: EmptyRequest,
      ctx: AsyncRPCContext
  ): Future[StartWorkflowResponse] = {
    if (cp.workflowExecution.getState.isUninitialized) {
      // The engine's entry point into a run: span it as a child of the web
      // request's trace so the handoff that was previously dark now shows the
      // engine beginning work on the same timeline (issue #9849). The span ends
      // when the first region advance resolves, keeping it leak-free.
      val span = cp.startEngineSpan("engine.startWorkflow")
      cp.workflowExecutionManager
        .advanceRegionExecutions(cp.actorService)
        .map(_ => {
          cp.coordinatorTimerService.enableStatusUpdate()
          cp.coordinatorTimerService.enableRuntimeStatisticsCollection()
          StartWorkflowResponse(RUNNING)
        })
        .onFailure(t => {
          span.recordException(t)
          span.setStatus(StatusCode.ERROR)
        })
        .ensure(span.end())
    } else {
      StartWorkflowResponse(cp.workflowExecution.getState)
    }
  }

}
