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

package org.apache.texera.web.storage

import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.common.ExecutionRecorder
import org.apache.texera.amber.engine.common.executionruntimestate.{
  ExecutionBreakpointStore,
  ExecutionConsoleStore,
  ExecutionMetadataStore,
  ExecutionStatsStore
}
import org.apache.texera.web.observability.WorkflowMetricsRecorder

/**
  * The states within one execution.
  *
  * @param recorder records the status for the services.
  */
class ExecutionStateStore(val recorder: ExecutionRecorder = ExecutionRecorder.none) {
  val statsStore = new StateStore(ExecutionStatsStore())
  val metadataStore = new StateStore(ExecutionMetadataStore())
  val consoleStore = new StateStore(ExecutionConsoleStore())
  val breakpointStore = new StateStore(ExecutionBreakpointStore())
  val reconfigurationStore = new StateStore(ExecutionReconfigurationStore())

  val resultUris = new ResultUris

  def getAllStores: Iterable[StateStore[_]] = {
    Iterable(statsStore, consoleStore, breakpointStore, metadataStore, reconfigurationStore)
  }

  /**
    * Changes the status of the execution. Nothing else does, so that each change is recorded.
    *
    * An execution ends once: when it has ended, neither its status nor its errors change any more.
    *
    * @param errors why the execution has this status.
    * @return whether the execution had not ended yet.
    */
  def transitionTo(
      status: WorkflowAggregatedState,
      errors: Iterable[WorkflowFatalError] = Nil
  ): Boolean = {
    var changed = false
    metadataStore.updateState { metadata =>
      changed = !ExecutionRecorder.isEnd(metadata.state)
      if (changed) {
        recorder.recordStatus(status)
        WorkflowMetricsRecorder.onStateChange(metadata.executionId, metadata.state, status)
        metadata.withState(status).addAllFatalErrors(errors)
      } else {
        metadata
      }
    }
    if (changed && ExecutionRecorder.isEnd(status)) {
      statsStore.updateState(_.withEndTimeStamp(System.currentTimeMillis()))
    }
    changed
  }
}
