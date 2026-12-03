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

package org.apache.texera.amber.core.workflow

/**
  * The codes persisted in `workflow_executions.status` for an execution that has ended. These are
  * the collapsed codes produced by amber's `Utils.maptoStatusCode`, NOT the ordinals of
  * `WorkflowAggregatedState`, and the services that read them cannot depend on the amber module to
  * reuse either. Keep this in sync with `Utils.maptoStatusCode`.
  *
  * Only the terminal codes are listed, and every other code means an execution still in flight.
  * That direction matters: `maptoStatusCode` collapses PAUSING, RESUMING, UNKNOWN and TERMINATED
  * alike to -1, so enumerating the non-terminal codes instead would make a paused-or-resuming
  * execution look ended.
  *
  * Every execution ends: the Dashboard Service records one as failed when its computing unit is gone.
  */
object TerminalWorkflowExecutionStatus extends Enumeration {
  val Completed: Value = Value(3)
  val Failed: Value = Value(4)
  val Killed: Value = Value(5)

  def dbStatuses: Seq[java.lang.Short] =
    values.toSeq.map(status => Short.box(status.id.toShort))
}
