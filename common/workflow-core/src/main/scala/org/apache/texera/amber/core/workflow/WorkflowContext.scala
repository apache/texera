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

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.WorkflowContext.{
  DEFAULT_EXECUTION_ID,
  DEFAULT_WORKFLOW_ID,
  DEFAULT_WORKFLOW_SETTINGS
}

object WorkflowContext {
  val DEFAULT_EXECUTION_ID: ExecutionIdentity = ExecutionIdentity(1L)
  val DEFAULT_WORKFLOW_ID: WorkflowIdentity = WorkflowIdentity(1L)
  val DEFAULT_WORKFLOW_SETTINGS: WorkflowSettings = WorkflowSettings()

  // W3C Trace Context header names (https://www.w3.org/TR/trace-context/). Kept
  // here, not imported from the observability module, so workflow-core stays
  // dependency-free; TracePropagation uses the same constants on the other side.
  private[workflow] val TraceParentKey: String = "traceparent"
  private[workflow] val TraceStateKey: String = "tracestate"
}
class WorkflowContext(
    var workflowId: WorkflowIdentity = DEFAULT_WORKFLOW_ID,
    var executionId: ExecutionIdentity = DEFAULT_EXECUTION_ID,
    var workflowSettings: WorkflowSettings = DEFAULT_WORKFLOW_SETTINGS,
    var cuid: Option[Int] = None,
    // The Lakekeeper catalog name this execution writes into; becomes the `/wh/<name>`
    // URI segment. None routes to the shared default warehouse.
    var warehouse: Option[String] = None,
    // W3C trace-context captured at the web -> engine boundary (issue #9849), so the
    // engine can continue the same distributed trace that the web request started.
    // Plain strings (the standard `traceparent` / `tracestate` header values) keep
    // workflow-core free of any OpenTelemetry dependency; the observability module
    // reads them back through `traceCarrier`. None when telemetry is disabled or the
    // run was started without an active trace.
    var traceParent: Option[String] = None,
    var traceState: Option[String] = None
) {

  /**
    * The propagated trace context as a W3C text-map carrier, keyed by the
    * standard header names so `org.apache.texera.observability.TracePropagation`
    * can extract it without this module importing OpenTelemetry. Empty when no
    * trace was propagated, which `extract` turns into a harmless root context.
    */
  def traceCarrier: Map[String, String] =
    Map.empty[String, String] ++
      traceParent.map(WorkflowContext.TraceParentKey -> _) ++
      traceState.map(WorkflowContext.TraceStateKey -> _)
}
