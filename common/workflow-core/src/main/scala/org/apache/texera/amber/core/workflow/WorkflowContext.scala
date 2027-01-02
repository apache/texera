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
}
class WorkflowContext(
    var workflowId: WorkflowIdentity = DEFAULT_WORKFLOW_ID,
    var executionId: ExecutionIdentity = DEFAULT_EXECUTION_ID,
    var workflowSettings: WorkflowSettings = DEFAULT_WORKFLOW_SETTINGS,
    var cuid: Option[Int] = None,
    // The Lakekeeper catalog name this execution writes into; becomes the `/wh/<name>`
    // URI segment. None routes to the shared default warehouse.
    var warehouse: Option[String] = None,
    // Saved results found for output ports of this run, keyed by port; operators that read
    // those ports may read the saved results instead (a port's own operator, if it runs,
    // still computes it). The scheduler reads them from the context that the computing unit
    // makes of the deserialized plan. So the cache lookup, which needs the compiled plan, puts
    // them into the ExecutablePhysicalPlan before it is serialized: set on the context of the
    // compiler after the compile, they would never reach the scheduler. No request type carries
    // them, so the editor cannot supply them. Empty means the scheduler runs exactly as it does
    // without a cache.
    var matchedResults: Map[GlobalPortIdentity, CachedResult] = Map.empty
)
