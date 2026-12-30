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

/**
  * A physical plan with what the engine needs to execute it. [[PhysicalPlanSerde]] serializes and
  * deserializes it.
  *
  * It holds only values, and none that differs between computing units: the unit that executes the
  * plan makes its [[WorkflowContext]] of them.
  *
  * @param workflowSettings the settings of the execution, which also say which results are kept
  * @param warehouse        the warehouse that the execution writes to. None is the shared default.
  * @param matchedResults   the saved results that operators may read, by the output port of each.
  *                         The cache lookup adds them after the compile, before the plan is
  *                         serialized: see [[WorkflowContext.matchedResults]].
  */
final case class ExecutablePhysicalPlan(
    workflowId: WorkflowIdentity,
    executionId: ExecutionIdentity,
    workflowSettings: WorkflowSettings,
    warehouse: Option[String],
    matchedResults: Map[GlobalPortIdentity, CachedResult],
    physicalPlan: PhysicalPlan
)
