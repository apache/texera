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

package org.apache.texera.web.model.http.request.execution

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.annotation.JsonDeserialize
import org.apache.texera.amber.core.workflow.WorkflowSettings

/** The earlier execution to replay, and the id of the interaction to replay up to. */
case class ReplayExecutionInfo(
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    eid: Long,
    interaction: String
)

/**
  * The body of `POST /api/executions`: what to execute, and how.
  *
  * @param logicalPlan      the workflow. The Dashboard Service hands it on to the Workflow Compiling
  *                         Service as it is.
  * @param workflowSettings None for the defaults
  * @param warehouseId      the `user_warehouse` the execution writes into. Required while per-user
  *                         warehouses are enabled; absent, the shared one is used (#7751).
  */
case class CreateExecutionRequest(
    wid: Int,
    computingUnitId: Int,
    logicalPlan: JsonNode,
    engineVersion: String,
    executionName: String = "",
    workflowSettings: Option[WorkflowSettings] = None,
    warehouseId: Option[Int] = None,
    emailNotificationEnabled: Boolean = false,
    replayFromExecution: Option[ReplayExecutionInfo] = None
)
