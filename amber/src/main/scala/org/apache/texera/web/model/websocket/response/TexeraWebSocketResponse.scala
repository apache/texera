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

package org.apache.texera.web.model.websocket.response

import org.apache.texera.web.model.websocket.event.TexeraWebSocketEvent

case class HeartBeatResponse() extends TexeraWebSocketEvent

case class ModifyLogicResponse(
    opId: String,
    isValid: Boolean,
    errorMessage: String
) extends TexeraWebSocketEvent

/**
  * Answers a `WorkflowExecuteRequest`, once its run has started or it is certain that it never will.
  * Only the sender gets it: the run's other events go to every session of the workflow, and none of
  * them tells whose request the run came from.
  *
  * @param executionId  the run's execution; absent if the run never starts.
  * @param errorMessage why the run never starts; empty if it has started.
  */
case class WorkflowExecuteResponse(
    executionId: Option[Long],
    errorMessage: String
) extends TexeraWebSocketEvent

case class ModifyLogicCompletedEvent(
    opIds: List[String]
) extends TexeraWebSocketEvent

case class ClusterStatusUpdateEvent(numWorkers: Int) extends TexeraWebSocketEvent

case class RegionUpdateEvent(regions: List[(Long, List[String])]) extends TexeraWebSocketEvent
