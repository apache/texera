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

import java.net.URI

/**
  * An execution as the engine gets it: the physical plan, and the workflow, the settings and the
  * warehouse that it is executed with. [[PhysicalPlanCodec]] writes it as text and reads it back.
  *
  * @param replay    what to replay of an earlier execution; None for nothing
  * @param replayLog where the execution writes its replay log, an absolute URI; None when it writes
  *                  none
  * @param namespace the Iceberg namespace that was created for the tables of the execution; None
  *                  before that
  */
final case class ExecutionPlan(
    context: WorkflowContext,
    plan: PhysicalPlan,
    replay: Option[ReplaySource] = None,
    replayLog: Option[URI] = None,
    namespace: Option[String] = None
)

/**
  * The replay log of an earlier execution, up to one interaction.
  *
  * @param logLocation where the log is, an absolute URI
  * @param interaction the id of the embedded control message to replay up to
  */
final case class ReplaySource(logLocation: URI, interaction: String)
