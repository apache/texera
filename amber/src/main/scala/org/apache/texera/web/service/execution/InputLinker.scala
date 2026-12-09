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

package org.apache.texera.web.service.execution

import org.apache.texera.amber.core.workflow.ExecutionPlan

/** Adds a link to each input file to the plan of an execution. None are added yet (#5013). */
trait InputLinker {

  /** `plan`, with a link to each file that user `uid` may read and the plan names. */
  def link(plan: ExecutionPlan, uid: Integer): ExecutionPlan
}

object InputLinker {

  /** Links nothing: the engine still asks for each link itself. */
  val None: InputLinker = (plan, _) => plan
}
