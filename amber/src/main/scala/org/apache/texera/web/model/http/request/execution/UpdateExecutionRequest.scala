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

/**
  * The body of `POST /api/execution/update` on a computing unit: an operator that was changed while the
  * execution is paused.
  *
  * @param update          what the operator executes from then on, as the text of an `OperatorUpdate`. As
  *                        a plan, it can hold a password, so it is never logged or stored.
  * @param computingUnitId the unit of the execution: locally, one process serves all of them
  */
case class UpdateExecutionRequest(update: String, computingUnitId: Int) {

  /** Without the update, so that it does not end up in a log. */
  override def toString: String = s"UpdateExecutionRequest(computingUnitId=$computingUnitId)"
}
