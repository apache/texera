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

package org.apache.texera.web.model.http.response.execution

import com.fasterxml.jackson.databind.JsonNode

/**
  * What `POST /api/executions` answers for a workflow with errors (400).
  *
  * @param operatorErrors the error of each operator that has one, a `WorkflowFatalError` by the
  *                       operator's id. Empty when the workflow as a whole has an error, such as a
  *                       cycle; the message says which.
  */
case class WorkflowErrorsResponse(code: Int, message: String, operatorErrors: JsonNode)
