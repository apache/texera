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
  * The body of `POST /api/execution/start` on a computing unit: an execution that the Dashboard
  * Service created, for the unit to start.
  *
  * @param plan            the physical plan, as the text `PhysicalPlanCodec` writes. It holds links to
  *                        the input files, and can hold a password, for example of a SQL source, so it
  *                        is never logged or stored.
  * @param computingUnitId the unit the execution was created for: locally, one process serves all of
  *                        them
  * @param catalogToken    what the execution uses the Iceberg catalog with (#9833)
  * @param emailLinkBase   where the user works with Texera, e.g. `http://texera.example.com/`, when
  *                        they want an e-mail about each change of the status: the e-mail links to
  *                        the workflow there
  */
case class StartExecutionRequest(
    plan: String,
    computingUnitId: Int,
    catalogToken: Option[String] = None,
    emailLinkBase: Option[String] = None
) {

  /** Without the plan and the token, so that neither ends up in a log. */
  override def toString: String = s"StartExecutionRequest(computingUnitId=$computingUnitId)"
}
