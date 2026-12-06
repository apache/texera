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

/** The access of an execution to its namespace in the catalog. None is needed yet (#9833). */
trait CatalogAccess {

  /** Gives the plan's execution access to its namespace, and answers the token it uses there. */
  def grant(plan: ExecutionPlan): Option[String]
}

object CatalogAccess {

  /** Grants nothing: the catalog does not ask who uses it. */
  val None: CatalogAccess = _ => Option.empty
}
