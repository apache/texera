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

package org.apache.texera.amber.core.storage

import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity

/**
  * The Iceberg namespace of an execution. It holds all tables of the execution and no others, so an
  * execution can be deleted, or given access to, as a whole.
  *
  * Python workers build the same name in `execution_namespace.py`. No other code builds it.
  */
object ExecutionNamespace {

  def nameOf(executionId: ExecutionIdentity): String = s"execution-${executionId.id}"
}
