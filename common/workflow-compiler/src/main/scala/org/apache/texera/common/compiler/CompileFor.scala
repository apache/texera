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

package org.apache.texera.common.compiler

import org.apache.texera.amber.core.storage.{RepositoryVersionResolver, ScanFileResolver}

/** What a workflow is compiled for, and with that what the compiler looks up. */
sealed trait CompileFor {

  /** Resolves the file names of scan sources. */
  def files: ScanFileResolver
}

object CompileFor {

  /**
    * To edit it: the schemas and the errors of its operators are shown. This happens on every edit,
    * so nothing else is looked up, and the plan is not one to execute.
    */
  final case class Editing(files: ScanFileResolver) extends CompileFor

  /**
    * To execute it: the plan holds everything that the operators name.
    *
    * @param repositories looks up the datasets and models that UDFs name
    */
  final case class Execution(files: ScanFileResolver, repositories: RepositoryVersionResolver)
      extends CompileFor
}
