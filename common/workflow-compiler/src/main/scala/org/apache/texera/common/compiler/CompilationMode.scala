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

/**
  * Whether a workflow is compiled while it is edited or for an execution. The mode decides what
  * the compiler looks up, and holds the resolvers for it.
  */
sealed trait CompilationMode {

  /** Resolves the file names of scan sources. */
  def files: ScanFileResolver
}

object CompilationMode {

  /**
    * The workflow is being edited: the compiler returns the schemas and the errors of its
    * operators. This runs on every edit, so only the file names of scan sources are looked up,
    * and the plan is not meant to be executed.
    */
  final case class Editing(files: ScanFileResolver) extends CompilationMode

  /**
    * The workflow is about to be executed: the compiler also looks up what the operators name, so
    * that the plan holds everything that the engine needs.
    *
    * @param repositories looks up the dataset and model versions that UDFs name
    */
  final case class Execution(files: ScanFileResolver, repositories: RepositoryVersionResolver)
      extends CompilationMode
}
