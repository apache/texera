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

import org.apache.texera.amber.core.executor.OperatorInputs
import org.apache.texera.amber.core.storage.{
  DatasetVersionLister,
  FileResolver,
  InputFileLocator,
  LakeFSDatasetVersionLister,
  LakeFSInputFileLocator,
  RepositoryVersionResolver,
  ScanFileResolver
}
import org.apache.texera.common.config.ApplicationConfig

import java.net.URI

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
    * @param locator      says where the files are that the operators read
    * @param lister       lists the files of the dataset versions that File Listers name
    */
  final case class Execution(
      files: ScanFileResolver,
      repositories: RepositoryVersionResolver,
      locator: InputFileLocator,
      lister: DatasetVersionLister
  ) extends CompileFor {

    /** `inputs` with where each file is, and with the files of the version that they name. */
    def lookUp(inputs: OperatorInputs): OperatorInputs =
      inputs.copy(
        files = inputs.files.map(file => file.copy(address = locator.locate(new URI(file.name)))),
        listing = inputs.listing.map(listing => lister.list(listing.versionPath))
      )
  }

  object Execution {

    /** Finds the files in LakeFS, as every deployment does. */
    def apply(files: ScanFileResolver, repositories: RepositoryVersionResolver): Execution =
      Execution(
        files,
        repositories,
        LakeFSInputFileLocator,
        new LakeFSDatasetVersionLister(repositories, ApplicationConfig.maxListedFiles)
      )

    /** Looks everything up with the access of user `uid`, who executes the workflow. */
    def forUser(uid: Integer): Execution =
      Execution(FileResolver.forUser(uid), FileResolver.repositoryVersionResolverForUser(uid))
  }
}
