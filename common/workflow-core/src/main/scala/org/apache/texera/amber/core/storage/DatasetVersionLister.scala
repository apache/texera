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

import org.apache.texera.amber.core.executor.FileListing
import org.apache.texera.amber.core.storage.util.LakeFSStorageClient

/** Lists the files of a dataset version when a plan is made for an execution. */
trait DatasetVersionLister {

  /**
    * @param versionPath /dataset/ownerEmail/datasetName/versionName
    * @throws org.apache.commons.vfs2.FileNotFoundException if there is no such version that the
    *                                                       user who executes may read
    */
  def list(versionPath: String): FileListing
}

/**
  * Asks LakeFS for the files.
  *
  * @param versions finds the versions that the user who executes may read
  * @param maxFiles a version with more files is refused, because the plan contains their names
  */
class LakeFSDatasetVersionLister(versions: RepositoryVersionResolver, maxFiles: Int)
    extends DatasetVersionLister {

  override def list(versionPath: String): FileListing = {
    val version = FileResolver
      .parseDatasetVersion(versionPath)
      .getOrElse(
        throw new IllegalArgumentException(
          s"Invalid dataset version path '$versionPath'; expected " +
            "/dataset/ownerEmail/datasetName/versionName"
        )
      )
    val (repositoryName, commitHash) = versions.resolve(version)
    val files =
      LakeFSStorageClient.retrieveObjectsOfVersion(
        repositoryName,
        commitHash,
        atMost = maxFiles + 1
      )
    if (files.size > maxFiles) {
      throw new IllegalArgumentException(
        s"$version has more than $maxFiles files, which is the most that can be listed."
      )
    }
    FileListing(version, files.map(_.getPath))
  }
}
