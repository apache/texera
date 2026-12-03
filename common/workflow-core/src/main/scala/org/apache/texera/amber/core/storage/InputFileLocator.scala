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

import io.lakefs.clients.sdk.ApiException
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.storage.model.OnVersionedFileResource
import org.apache.texera.amber.core.storage.util.LakeFSStorageClient

import java.net.{HttpURLConnection, URI}

/**
  * Says where the files of a plan are, when the plan is made for an execution. It does not check
  * access: it is only asked about files that were resolved for the user who executes.
  */
trait InputFileLocator {

  /**
    * @param file the URI that the name of the file was resolved to
    * @return the object that holds the file, s3://bucket/key
    * @throws org.apache.commons.vfs2.FileNotFoundException if there is no such file
    */
  def locate(file: URI): String
}

/** Asks LakeFS which object holds a file of a dataset or a model. */
object LakeFSInputFileLocator extends InputFileLocator {

  override def locate(file: URI): String =
    DocumentFactory.openReadonlyDocument(file) match {
      case versioned: OnVersionedFileResource =>
        try LakeFSStorageClient.getPhysicalAddress(
          versioned.getRepositoryName(),
          versioned.getVersionHash(),
          versioned.getFileRelativePath()
        )
        catch {
          case e: ApiException if e.getCode == HttpURLConnection.HTTP_NOT_FOUND =>
            throw new FileNotFoundException(FileResolver.pathInVersion(file))
        }
      case _ =>
        throw new IllegalArgumentException(s"$file is not a file of a dataset or a model.")
    }
}
