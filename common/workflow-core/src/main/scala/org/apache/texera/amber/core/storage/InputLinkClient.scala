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

import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.executor.LinksByName
import org.apache.texera.amber.core.storage.util.HttpGet
import org.apache.texera.amber.util.JSONUtils.objectMapper

import java.io.IOException
import java.net.{HttpURLConnection, URL, URLEncoder}
import java.nio.charset.StandardCharsets

/**
  * Asks the File Service for a link to a file whose name an operator only learns during the
  * execution. An operator asks no Texera service for anything else.
  */
private[core] object InputLinkClient {

  /**
    * @param name /dataset/ownerEmail/datasetName/versionName/file
    * @throws FileNotFoundException if there is no such file that the user who executes may read
    */
  def linkTo(name: String, source: LinksByName): InputLink = {
    val connection = HttpGet.send(
      new URL(s"${source.endpoint}?name=${URLEncoder.encode(name, StandardCharsets.UTF_8)}"),
      purpose = s"get a link to $name",
      headers = Map("Authorization" -> s"Bearer ${source.token}")
    )
    try {
      connection.getResponseCode match {
        case HttpURLConnection.HTTP_OK =>
          objectMapper.readValue(connection.getInputStream, classOf[InputLink])
        case HttpURLConnection.HTTP_NOT_FOUND => throw new FileNotFoundException(name)
        case HttpURLConnection.HTTP_UNAUTHORIZED =>
          throw new IOException(
            s"Cannot get a link to $name: the token of this execution has expired. Execute the " +
              "workflow again to get a new one."
          )
        case status =>
          throw new IOException(
            s"Cannot get a link to $name: the File Service answers HTTP $status."
          )
      }
    } finally connection.disconnect()
  }
}
