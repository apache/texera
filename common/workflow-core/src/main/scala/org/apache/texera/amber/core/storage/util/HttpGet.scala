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

package org.apache.texera.amber.core.storage.util

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.common.util.RetryUtil

import java.io.IOException
import java.net.{HttpURLConnection, URL}

/** Sends a GET, and sends it again if the server does not answer or fails itself (5xx). */
private[storage] object HttpGet extends LazyLogging {

  private val ConnectTimeoutMs = 30 * 1000
  // The time between two parts of the answer, not the time that the whole answer takes.
  private val ReadTimeoutMs = 60 * 1000

  private val MaxAttempts = 3
  private val InitialDelayMs = 500L

  private class ServerUnavailableException(message: String, cause: Throwable = null)
      extends IOException(message, cause)

  /**
    * The answer of the server, whatever its status is below 500. The errors that this throws name
    * the server but not the rest of the URL, which can hold a secret.
    *
    * @param purpose a verb phrase for the error messages: "read people.csv"
    */
  def send(
      url: URL,
      purpose: String,
      headers: Map[String, String] = Map.empty
  ): HttpURLConnection =
    RetryUtil.withBackoff(
      description = purpose,
      maxAttempts = MaxAttempts,
      initialDelayMillis = InitialDelayMs,
      onRetry = attempt => logger.warn(attempt.message),
      shouldRetry = _.isInstanceOf[ServerUnavailableException]
    ) {
      val server = s"${url.getProtocol}://${url.getAuthority}"
      val connection = url.openConnection().asInstanceOf[HttpURLConnection]
      headers.foreach { case (name, value) => connection.setRequestProperty(name, value) }
      // A redirect could lead to any address.
      connection.setInstanceFollowRedirects(false)
      connection.setConnectTimeout(ConnectTimeoutMs)
      connection.setReadTimeout(ReadTimeoutMs)
      val status =
        try connection.getResponseCode
        catch {
          case e: IOException =>
            connection.disconnect()
            throw new ServerUnavailableException(s"$server does not answer", e)
        }
      if (status >= 500) {
        connection.disconnect()
        throw new ServerUnavailableException(s"$server answers HTTP $status")
      }
      connection
    }
}
