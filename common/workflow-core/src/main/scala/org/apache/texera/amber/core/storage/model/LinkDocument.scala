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

package org.apache.texera.amber.core.storage.model

import org.apache.texera.amber.core.storage.InputLink
import org.apache.texera.amber.core.storage.model.LinkDocument.originOf
import org.apache.texera.amber.core.storage.util.HttpGet

import java.io.{File, IOException, InputStream}
import java.net.{HttpURLConnection, URI, URL}
import java.nio.file.{Files, Path}
import java.time.Instant
import scala.util.{Try, Using}

object LinkDocument {

  /** The scheme, host and port that `url` points to. */
  private def originOf(url: URL): (String, String, Int) =
    (
      url.getProtocol.toLowerCase,
      url.getHost.toLowerCase,
      if (url.getPort == -1) url.getDefaultPort else url.getPort
    )
}

/**
  * An input file that is read through its link, which is how an operator reads the files that its
  * plan names. The link has to point to the object store of this computing unit, and no error
  * message contains it.
  *
  * @param name what the error messages call the file
  * @param endpoint the only address that a link may point to
  */
class LinkDocument(link: InputLink, name: String, endpoint: String)
    extends VirtualDocument[Nothing]
    with AutoCloseable {

  private val url: URL =
    Try(new URL(link.url)).toOption
      .filter(url => originOf(url) == originOf(new URL(endpoint)))
      .getOrElse(
        throw new IllegalArgumentException(
          s"Cannot read $name: its link does not point to $endpoint, the only address that this " +
            "computing unit reads input files from."
        )
      )

  private var copy: Option[Path] = None

  /** Where the file is, without the part of the link that is secret. */
  override def getURI: URI = new URI(link.url.takeWhile(_ != '?'))

  override def asInputStream(): InputStream = {
    if (hasExpired) throw expired()
    val connection = HttpGet.send(url, purpose = s"read $name")
    connection.getResponseCode match {
      case HttpURLConnection.HTTP_OK =>
        new LengthCheckedInputStream(
          connection.getInputStream,
          connection.getContentLengthLong,
          name
        )
      // The clock of the store can be ahead of this one, and the link can expire in between.
      case HttpURLConnection.HTTP_FORBIDDEN if hasExpired => throw expired()
      case status =>
        throw new IOException(s"Cannot read $name: $endpoint answers HTTP $status.")
    }
  }

  private def hasExpired: Boolean = System.currentTimeMillis() >= link.expiresAtMs

  private def expired(): IOException =
    new IOException(
      s"The link to $name expired at ${Instant.ofEpochMilli(link.expiresAtMs)}. Execute the " +
        "workflow again to get a new one."
    )

  /** A copy of the file on this machine, for a reader that has to seek. `close` deletes it. */
  override def asFile(): File =
    copy.getOrElse {
      val file = Files.createTempFile("inputFile", ".tmp")
      try Using.resources(asInputStream(), Files.newOutputStream(file))(_.transferTo(_))
      catch {
        // A copy that did not finish is not the file.
        case e: Throwable =>
          Files.deleteIfExists(file)
          throw e
      }
      copy = Some(file)
      file
    }.toFile

  override def clear(): Unit = {
    copy.foreach(Files.deleteIfExists)
    copy = None
  }

  override def close(): Unit = clear()
}
