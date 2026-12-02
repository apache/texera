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

package org.apache.texera.amber.engine.e2e

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.texera.amber.core.executor.LinksByName
import org.apache.texera.amber.core.storage.InputLink
import org.apache.texera.amber.engine.architecture.coordinator.Workflow
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.service.util.ObjectStorePresigner
import org.apache.texera.web.service.execution.LakeFSInputLinker
import org.scalatest.{BeforeAndAfterAll, Suite}

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.CollectionHasAsScala

/**
  * A dataset version whose files the engine reads through links. A server of this JVM is the object
  * store that has the files, and the File Service, which gives links to them by name. There is no
  * LakeFS, which the engine does not need.
  */
trait DatasetFilesFixture extends BeforeAndAfterAll { this: Suite =>

  /** The content of each file, by its path in the version. */
  protected def datasetFiles: Map[String, String]

  protected val versionPath = "/dataset/ada@texera.io/letters/v1"

  private val tokenOfUser = "token-of-the-user"
  private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
  private val endpoint = s"http://127.0.0.1:${server.getAddress.getPort}"
  private val endpointOfEngine = StorageConfig.inputLinksEndpoint
  private val requests = new ConcurrentLinkedQueue[String]()

  private def presigner(lifetime: Duration): ObjectStorePresigner =
    new ObjectStorePresigner(endpoint, "us-west-2", "texera", "password", lifetime)

  /** `workflow`, with the links that the Dashboard Service adds to the plan of an execution. */
  protected def linked(
      workflow: Workflow,
      lifetime: Duration = Duration.ofMinutes(10)
  ): Workflow = {
    val linker = new LakeFSInputLinker(
      presigner(lifetime),
      _ => LinksByName(s"$endpoint/api/input-link", tokenOfUser)
    )
    workflow.copy(physicalPlan = linker.link(workflow.physicalPlan, new User))
  }

  /** Where the object store has a file. As in LakeFS, its key says nothing about its path. */
  protected def addressOf(file: String): String =
    s"s3://texera-dataset/data/${Integer.toHexString(file.hashCode)}"

  /** The result of `execution`, and what the engine asked for during it, e.g. "read a.txt". */
  protected def recorded[T](execution: => T): (T, Seq[String]) = {
    requests.clear()
    val result = execution
    (result, requests.asScala.toList)
  }

  private def answerTo(exchange: HttpExchange): (Int, Array[Byte]) = {
    val uri = exchange.getRequestURI
    uri.getPath match {
      case "/api/input-link" =>
        val name = URLDecoder.decode(uri.getRawQuery.stripPrefix("name="), UTF_8)
        val file = name.stripPrefix(s"$versionPath/")
        requests.add(s"name $file")
        if (exchange.getRequestHeaders.getFirst("Authorization") != s"Bearer $tokenOfUser") {
          401 -> Array.empty
        } else if (!datasetFiles.contains(file)) 404 -> Array.empty
        else {
          val link: InputLink = presigner(Duration.ofMinutes(10)).linkTo(addressOf(file))
          200 -> objectMapper.writeValueAsBytes(link)
        }
      case path =>
        val file = datasetFiles.keys.find(file => addressOf(file) == s"s3:/$path")
        requests.add(s"read ${file.getOrElse(path)}")
        if (!uri.getRawQuery.contains("X-Amz-Signature=")) 403 -> Array.empty
        else file.fold(404 -> Array.empty[Byte])(200 -> datasetFiles(_).getBytes(UTF_8))
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    server.createContext(
      "/",
      exchange =>
        try {
          val (status, body) = answerTo(exchange)
          exchange.sendResponseHeaders(status, if (body.isEmpty) -1 else body.length.toLong)
          exchange.getResponseBody.write(body)
        } finally exchange.close()
    )
    server.start()
    StorageConfig.inputLinksEndpoint = endpoint
  }

  override def afterAll(): Unit = {
    StorageConfig.inputLinksEndpoint = endpointOfEngine
    server.stop(0)
    super.afterAll()
  }
}
