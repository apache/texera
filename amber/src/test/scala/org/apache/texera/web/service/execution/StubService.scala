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

package org.apache.texera.web.service.execution

import com.fasterxml.jackson.databind.JsonNode
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.web.service.execution.StubService.{Answer, Request}

import java.net.{InetAddress, InetSocketAddress, URI}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{ConcurrentLinkedQueue, ExecutorService, Executors}
import scala.jdk.CollectionConverters.CollectionHasAsScala

object StubService {

  final case class Request(method: String, path: String, authorization: String, body: JsonNode)

  final case class Answer(status: Int, body: String = "")
}

/** Another Texera service, as a server on this machine that notes the requests it gets. */
class StubService(answer: Request => Answer) extends AutoCloseable {

  private val received = new ConcurrentLinkedQueue[Request]()
  private val threads: ExecutorService = Executors.newCachedThreadPool()
  private val server =
    HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress, 0), 0)
  server.setExecutor(threads)
  server.createContext("/", (exchange: HttpExchange) => serve(exchange))
  server.start()

  val endpoint: URI = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")

  def requests: List[Request] = received.asScala.toList

  override def close(): Unit = {
    server.stop(0)
    threads.shutdownNow()
  }

  private def serve(exchange: HttpExchange): Unit =
    try {
      val request = Request(
        exchange.getRequestMethod,
        exchange.getRequestURI.getPath,
        exchange.getRequestHeaders.getFirst("Authorization"),
        objectMapper.readTree(exchange.getRequestBody.readAllBytes())
      )
      received.add(request)
      val Answer(status, body) = answer(request)
      exchange.getResponseHeaders.set("Content-Type", "application/json")
      // -1 is "no body"; 0 would be one of unknown length.
      exchange.sendResponseHeaders(status, if (body.isEmpty) -1 else body.getBytes(UTF_8).length)
      exchange.getResponseBody.write(body.getBytes(UTF_8))
    } finally exchange.close()
}
