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

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.texera.amber.core.storage.InputLink
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import java.io.{File, IOException}
import java.net.{InetSocketAddress, ServerSocket, URI}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

/**
  * Which links [[LinkDocument]] follows, how it reads a file, and what it says when it cannot. A
  * server of this JVM is the object store. Another one is any other address, and must get nothing.
  */
class LinkDocumentSpec
    extends AnyFlatSpec
    with Matchers
    with Eventually
    with BeforeAndAfterAll
    with BeforeAndAfterEach {

  private val content = "id,name\n1,Ada\n2,Grace\n" * 211
  private val query = "X-Amz-Expires=604800&X-Amz-Signature=5ecr3t"
  private val hourMs = 3600L * 1000

  /** What each server was asked for, as "GET /path?query". */
  private val storeRequests = new ConcurrentLinkedQueue[String]()
  private val elsewhereRequests = new ConcurrentLinkedQueue[String]()

  private val store = server(storeRequests, serveStore)
  private val elsewhere = server(elsewhereRequests, _.sendResponseHeaders(200, -1))

  private def server(requests: ConcurrentLinkedQueue[String], serve: HttpExchange => Unit) = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      exchange =>
        try {
          requests.add(s"${exchange.getRequestMethod} ${exchange.getRequestURI}")
          serve(exchange)
        } finally exchange.close()
    )
    server.start()
    server
  }

  private def serveStore(exchange: HttpExchange): Unit = {
    val bytes = content.getBytes(StandardCharsets.UTF_8)
    def send(length: Int): Unit = {
      exchange.sendResponseHeaders(200, bytes.length.toLong)
      exchange.getResponseBody.write(bytes, 0, length)
    }
    exchange.getRequestURI.getPath match {
      case "/bucket/people.csv"    => send(bytes.length)
      case "/bucket/cut-short.csv" => send(bytes.length / 2)
      case "/bucket/busy-once.csv" =>
        if (storeRequests.size == 1) exchange.sendResponseHeaders(503, -1) else send(bytes.length)
      case "/bucket/busy.csv" => exchange.sendResponseHeaders(503, -1)
      case "/bucket/moved.csv" =>
        exchange.getResponseHeaders.set("Location", s"${endpointOf(elsewhere)}/bucket/people.csv")
        exchange.sendResponseHeaders(302, -1)
      case "/bucket/refused.csv" => exchange.sendResponseHeaders(403, -1)
      case "/bucket/refused-late.csv" =>
        Thread.sleep(700)
        exchange.sendResponseHeaders(403, -1)
      case _ => exchange.sendResponseHeaders(404, -1)
    }
  }

  private def endpointOf(server: HttpServer) = s"http://127.0.0.1:${server.getAddress.getPort}"

  override def afterAll(): Unit = {
    store.stop(0)
    elsewhere.stop(0)
    super.afterAll()
  }

  override def beforeEach(): Unit = {
    storeRequests.clear()
    elsewhereRequests.clear()
    super.beforeEach()
  }

  private def document(
      url: String,
      lastsMs: Long = hourMs,
      endpoint: String = endpointOf(store)
  ): LinkDocument =
    new LinkDocument(InputLink(url, System.currentTimeMillis() + lastsMs), "people.csv", endpoint)

  private def inStore(file: String, lastsMs: Long = hourMs): LinkDocument =
    document(s"${endpointOf(store)}/bucket/$file?$query", lastsMs)

  private def read(document: LinkDocument): String = {
    val stream = document.asInputStream()
    try new String(stream.readAllBytes(), StandardCharsets.UTF_8)
    finally stream.close()
  }

  private def unusedPort(): Int = {
    val socket = new ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }

  // Other suites can have copies in the same folder for a moment, so the specs wait for them to go.
  private def copies: Set[String] =
    new File(System.getProperty("java.io.tmpdir")).list().filter(_.startsWith("inputFile")).toSet

  "LinkDocument" should "read the file with one GET of the link as it is" in {
    read(inStore("people.csv")) shouldBe content

    storeRequests.asScala.toList shouldBe List(s"GET /bucket/people.csv?$query")
  }

  it should "fail when the store sends less than the whole file" in {
    intercept[IOException](read(inStore("cut-short.csv"))).getMessage should startWith(
      s"Download of people.csv ended after ${content.length / 2} of ${content.length} bytes"
    )
  }

  it should "refuse a link to any other address, before it connects to it" in {
    val port = store.getAddress.getPort
    val others = Seq(
      s"${endpointOf(elsewhere)}/bucket/people.csv?$query",
      s"http://169.254.169.254:$port/latest/meta-data?$query",
      s"http://127.0.0.1:$port@localhost:${elsewhere.getAddress.getPort}/people.csv?$query",
      s"https://127.0.0.1:$port/bucket/people.csv?$query",
      s"file:///etc/hosts?$query",
      s"people.csv?$query",
      ""
    )
    others.foreach { url =>
      withClue(s"$url: ") {
        intercept[IllegalArgumentException](document(url)).getMessage shouldBe
          s"Cannot read people.csv: its link does not point to ${endpointOf(store)}, the only " +
            "address that this computing unit reads input files from."
      }
    }
    storeRequests shouldBe empty
    elsewhereRequests shouldBe empty
  }

  it should "read from its address however that is spelled" in {
    val port = store.getAddress.getPort
    read(
      document(s"http://localhost:$port/bucket/people.csv", endpoint = s"HTTP://LocalHost:$port/")
    ) shouldBe content
    noException should be thrownBy document(
      s"https://s3.example.org/bucket/people.csv?$query",
      endpoint = "https://s3.example.org:443"
    )
  }

  it should "not follow a redirect" in {
    intercept[IOException](read(inStore("moved.csv"))).getMessage shouldBe
      s"Cannot read people.csv: ${endpointOf(store)} answers HTTP 302."
    elsewhereRequests shouldBe empty
  }

  it should "say that an expired link has expired, without asking the store" in {
    val link =
      InputLink(
        s"${endpointOf(store)}/bucket/people.csv?$query",
        Instant.parse("2026-02-28T12:00:00Z").toEpochMilli
      )

    intercept[IOException] {
      new LinkDocument(link, "people.csv", endpointOf(store)).asInputStream()
    }.getMessage shouldBe "The link to people.csv expired at 2026-02-28T12:00:00Z. Execute the " +
      "workflow again to get a new one."
    storeRequests shouldBe empty
  }

  it should "say that a link has expired when that is why the store refuses it" in {
    intercept[IOException](read(inStore("refused-late.csv", lastsMs = 500))).getMessage should
      startWith("The link to people.csv expired at ")
    intercept[IOException](read(inStore("refused.csv"))).getMessage shouldBe
      s"Cannot read people.csv: ${endpointOf(store)} answers HTTP 403."
  }

  it should "say what the store answers instead of the file" in {
    intercept[IOException](read(inStore("gone.csv"))).getMessage shouldBe
      s"Cannot read people.csv: ${endpointOf(store)} answers HTTP 404."
    storeRequests should have size 1
  }

  it should "ask again when the store has a problem, but not forever" in {
    read(inStore("busy-once.csv")) shouldBe content
    storeRequests should have size 2

    storeRequests.clear()
    intercept[RuntimeException](read(inStore("busy.csv"))).getMessage shouldBe
      s"Failed to read people.csv after 3 attempts: ${endpointOf(store)} answers HTTP 503"
    storeRequests should have size 3
  }

  it should "keep the secret part of the link out of every message" in {
    val unreachable = s"http://127.0.0.1:${unusedPort()}"
    val failures = Seq[() => Any](
      () => read(inStore("gone.csv")),
      () => read(inStore("refused.csv")),
      () => read(inStore("moved.csv")),
      () => read(inStore("cut-short.csv")),
      () => read(inStore("busy.csv")),
      () => read(inStore("people.csv", lastsMs = -1)),
      () => document(s"${endpointOf(elsewhere)}/people.csv?$query"),
      () => read(document(s"$unreachable/people.csv?$query", endpoint = unreachable))
    ).map(failing => intercept[Exception](failing()))

    failures
      .flatMap(Iterator.iterate[Throwable](_)(_.getCause).takeWhile(_ != null))
      .foreach(_.toString should not include "5ecr3t")
    failures.last.getMessage shouldBe
      s"Failed to read people.csv after 3 attempts: $unreachable does not answer"
    inStore("people.csv").getURI shouldBe new URI(s"${endpointOf(store)}/bucket/people.csv")
    InputLink(s"${endpointOf(store)}/people.csv?$query", 0).toString should not include "5ecr3t"
  }

  "LinkDocument.asFile" should "copy the file once, and delete the copy when it is closed" in {
    val document = inStore("people.csv")
    val file = document.asFile()

    Files.readString(file.toPath) shouldBe content
    document.asFile() shouldBe file
    storeRequests should have size 1

    document.close()
    file.exists() shouldBe false
    noException should be thrownBy document.close()
  }

  it should "leave no copy behind when the download fails" in {
    val before = copies
    intercept[IOException](inStore("cut-short.csv").asFile())
    eventually(timeout(5.seconds))((copies -- before) shouldBe empty)
  }
}
