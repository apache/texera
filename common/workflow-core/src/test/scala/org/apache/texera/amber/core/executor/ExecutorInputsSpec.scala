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

package org.apache.texera.amber.core.executor

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.storage.InputLink
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.net.{InetSocketAddress, URI, URLDecoder}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

/**
  * Where an executor reads its files from. One server of this JVM is the object store, another one
  * the File Service, which knows one file and the token of one user.
  */
class ExecutorInputsSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val named = "/dataset/ada@texera.io/letters/v1/2024 q1/a+b%é.csv"
  private val token = "t0ken-of-ada"

  private val store = server { exchange =>
    val bytes = s"content of ${exchange.getRequestURI.getPath}".getBytes(StandardCharsets.UTF_8)
    exchange.sendResponseHeaders(200, bytes.length.toLong)
    exchange.getResponseBody.write(bytes)
  }
  private val fileService = server { exchange =>
    val name = URLDecoder.decode(
      exchange.getRequestURI.getRawQuery.stripPrefix("name="),
      StandardCharsets.UTF_8
    )
    val status =
      if (exchange.getRequestHeaders.getFirst("Authorization") != s"Bearer $token") 401
      else if (name != named) 404
      else 200
    val link = objectMapper.writeValueAsBytes(
      InputLink(s"${endpointOf(store)}/by-name?X-Amz-Signature=5ecr3t", Long.MaxValue)
    )
    exchange.sendResponseHeaders(status, if (status == 200) link.length.toLong else -1)
    if (status == 200) exchange.getResponseBody.write(link)
  }

  private val redirecting = server { exchange =>
    exchange.getResponseHeaders.set("Location", s"${endpointOf(fileService)}/api/input-link")
    exchange.sendResponseHeaders(302, -1)
  }

  private def server(serve: HttpExchange => Unit): HttpServer = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      exchange =>
        try serve(exchange)
        finally exchange.close()
    )
    server.start()
    server
  }

  private def endpointOf(server: HttpServer) = s"http://127.0.0.1:${server.getAddress.getPort}"

  override def afterAll(): Unit = {
    Seq(store, fileService, redirecting).foreach(_.stop(0))
    super.afterAll()
  }

  // As FileResolver makes it, which encodes each part of the path.
  private val fileName =
    new URI("dataset", "", "/dataset-12/97fd4c2a/2024+q1/people+%C3%A9.csv", null).toASCIIString
  private val shownName = "2024 q1/people é.csv"

  private def linked(name: String = fileName): InputFile =
    InputFile(
      name,
      address = "s3://texera-dataset/x",
      url = s"${endpointOf(store)}/in-plan?X-Amz-Signature=5ecr3t",
      expiresAtMs = Long.MaxValue
    )

  private def linksByName(token: String = token): LinksByName =
    LinksByName(s"${endpointOf(fileService)}/api/input-link", token)

  private def inputs(inputs: OperatorInputs): ExecutorInputs =
    new ExecutorInputs(inputs, endpointOf(store))

  private def read(inputs: ExecutorInputs, name: String): String = {
    val file = inputs.open(name)
    try new String(file.asInputStream().readAllBytes(), StandardCharsets.UTF_8)
    finally file.close()
  }

  "ExecutorInputs" should "open a file that the plan names through its link" in {
    read(inputs(OperatorInputs(files = Seq(linked("other"), linked()))), fileName) shouldBe
      "content of /in-plan"
  }

  it should "refuse a file that the plan has no link to" in {
    val unlinked = InputFile(fileName, address = "s3://texera-dataset/x")
    Seq(
      OperatorInputs(),
      OperatorInputs(files = Seq(unlinked)),
      OperatorInputs(files = Seq(linked("other")))
    )
      .foreach { plan =>
        intercept[IllegalStateException](inputs(plan).open(fileName)).getMessage shouldBe
          s"Cannot read $shownName: the plan has no link to it."
      }
  }

  it should "refuse a link that does not point to the object store of the computing unit" in {
    intercept[IllegalArgumentException] {
      new ExecutorInputs(OperatorInputs(files = Seq(linked())), "http://texera-rustfs:9000")
        .open(fileName)
    }.getMessage should include("its link does not point to http://texera-rustfs:9000")
  }

  it should "read a file of its own machine where it is" in {
    val path = Files.createTempFile("executor-inputs-spec", ".txt")
    try {
      Files.writeString(path, "on disk")
      read(ExecutorInputs.none, path.toUri.toString) shouldBe "on disk"
      Files.exists(path) shouldBe true
    } finally Files.deleteIfExists(path)
  }

  it should "ask for a link by name only if the plan lets it" in {
    read(inputs(OperatorInputs(linksByName = Some(linksByName()))), named) shouldBe
      "content of /by-name"
    intercept[IllegalStateException](inputs(OperatorInputs()).open(named))
  }

  it should "say what is wrong when it gets no link by name, without the token" in {
    val missing = "/dataset/ada@texera.io/letters/v1/b.csv"
    intercept[FileNotFoundException] {
      inputs(OperatorInputs(linksByName = Some(linksByName()))).open(missing)
    }.getMessage should include(missing)

    intercept[IOException] {
      inputs(OperatorInputs(linksByName = Some(linksByName("0ld-t0ken")))).open(named)
    }.getMessage shouldBe s"Cannot get a link to $named: the token of this execution has expired. " +
      "Execute the workflow again to get a new one."
    intercept[IOException] {
      inputs(OperatorInputs(linksByName = Some(LinksByName(endpointOf(redirecting), token))))
        .open(named)
    }.getMessage shouldBe s"Cannot get a link to $named: the File Service answers HTTP 302."
  }

  it should "give a File Lister its files, and a CSV scan its limit" in {
    val plan = OperatorInputs(
      listing =
        Some(FileListing("/dataset/ada@texera.io/letters/v1", Seq("a.txt", "2024/b c.txt"))),
      csvParserMaxColumns = Some(731)
    )

    inputs(plan).listing shouldBe
      Seq(
        "/dataset/ada@texera.io/letters/v1/a.txt",
        "/dataset/ada@texera.io/letters/v1/2024/b c.txt"
      )
    inputs(plan).csvParserMaxColumns shouldBe Some(731)
    ExecutorInputs.none.csvParserMaxColumns shouldBe None
    intercept[IllegalStateException](ExecutorInputs.none.listing)
  }

  "The text of a plan" should "contain neither its links nor a token" in {
    val plan = OperatorInputs(files = Seq(linked()), linksByName = Some(linksByName()))
    val operator = PhysicalOp(
      PhysicalOpIdentity(OperatorIdentity("scan"), "main"),
      WorkflowIdentity(1),
      ExecutionIdentity(1),
      OpExecWithClassName("org.example.ScanOpExec", "{}")
    ).withInputs(plan)

    Seq(plan.toString, operator.toString, objectMapper.writeValueAsString(operator)).foreach {
      text =>
        text should not include "5ecr3t"
        text should not include token
    }
    operator.toString should include(fileName)
  }
}
