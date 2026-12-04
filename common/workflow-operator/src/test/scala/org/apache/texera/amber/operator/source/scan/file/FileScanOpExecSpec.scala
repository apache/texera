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

package org.apache.texera.amber.operator.source.scan.file

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.executor.{
  ExecFactory,
  ExecutorInputs,
  LinksByName,
  OpExecWithClassName,
  OperatorInputs
}
import org.apache.texera.amber.core.storage.InputLink
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

/**
  * Where File Scan From Input gets the files from that its tuples name. A server of this JVM is
  * both the File Service, which knows one file, and the object store.
  */
class FileScanOpExecSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val named = "/dataset/ada@texera.io/letters/v1/a.txt"

  private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
  private lazy val endpoint = s"http://127.0.0.1:${server.getAddress.getPort}"

  override def beforeAll(): Unit = {
    super.beforeAll()
    def answer(exchange: HttpExchange, status: Int, body: String): Unit = {
      val bytes = body.getBytes(StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(status, if (bytes.isEmpty) -1 else bytes.length.toLong)
      exchange.getResponseBody.write(bytes)
      exchange.close()
    }
    server.createContext(
      "/api/input-link",
      exchange =>
        if (
          URLDecoder.decode(exchange.getRequestURI.getRawQuery, StandardCharsets.UTF_8) ==
            s"name=$named"
        ) {
          val link = InputLink(s"$endpoint/store/a", Long.MaxValue)
          answer(exchange, 200, objectMapper.writeValueAsString(link))
        } else answer(exchange, 404, "")
    )
    server.createContext("/store/a", answer(_, 200, "line 1\nline 2\n"))
    server.start()
  }

  override def afterAll(): Unit = {
    server.stop(0)
    super.afterAll()
  }

  /** The lines that the executor reads from the file called `name`. */
  private def scan(name: String): Seq[Any] = {
    val op = new FileScanOpDesc().getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1))
    // The plan lets the operator ask for links, and says where once it is linked.
    op.inputs shouldBe ExecutorInputs.filesByName
    val OpExecWithClassName(className, descString) = op.opExecInitInfo: @unchecked
    val inputs = new ExecutorInputs(
      OperatorInputs(linksByName = Some(LinksByName(s"$endpoint/api/input-link", "token"))),
      endpoint
    )
    val tuple =
      Tuple(Schema().add(new Attribute("filename", AttributeType.STRING)), Array[Any](name))
    ExecFactory
      .newExecFromJavaClassName(className, descString, inputs = inputs)
      .processTuple(tuple, 0)
      .map(_.getFields.head)
      .toList
  }

  "FileScanOpExec" should "read a file of a dataset through a link that it asks for by name" in {
    scan(named) shouldBe Seq("line 1", "line 2")
  }

  it should "not find a file that the File Service does not know, or does not show to the user" in {
    val missing = "/dataset/ada@texera.io/letters/v1/b.txt"
    intercept[FileNotFoundException](scan(missing)).getMessage should include(missing)
    // A resolved name does not get around the File Service.
    val resolved = "dataset:///dataset-12/97fd4c2a/a.txt"
    intercept[FileNotFoundException](scan(resolved)).getMessage should include(resolved)
  }

  it should "read a file that an earlier operator left on its machine" in {
    val path = Files.createTempFile("file-scan-op-exec-spec", ".txt")
    try {
      Files.writeString(path, "on disk")
      scan(path.toString) shouldBe Seq("on disk")
      scan(path.toUri.toString) shouldBe Seq("on disk")
    } finally Files.delete(path)
  }
}
