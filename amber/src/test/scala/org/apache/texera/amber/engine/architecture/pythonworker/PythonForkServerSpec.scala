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

package org.apache.texera.amber.engine.architecture.pythonworker

import org.scalatest.flatspec.AnyFlatSpec

import java.io.{BufferedReader, InputStreamReader}
import java.net.{StandardProtocolFamily, UnixDomainSocketAddress}
import java.nio.channels.{Channels, ServerSocketChannel, SocketChannel}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.{CompletableFuture, TimeUnit}

class PythonForkServerSpec extends AnyFlatSpec {

  // A Unix socket path is limited to about 100 characters, so it lives directly under /tmp.
  private def socketPath(): Path =
    Files.createTempDirectory(Paths.get("/tmp"), "fork-spec").resolve("fork.sock")

  /** A stand-in for the Python server: reads one request, then lets `reply` answer it. */
  private def fakeServer(
      path: Path
  )(reply: (String, SocketChannel) => Unit): CompletableFuture[String] = {
    val server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)
    server.bind(UnixDomainSocketAddress.of(path))
    val request = new CompletableFuture[String]()
    val thread = new Thread(() => {
      val conn = server.accept()
      val line = new BufferedReader(
        new InputStreamReader(Channels.newInputStream(conn), StandardCharsets.UTF_8)
      ).readLine()
      request.complete(line)
      reply(line, conn)
      server.close()
    })
    thread.setDaemon(true)
    thread.start()
    request
  }

  private def send(conn: SocketChannel, text: String): Unit =
    Channels.newOutputStream(conn).write(text.getBytes(StandardCharsets.UTF_8))

  "requestFork" should "start the worker directly when no server is listening" in {
    assert(PythonForkServer.requestFork(socketPath(), "config").isEmpty)
  }

  it should "start the worker directly when the server refuses to fork" in {
    val path = socketPath()
    fakeServer(path)((_, conn) => send(conn, "refused\n"))
    assert(PythonForkServer.requestFork(path, "config").isEmpty)
  }

  it should "send the config and report the forked worker's pid and exit code" in {
    val path = socketPath()
    val request = fakeServer(path)((_, conn) => send(conn, "4242\n3\n"))
    val process = PythonForkServer.requestFork(path, "config").get
    assert(request.get(5, TimeUnit.SECONDS) == "config")
    assert(process.pid() == 4242)
    assert(process.waitFor(5, TimeUnit.SECONDS))
    assert(!process.isAlive)
    assert(process.exitValue() == 3)
  }

  "destroy" should "close the connection, which tells the server to terminate the worker" in {
    val path = socketPath()
    val closed = new CompletableFuture[Integer]()
    fakeServer(path) { (_, conn) =>
      send(conn, "4242\n")
      closed.complete(Channels.newInputStream(conn).read())
    }
    val process = PythonForkServer.requestFork(path, "config").get
    assert(process.isAlive)
    process.destroy()
    assert(closed.get(5, TimeUnit.SECONDS) == -1)
  }
}
