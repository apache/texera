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

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.engine.common.Utils
import org.apache.texera.common.config.{PythonUtils, UdfConfig}

import java.io.{BufferedReader, InputStream, InputStreamReader, OutputStream}
import java.net.UnixDomainSocketAddress
import java.nio.channels.{Channels, SocketChannel}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.util.Try

/**
  * Starts Python workers by forking a Python process that imported the worker code when the
  * computing unit started (texera_python_worker_fork_server.py), so a worker skips those imports.
  * A worker the server cannot start, because it is not listening yet, refuses, or runs another
  * Python, is started as its own process as before.
  */
object PythonForkServer extends LazyLogging {

  private case class Server(pythonBin: String, socketPath: Path, process: Process)

  @volatile private var server: Option[Server] = None

  def start(): Unit = {
    // Linux only: macOS does not support system frameworks in a forked child (a worker that reads
    // the proxy settings crashes), and Windows has no fork.
    if (!UdfConfig.pythonForkServerEnabled || System.getProperty("os.name") != "Linux") return
    val pythonBin = PythonUtils.getPythonExecutable
    val script = Utils.amberHomePath
      .resolve("src")
      .resolve("main")
      .resolve("python")
      .resolve("texera_python_worker_fork_server.py")
    Try {
      // A Unix socket path is limited to about 100 characters, so it lives directly under /tmp.
      val socketPath =
        Files.createTempDirectory(Paths.get("/tmp"), "texera-fork").resolve("fork.sock")
      // Its standard input stays open: the server exits when it closes, with this JVM.
      val process = new ProcessBuilder(pythonBin, "-u", script.toString, socketPath.toString)
        .redirectOutput(ProcessBuilder.Redirect.INHERIT)
        .redirectError(ProcessBuilder.Redirect.INHERIT)
        .start()
      sys.addShutdownHook(process.destroy())
      server = Some(Server(pythonBin, socketPath, process))
    }.failed.foreach(e => logger.warn("Python fork server did not start", e))
  }

  /** A forked worker for this Python and startup config, or None to start one directly. */
  def fork(pythonBin: String, encodedConfig: String): Option[Process] =
    server
      .filter(s => s.pythonBin == pythonBin && s.process.isAlive)
      .flatMap(s => requestFork(s.socketPath, encodedConfig))

  private[pythonworker] def requestFork(socketPath: Path, encodedConfig: String): Option[Process] =
    // No connection yet means the server is still importing; it listens once that is done.
    Try(SocketChannel.open(UnixDomainSocketAddress.of(socketPath))).toOption.flatMap { channel =>
      val forked = Try {
        Channels
          .newOutputStream(channel)
          .write(s"$encodedConfig\n".getBytes(StandardCharsets.UTF_8))
        val reader = new BufferedReader(
          new InputStreamReader(Channels.newInputStream(channel), StandardCharsets.UTF_8)
        )
        Option(reader.readLine())
          .filter(_.matches("\\d+"))
          .map(pid => new ForkedPythonProcess(pid.toLong, channel, reader))
      }
      forked.failed.foreach(e => logger.warn("Python fork server failed to fork a worker", e))
      if (forked.toOption.flatten.isEmpty) channel.close()
      forked.toOption.flatten
    }
}

/**
  * A worker forked by the server, seen as a Process. The server sends its exit code on the
  * connection, and terminates it when the connection closes.
  */
private[pythonworker] class ForkedPythonProcess(
    pid: Long,
    channel: SocketChannel,
    reader: BufferedReader
) extends Process {

  private val exit = new CompletableFuture[Integer]()

  locally {
    val watcher = new Thread(
      () => {
        val code = Try(reader.readLine().trim.toInt).getOrElse {
          // The connection ended without a code, so the server is gone: wait for the worker.
          ProcessHandle.of(pid).ifPresent { handle => handle.onExit().join(); () }
          -1
        }
        exit.complete(code)
      },
      s"python-fork-exit-$pid"
    )
    watcher.setDaemon(true)
    watcher.start()
  }

  override def waitFor(): Int = exit.get()

  override def waitFor(timeout: Long, unit: TimeUnit): Boolean =
    Try(exit.get(timeout, unit)).isSuccess

  override def exitValue(): Int =
    if (exit.isDone) exit.get() else throw new IllegalThreadStateException("process has not exited")

  override def isAlive: Boolean = !exit.isDone

  override def pid(): Long = pid

  override def destroy(): Unit = channel.close()

  override def getOutputStream: OutputStream = OutputStream.nullOutputStream()

  override def getInputStream: InputStream = InputStream.nullInputStream()

  override def getErrorStream: InputStream = InputStream.nullInputStream()
}
