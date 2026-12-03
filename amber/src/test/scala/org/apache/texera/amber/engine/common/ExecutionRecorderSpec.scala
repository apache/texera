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

package org.apache.texera.amber.engine.common

import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  DocumentNotFoundException,
  ExecutionLogEntry,
  ExecutionLogStore,
  IcebergExecutionNamespaces,
  VFSURIFactory
}
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.net.URI
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, TimeUnit}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

class ExecutionRecorderSpec extends AnyFlatSpec with Matchers with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(10, Millis))

  private val uri = VFSURIFactory.createExecutionLogURI(WorkflowIdentity(1), ExecutionIdentity(1))

  /** Keeps a log in memory, and does what `before` says first, e.g. fail or wait. */
  private class LogInMemory(before: String => Unit = _ => ()) extends ExecutionLogStore {
    val writes = new CopyOnWriteArrayList[String]()

    private def write(what: String): Unit = {
      before(what)
      writes.add(what)
    }

    override def create(uri: URI): Unit = write("create")
    override def append(uri: URI, entries: Seq[ExecutionLogEntry], nowMs: Long): Unit =
      write(entries.map(_.status).mkString(" "))
    override def signOfLife(uri: URI, nowMs: Long): Unit = write("alive")

    /** What was written, without the signs of life. */
    def log: List[String] = writes.asScala.toList.filterNot(_ == "alive")
  }

  /** A recorder that writes as soon as it is told something, and else only once at the start. */
  private def recorderOf(store: ExecutionLogStore): ExecutionRecorder =
    new ExecutionLogRecorder(uri, store, signOfLifeInterval = 1.hour)

  "An execution recorder" should "write every change of the status to the log of its execution" in {
    val context = new WorkflowContext(WorkflowIdentity(9832), ExecutionIdentity(983201))
    val log = VFSURIFactory.createExecutionLogURI(context.workflowId, context.executionId)
    new IcebergExecutionNamespaces().create(context.executionId, None)
    val recorder = ExecutionRecorder.start(context)
    try {
      Seq(READY, RUNNING, PAUSED, RUNNING, COMPLETED).foreach(recorder.recordStatus)
      recorder.awaitEnd(30.seconds) shouldBe true

      ExecutionLogStore.head(log).flatMap(_.latest).map(_.status) shouldBe Some("COMPLETED")
      DocumentFactory
        .openDocument(log)
        ._1
        .asInstanceOf[VirtualDocument[Tuple]]
        .get()
        .map(_.getField[String]("status"))
        .toList shouldBe List("READY", "RUNNING", "PAUSED", "RUNNING", "COMPLETED")
    } finally DocumentFactory.openDocument(log)._1.clear()
  }

  it should "create the log before anything happens, and show then that the engine is alive" in {
    val store = new LogInMemory()
    recorderOf(store)
    eventually(store.writes.asScala shouldBe Seq("create", "alive"))
  }

  it should "show at fixed times that the engine is alive, until the execution has ended" in {
    val store = new LogInMemory()
    val recorder = new ExecutionLogRecorder(uri, store, signOfLifeInterval = 10.millis)
    recorder.recordStatus(RUNNING)
    eventually(store.writes.asScala.count(_ == "alive") should be > 3)

    recorder.recordStatus(COMPLETED)
    recorder.awaitEnd(10.seconds) shouldBe true
    store.writes.asScala.last shouldBe "COMPLETED"
    val written = store.writes.size
    Thread.sleep(50)
    store.writes should have size written
  }

  it should "leave out a status that is no change, and those between two statuses" in {
    val store = new LogInMemory()
    val recorder = recorderOf(store)
    Seq(
      UNINITIALIZED,
      READY,
      RUNNING,
      RUNNING,
      PAUSING,
      RUNNING,
      PAUSING,
      PAUSED,
      RESUMING,
      UNKNOWN
    )
      .foreach { status =>
        recorder.recordStatus(status)
        eventually(store.writes.size should be > 1)
      }
    recorder.recordStatus(KILLED)

    recorder.awaitEnd(10.seconds) shouldBe true
    store.log.mkString(" ") shouldBe "create READY RUNNING PAUSED KILLED"
  }

  it should "record only the first end" in {
    val store = new LogInMemory()
    val recorder = recorderOf(store)
    Seq(RUNNING, COMPLETED, FAILED, RUNNING).foreach(recorder.recordStatus)

    recorder.awaitEnd(10.seconds) shouldBe true
    recorder.recordStatus(KILLED)
    store.log.mkString(" ") shouldBe "create RUNNING COMPLETED"
  }

  it should "record TERMINATED as an end, too" in {
    val store = new LogInMemory()
    val recorder = recorderOf(store)
    recorder.recordStatus(TERMINATED)
    recorder.awaitEnd(10.seconds) shouldBe true
    store.log shouldBe List("create", "KILLED")
  }

  it should "not make its caller wait for the storage" in {
    val storageAnswers = new CountDownLatch(1)
    val store = new LogInMemory(_ => storageAnswers.await(30, TimeUnit.SECONDS))
    val recorder = recorderOf(store)

    Seq(READY, RUNNING, COMPLETED).foreach(recorder.recordStatus)
    recorder.awaitEnd(50.millis) shouldBe false
    store.writes shouldBe empty

    storageAnswers.countDown()
    recorder.awaitEnd(10.seconds) shouldBe true
    store.log.mkString(" ") shouldBe "create READY RUNNING COMPLETED"
  }

  it should "try again what it could not write, and keep the order" in {
    @volatile var storageIsAway = true
    val store = new LogInMemory(_ => if (storageIsAway) throw new RuntimeException("away"))
    val recorder = new ExecutionLogRecorder(uri, store, signOfLifeInterval = 10.millis)

    Seq(READY, RUNNING).foreach(recorder.recordStatus)
    Thread.sleep(50)
    store.writes shouldBe empty

    storageIsAway = false
    eventually(store.log.mkString(" ") shouldBe "create READY RUNNING")

    storageIsAway = true
    recorder.recordStatus(COMPLETED)
    recorder.awaitEnd(50.millis) shouldBe false
    storageIsAway = false
    recorder.awaitEnd(10.seconds) shouldBe true
    store.log.mkString(" ") shouldBe "create READY RUNNING COMPLETED"
  }

  it should "go on showing that the engine is alive whatever a write throws" in {
    @volatile var failure: Throwable = new StackOverflowError("a fatal one")
    val store = new LogInMemory(_ => if (failure != null) throw failure)
    new ExecutionLogRecorder(uri, store, signOfLifeInterval = 10.millis)
    Thread.sleep(50)

    failure = null
    eventually(store.writes should contain("alive"))
  }

  it should "stop, and not make the log again, when the execution was deleted" in {
    @volatile var deleted = false
    val store =
      new LogInMemory(_ => if (deleted) throw new DocumentNotFoundException("deleted"))
    val recorder = recorderOf(store)
    recorder.recordStatus(RUNNING)
    eventually(store.log shouldBe List("create", "RUNNING"))

    deleted = true
    recorder.recordStatus(PAUSED)
    recorder.awaitEnd(10.seconds) shouldBe true
    noException should be thrownBy recorder.recordStatus(KILLED)
    store.log shouldBe List("create", "RUNNING")
  }

  it should "stop, too, when the execution was deleted before there was a log" in {
    val recorder =
      ExecutionRecorder.start(
        new WorkflowContext(WorkflowIdentity(9832), ExecutionIdentity(983206))
      )
    recorder.recordStatus(RUNNING)
    recorder.awaitEnd(30.seconds) shouldBe true
  }

  "The end of an execution" should "be written after what has to be complete by then" in {
    val store = new LogInMemory()
    val recorder = recorderOf(store)
    recorder.beforeEnd(() => store.writes.add("statistics"))
    recorder.beforeEnd(() => throw new RuntimeException("a commit that fails"))
    recorder.beforeEnd(() => store.writes.add("console messages"))

    recorder.recordStatus(RUNNING)
    eventually(store.log shouldBe List("create", "RUNNING"))
    recorder.recordStatus(FAILED)

    recorder.awaitEnd(10.seconds) shouldBe true
    store.log shouldBe List("create", "RUNNING", "statistics", "console messages", "FAILED")
  }

  it should "not repeat that when the end is tried again" in {
    @volatile var storageIsAway = false
    val store = new LogInMemory(_ => if (storageIsAway) throw new RuntimeException("away"))
    val recorder = new ExecutionLogRecorder(uri, store, signOfLifeInterval = 10.millis)
    val commits = new CopyOnWriteArrayList[String]()
    eventually(store.writes should not be empty)
    recorder.beforeEnd { () =>
      commits.add("statistics")
      storageIsAway = true
    }

    recorder.recordStatus(COMPLETED)
    recorder.awaitEnd(50.millis) shouldBe false
    storageIsAway = false

    recorder.awaitEnd(10.seconds) shouldBe true
    commits should have size 1
    store.log shouldBe List("create", "COMPLETED")
  }

  "A recorder that records nothing" should "still do what has to be done before the end" in {
    val recorder = ExecutionRecorder.none
    var commits = 0
    recorder.beforeEnd(() => commits += 1)
    recorder.recordStatus(RUNNING)
    commits shouldBe 0
    recorder.recordStatus(COMPLETED)
    recorder.recordStatus(FAILED)
    commits shouldBe 1
    recorder.awaitEnd(1.second) shouldBe true
  }
}
