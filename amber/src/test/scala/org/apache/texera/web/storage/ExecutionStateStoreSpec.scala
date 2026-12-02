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

package org.apache.texera.web.storage

import com.google.protobuf.timestamp.Timestamp
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.EXECUTION_FAILURE
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.common.ExecutionRecorder
import org.apache.texera.amber.engine.common.executionruntimestate.{
  ExecutionBreakpointStore,
  ExecutionConsoleStore,
  ExecutionMetadataStore,
  ExecutionStatsStore
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch}
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._

class ExecutionStateStoreSpec extends AnyFlatSpec with Matchers {

  "ExecutionStateStore" should "initialise each child store with the empty proto default" in {
    val s = new ExecutionStateStore
    s.statsStore.getState shouldBe ExecutionStatsStore()
    s.metadataStore.getState shouldBe ExecutionMetadataStore()
    s.consoleStore.getState shouldBe ExecutionConsoleStore()
    s.breakpointStore.getState shouldBe ExecutionBreakpointStore()
    s.reconfigurationStore.getState shouldBe ExecutionReconfigurationStore()
  }

  // Order is part of the contract: WorkflowLifecycleManager subscribes
  // to metadataStore by position-independent name, but ExecutionResultService
  // iterates getAllStores when wiring diff handlers in bulk, so a re-order
  // would shuffle which handler runs against which state.
  "getAllStores" should "return all five stores in stats/console/breakpoint/metadata/reconfiguration order" in {
    val s = new ExecutionStateStore
    val stores = s.getAllStores.toList
    stores should have size 5
    stores(0) should be theSameInstanceAs s.statsStore
    stores(1) should be theSameInstanceAs s.consoleStore
    stores(2) should be theSameInstanceAs s.breakpointStore
    stores(3) should be theSameInstanceAs s.metadataStore
    stores(4) should be theSameInstanceAs s.reconfigurationStore
  }

  /** Remembers what it is asked to record. */
  private class RecordingRecorder extends ExecutionRecorder {
    val statuses = new CopyOnWriteArrayList[WorkflowAggregatedState]()
    override def recordStatus(status: WorkflowAggregatedState): Unit = statuses.add(status)
    override def beforeEnd(commit: () => Unit): Unit = ()
    override def awaitEnd(timeout: FiniteDuration): Boolean = true
  }

  private def error(message: String): WorkflowFatalError =
    WorkflowFatalError(EXECUTION_FAILURE, Timestamp(Instant.now), message, "", "", "")

  "A change of the status" should "be recorded, and told to those who watch the execution" in {
    val recorder = new RecordingRecorder
    val store = new ExecutionStateStore(recorder)
    val seen = mutable.ArrayBuffer.empty[WorkflowAggregatedState]
    store.metadataStore.getStateObservable.subscribe { metadata: ExecutionMetadataStore =>
      seen += metadata.state
    }

    Seq(READY, RUNNING, PAUSING, PAUSED).foreach { status =>
      store.transitionTo(status) shouldBe true
    }

    recorder.statuses.asScala shouldBe Seq(READY, RUNNING, PAUSING, PAUSED)
    seen shouldBe Seq(UNINITIALIZED, READY, RUNNING, PAUSING, PAUSED)
    store.statsStore.getState.endTimeStamp shouldBe 0
  }

  it should "come with the errors that caused it" in {
    val store = new ExecutionStateStore
    store.metadataStore.updateState(_.addFatalErrors(error("an earlier one")))

    store.transitionTo(FAILED, List(error("boom")))

    store.metadataStore.getState.state shouldBe FAILED
    store.metadataStore.getState.fatalErrors.map(_.message) shouldBe Seq("an earlier one", "boom")
  }

  "An execution" should "end once" in {
    Seq(COMPLETED, FAILED, KILLED, TERMINATED).foreach { end =>
      withClue(s"$end: ") {
        val recorder = new RecordingRecorder
        val store = new ExecutionStateStore(recorder)
        store.transitionTo(end) shouldBe true
        val ended = (store.metadataStore.getState, store.statsStore.getState)
        ended._2.endTimeStamp should be > 0L

        Seq(RUNNING, COMPLETED, FAILED, KILLED).foreach { status =>
          store.transitionTo(status, List(error("too late"))) shouldBe false
        }

        (store.metadataStore.getState, store.statsStore.getState) shouldBe ended
        recorder.statuses.asScala shouldBe Seq(end)
      }
    }
  }

  it should "end in the first of several ways that race" in {
    val recorder = new RecordingRecorder
    val store = new ExecutionStateStore(recorder)
    val start = new CountDownLatch(1)
    val threads = Seq(COMPLETED, FAILED, KILLED).map { end =>
      val thread = new Thread(() => {
        start.await()
        store.transitionTo(end)
      })
      thread.start()
      thread
    }

    start.countDown()
    threads.foreach(_.join())

    recorder.statuses.asScala shouldBe Seq(store.metadataStore.getState.state)
  }
}
