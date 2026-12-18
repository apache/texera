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

package org.apache.texera.web.service

import org.apache.texera.amber.core.virtualidentity.WorkflowIdentity
import org.scalatest.Assertions.assert
import org.scalatest.concurrent.Eventually.eventually
import org.scalatest.concurrent.PatienceConfiguration.{Interval, Timeout}
import org.scalatest.time.{Millis, Seconds, Span}

object TestQueues {

  /** A queue of a test's own, with no limit, so runs a test never finishes hold no global slot. */
  def unlimited(): ExecutionQueue[WorkflowIdentity] = new ExecutionQueue(0, new ManualExecutor)

  /** A queue with a single slot, and the executor that starts a run once that slot frees. */
  def singleSlot(): (ExecutionQueue[WorkflowIdentity], ManualExecutor) = {
    val executor = new ManualExecutor
    (new ExecutionQueue(limit = 1, executor), executor)
  }

  /** Waits until `thread` is parked, as a thread that waits for a workflow's start is. */
  def awaitWaiting(thread: Thread): Unit =
    eventually(Timeout(Span(10, Seconds)), Interval(Span(5, Millis))) {
      assert(thread.getState == Thread.State.WAITING)
    }
}

/** An execution queue whose only slot another workflow's run holds, so the next run waits. */
final class FullQueue {
  private val executor = new ManualExecutor
  val queue = new ExecutionQueue[WorkflowIdentity](limit = 1, executor)
  private var holderRelease: () => Unit = () => ()
  queue.submit(WorkflowIdentity(-1L))(release => holderRelease = release)

  /** Finishes the run that holds the slot, and starts the run that waited for it. */
  def releaseHolder(): Unit = {
    holderRelease()
    runStarts()
  }

  /** Starts the runs that slots freed since for. */
  def runStarts(): Unit = executor.runAll()
}
