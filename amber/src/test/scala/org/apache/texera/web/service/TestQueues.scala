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

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CountDownLatch, TimeUnit}

object TestQueues {

  /** A per-test queue with no limit, so runs a test never finishes hold no shared slot. */
  def unlimited(): ExecutionQueue[WorkflowIdentity] = new ExecutionQueue(0, new ManualExecutor)

  /** A queue with one slot, and the executor that starts the next run when the slot frees. */
  def singleSlot(): (ExecutionQueue[WorkflowIdentity], ManualExecutor) = {
    val executor = new ManualExecutor
    (new ExecutionQueue(limit = 1, executor), executor)
  }

  /** Waits until `thread` is blocked or waiting, e.g. on another start of the same workflow. */
  def awaitWaiting(thread: Thread): Unit = awaitThread(thread)(_.getState == Thread.State.WAITING)

  /** Runs `body` on a new thread; join it with [[joinAll]]. */
  def inThread(body: => Unit): TestThread = {
    val thread = new TestThread(body)
    thread.start()
    thread
  }

  /** Runs `body` on a new thread and returns once it blocks on a lock or ends. */
  def inThreadUntilBlocked(body: => Unit): TestThread = {
    val thread = inThread(body)
    awaitThread(thread)(t => t.getState == Thread.State.BLOCKED || !t.isAlive)
    thread
  }

  /**
    * Joins `threads` and rethrows the first error. Fails after 10 seconds instead of hanging, which
    * catches deadlocks.
    */
  def joinAll(threads: TestThread*): Unit =
    threads.foreach { thread =>
      thread.join(10000)
      assert(!thread.isAlive, s"still going after 10 s at ${thread.getStackTrace.mkString("\n  ")}")
      Option(thread.failure).foreach(failure => throw failure)
    }

  private def awaitThread(thread: Thread)(reached: Thread => Boolean): Unit =
    eventually(Timeout(Span(10, Seconds)), Interval(Span(5, Millis))) {
      assert(reached(thread))
    }
}

/** A latch: a thread that calls [[here]] blocks until the test calls [[release]]. */
final class Hold {
  private val reached = new CountDownLatch(1)
  private val released = new CountDownLatch(1)
  // Set by whichever comes first: the release or the blocked thread timing out.
  private val settled = new AtomicBoolean

  /**
    * Blocks until released; fails after 10 seconds. The blocked thread may not report that failure,
    * so [[release]] fails too in that case.
    */
  def here(): Unit = {
    reached.countDown()
    if (!released.await(10, TimeUnit.SECONDS) && settled.compareAndSet(false, true))
      throw new AssertionError("held for more than 10 s")
  }

  /** Returns once a thread is blocked in [[here]]; fails after 10 seconds. */
  def awaitHeld(): Unit = assert(reached.await(10, TimeUnit.SECONDS), "nothing held within 10 s")

  def release(): Unit = {
    released.countDown()
    assert(settled.compareAndSet(false, true), "the held thread gave up before its release")
  }
}

/** A thread that records what its body throws, so [[TestQueues.joinAll]] can rethrow it. */
final class TestThread(body: => Unit) extends Thread {
  @volatile var failure: Throwable = _
  // Daemon, so a thread left running by a failed test does not keep the JVM alive.
  setDaemon(true)

  override def run(): Unit =
    try body
    catch { case error: Throwable => failure = error }
}

/** A one-slot queue whose slot is taken by another workflow's run, so the next run is queued. */
final class FullQueue {
  private val executor = new ManualExecutor
  val queue = new ExecutionQueue[WorkflowIdentity](limit = 1, executor)
  private var holderRelease: () => Unit = () => ()
  queue.submit(WorkflowIdentity(-1L))(release => holderRelease = release)

  /** Frees the slot and starts the queued run. */
  def releaseHolder(): Unit = {
    freeSlot()
    runStarts()
  }

  /** Frees the slot but does not run the deferred start of the queued run yet. */
  def freeSlot(): Unit = holderRelease()

  /** Runs the deferred starts. */
  def runStarts(): Unit = executor.runAll()
}
