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

  /** A queue of a test's own, with no limit, so runs a test never finishes hold no global slot. */
  def unlimited(): ExecutionQueue[WorkflowIdentity] = new ExecutionQueue(0, new ManualExecutor)

  /** A queue with a single slot, and the executor that starts a run once that slot frees. */
  def singleSlot(): (ExecutionQueue[WorkflowIdentity], ManualExecutor) = {
    val executor = new ManualExecutor
    (new ExecutionQueue(limit = 1, executor), executor)
  }

  /** Waits until `thread` is parked, as a thread that waits for a workflow's start is. */
  def awaitWaiting(thread: Thread): Unit = awaitThread(thread)(_.getState == Thread.State.WAITING)

  /** Runs `body` on a thread of its own, for [[joinAll]] to wait for. */
  def inThread(body: => Unit): TestThread = {
    val thread = new TestThread(body)
    thread.start()
    thread
  }

  /** Runs `body` on a thread of its own, until it waits for a lock another thread holds or ends. */
  def inThreadUntilBlocked(body: => Unit): TestThread = {
    val thread = inThread(body)
    awaitThread(thread)(t => t.getState == Thread.State.BLOCKED || !t.isAlive)
    thread
  }

  /**
    * Waits for `threads` to end, and fails with what one of them threw. Also fails, rather than
    * hanging the suite, if one is still going after 10 seconds, as threads that deadlock would be.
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

/** Holds a thread that calls [[here]] there, until the test calls [[release]]. */
final class Hold {
  private val reached = new CountDownLatch(1)
  private val released = new CountDownLatch(1)
  // Set by whichever comes first: the release, or the held thread giving up.
  private val settled = new AtomicBoolean

  /**
    * Waits here until released, and fails if that takes more than 10 seconds. The held thread may
    * not report its failure, so [[release]] fails then too.
    */
  def here(): Unit = {
    reached.countDown()
    if (!released.await(10, TimeUnit.SECONDS) && settled.compareAndSet(false, true))
      throw new AssertionError("held for more than 10 s")
  }

  /** Returns once a thread is held, and fails if none is within 10 seconds. */
  def awaitHeld(): Unit = assert(reached.await(10, TimeUnit.SECONDS), "nothing held within 10 s")

  def release(): Unit = {
    released.countDown()
    assert(settled.compareAndSet(false, true), "the held thread gave up before its release")
  }
}

/** A thread that keeps what its body throws, for [[TestQueues.joinAll]] to fail the test with. */
final class TestThread(body: => Unit) extends Thread {
  @volatile var failure: Throwable = _
  // Not to keep the JVM alive if a test fails while the thread is still going.
  setDaemon(true)

  override def run(): Unit =
    try body
    catch { case error: Throwable => failure = error }
}

/** An execution queue whose only slot another workflow's run holds, so the next run waits. */
final class FullQueue {
  private val executor = new ManualExecutor
  val queue = new ExecutionQueue[WorkflowIdentity](limit = 1, executor)
  private var holderRelease: () => Unit = () => ()
  queue.submit(WorkflowIdentity(-1L))(release => holderRelease = release)

  /** Finishes the run that holds the slot, and starts the run that waited for it. */
  def releaseHolder(): Unit = {
    freeSlot()
    runStarts()
  }

  /** Finishes the run that holds the slot, but leaves the run that waited for it to start later. */
  def freeSlot(): Unit = holderRelease()

  /** Starts the runs that slots freed since for. */
  def runStarts(): Unit = executor.runAll()
}
