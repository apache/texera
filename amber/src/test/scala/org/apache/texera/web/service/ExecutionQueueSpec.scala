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

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{
  CompletableFuture,
  ConcurrentLinkedQueue,
  CountDownLatch,
  ExecutionException,
  Executors,
  TimeUnit
}
import scala.jdk.CollectionConverters._
import scala.collection.mutable

/**
  * Unit tests for the queue that admits a computing unit's executions (#10065).
  *
  * Starts that happen after a wait go through a [[ManualExecutor]], so every case is
  * single-threaded and decides exactly when a waiting run starts. That also makes "a finishing run
  * does not start its successor on its own thread" observable: the successor has not started until
  * the executor is run.
  */
class ExecutionQueueSpec extends AnyFlatSpec with Matchers {

  /** Records which runs started, in order, and the callback each one was handed. */
  private final class Runs {
    val started: mutable.ArrayBuffer[String] = mutable.ArrayBuffer.empty
    private val releases = mutable.Map.empty[String, () => Unit]

    def start(name: String): (() => Unit) => Unit = { release =>
      started += name
      releases(name) = release
    }

    def finish(name: String): Unit = releases(name)()
  }

  private def queue(limit: Int): (ExecutionQueue[String], ManualExecutor, Runs) = {
    val executor = new ManualExecutor
    (new ExecutionQueue[String](limit, executor), executor, new Runs)
  }

  /** Waits until `thread` is parked, as a start that waits for its workflow's other start is. */
  private def awaitWaiting(thread: Thread): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
    while (thread.getState != Thread.State.WAITING && System.nanoTime() < deadline) {
      Thread.sleep(5)
    }
    thread.getState shouldBe Thread.State.WAITING
  }

  "ExecutionQueue" should "start runs at once, on the calling thread, while under its limit" in {
    val (q, executor, runs) = queue(limit = 2)

    val a = q.submit("a")(runs.start("a"))
    val b = q.submit("b")(runs.start("b"))

    runs.started shouldBe Seq("a", "b")
    a.isDone shouldBe true
    b.isDone shouldBe true
    executor.pending shouldBe 0
  }

  it should "make a run wait at its limit, and start it on the executor when a slot frees" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))

    val b = q.submit("b")(runs.start("b"))
    runs.started shouldBe Seq("a")
    b.isDone shouldBe false
    q.isWaiting("b") shouldBe true

    runs.finish("a")
    // Not on the thread of the run that finished: that thread may be holding its own state store.
    runs.started shouldBe Seq("a")
    executor.pending shouldBe 1

    executor.runAll()
    runs.started shouldBe Seq("a", "b")
    b.isDone shouldBe true
    b.isCompletedExceptionally shouldBe false
    q.isWaiting("b") shouldBe false
  }

  it should "start waiting runs in the order they were submitted" in {
    val (q, executor, runs) = queue(limit = 1)
    Seq("a", "b", "c", "d").foreach(name => q.submit(name)(runs.start(name)))

    Seq("a", "b", "c").foreach { name =>
      runs.finish(name)
      executor.runAll()
    }

    runs.started shouldBe Seq("a", "b", "c", "d")
  }

  it should "never make a run wait when it has no limit, set as 0 or less" in {
    for (limit <- Seq(0, -1)) {
      val (q, executor, runs) = queue(limit)

      val futures = (1 to 50).map(i => q.submit(s"w$i")(runs.start(s"w$i")))

      runs.started should have size 50
      futures.forall(_.isDone) shouldBe true
      executor.pending shouldBe 0
    }
  }

  it should "give a freed slot to the head of the line, not to a run submitted after it freed" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    q.submit("b")(runs.start("b"))

    runs.finish("a")
    val c = q.submit("c")(runs.start("c"))
    c.isDone shouldBe false

    executor.runAll()
    runs.started shouldBe Seq("a", "b")
    q.isWaiting("c") shouldBe true
  }

  it should "keep a run in line until it starts, so that a cancel still takes it out" in {
    // Its slot has freed, but the executor has not started it yet.
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b = q.submit("b")(runs.start("b"))
    runs.finish("a")

    q.isWaiting("b") shouldBe true
    q.cancel("b") shouldBe true

    executor.runAll()
    runs.started shouldBe Seq("a")
    b.isCancelled shouldBe true
  }

  it should "count a run that left the line as waiting until it has started" in {
    // Its workflow's clean-up must not remove the state the run is being started in.
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    var waitingDuringStart = false
    q.submit("b")(_ => waitingDuringStart = q.isWaiting("b"))
    runs.finish("a")

    executor.runAll()
    waitingDuringStart shouldBe true
    q.isWaiting("b") shouldBe false
  }

  it should "start only the newest run of a workflow resubmitted while its start is pending" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b1 = q.submit("b")(runs.start("b1"))
    runs.finish("a")

    val b2 = q.submit("b")(runs.start("b2"))
    executor.runAll()

    runs.started shouldBe Seq("a", "b2")
    b1.isCancelled shouldBe true
    b2.isDone shouldBe true
  }

  it should "start one run of a workflow at a time, skipping one that a newer run replaced" in {
    // A run that waited starts on the pool while a newer run of its workflow, handed its slot,
    // starts on the caller's thread. Overlapping, the older one could publish its execution after
    // the newer one, or replace it.
    val q = new ExecutionQueue[String](limit = 0, new ManualExecutor)
    val firstEntered = new CountDownLatch(1)
    val finishFirst = new CountDownLatch(1)
    val started = new ConcurrentLinkedQueue[String]()

    def submitOnNewThread(name: String): (Thread, AtomicReference[CompletableFuture[Unit]]) = {
      val future = new AtomicReference[CompletableFuture[Unit]]()
      val thread = new Thread(() =>
        future.set(q.submit("w") { _ =>
          started.add(name)
          if (name == "first") {
            firstEntered.countDown()
            finishFirst.await(10, TimeUnit.SECONDS)
          }
        })
      )
      thread.start()
      (thread, future)
    }

    val (first, _) = submitOnNewThread("first")
    firstEntered.await(10, TimeUnit.SECONDS) shouldBe true
    val (second, secondFuture) = submitOnNewThread("second")
    awaitWaiting(second)
    val (third, thirdFuture) = submitOnNewThread("third")
    awaitWaiting(third)
    started.asScala.toSeq shouldBe Seq("first")

    finishFirst.countDown()
    Seq(first, second, third).foreach(_.join(10000))
    started.asScala.toSeq shouldBe Seq("first", "third")
    secondFuture.get.isCancelled shouldBe true
    thirdFuture.get.isCancelled shouldBe false
    thirdFuture.get.isDone shouldBe true
  }

  it should "start a run interrupted while it waits for its workflow's other start, keeping the interrupt" in {
    // The run took over the slot of the run whose start it waits for. Giving up on the interrupt
    // would free that slot while the replaced run goes on, one over the limit.
    val q = new ExecutionQueue[String](limit = 1, new ManualExecutor)
    val firstEntered = new CountDownLatch(1)
    val finishFirst = new CountDownLatch(1)
    val first = new Thread(() =>
      q.submit("w") { _ =>
        firstEntered.countDown()
        finishFirst.await(10, TimeUnit.SECONDS)
      }
    )
    first.start()
    firstEntered.await(10, TimeUnit.SECONDS) shouldBe true
    val secondStarted = new AtomicBoolean
    val stillInterrupted = new AtomicBoolean
    val second = new Thread(() => {
      q.submit("w")(_ => secondStarted.set(true))
      stillInterrupted.set(Thread.currentThread().isInterrupted)
    })
    second.start()
    awaitWaiting(second)

    second.interrupt()
    finishFirst.countDown()
    Seq(first, second).foreach(_.join(10000))

    secondStarted.get shouldBe true
    stillInterrupted.get shouldBe true
    // The started run holds the only slot.
    q.submit("other")(_ => ()).isDone shouldBe false
  }

  it should "never run more than its limit at once while many threads submit and finish runs" in {
    val limit = 3
    val deferredStarts = Executors.newSingleThreadExecutor()
    val threads = Executors.newFixedThreadPool(8)
    val q = new ExecutionQueue[Int](limit, deferredStarts)
    val runningNow = new AtomicInteger
    val mostAtOnce = new AtomicInteger
    try {
      val submitted = (0 until 200).map { key =>
        CompletableFuture.supplyAsync(
          () =>
            q.submit(key) { release =>
              mostAtOnce.accumulateAndGet(runningNow.incrementAndGet(), (a, b) => math.max(a, b))
              // Each run finishes on another thread, as an engine reports a final state.
              threads.execute { () =>
                runningNow.decrementAndGet()
                release()
              }
            },
          threads
        )
      }
      val started = submitted.map(_.get(10, TimeUnit.SECONDS))
      CompletableFuture.allOf(started: _*).get(30, TimeUnit.SECONDS)

      mostAtOnce.get should (be >= 1 and be <= limit)
    } finally {
      threads.shutdownNow()
      deferredStarts.shutdownNow()
    }
  }

  it should "let a new run of a running workflow take over its slot at once" in {
    // The new run replaces the old one, so the number of running executions does not grow, and
    // it does not queue behind runs that are waiting for a slot of their own.
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a1"))
    q.submit("b")(runs.start("b"))

    val a2 = q.submit("a")(runs.start("a2"))
    runs.started shouldBe Seq("a1", "a2")
    a2.isDone shouldBe true
    q.isWaiting("b") shouldBe true

    // The replaced run finishing late must not free the slot its successor now holds.
    runs.finish("a1")
    executor.pending shouldBe 0
    q.isWaiting("b") shouldBe true

    runs.finish("a2")
    executor.runAll()
    runs.started shouldBe Seq("a1", "a2", "b")
  }

  it should "let a new run of a waiting workflow take its place in line" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b1 = q.submit("b")(runs.start("b1"))
    q.submit("c")(runs.start("c"))

    val b2 = q.submit("b")(runs.start("b2"))
    b1.isCancelled shouldBe true
    b2.isDone shouldBe false

    runs.finish("a")
    executor.runAll()
    runs.started shouldBe Seq("a", "b2")
    b2.isDone shouldBe true
    q.isWaiting("c") shouldBe true
  }

  it should "take a waiting run out of line when it is cancelled" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b = q.submit("b")(runs.start("b"))

    q.cancel("b") shouldBe true
    b.isCancelled shouldBe true
    q.isWaiting("b") shouldBe false

    runs.finish("a")
    executor.runAll()
    runs.started shouldBe Seq("a")

    // The slot the cancelled run would have taken is free.
    q.submit("c")(runs.start("c")).isDone shouldBe true
  }

  it should "cancel nothing for a workflow that is running or unknown" in {
    val (q, _, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))

    q.cancel("a") shouldBe false
    q.cancel("unknown") shouldBe false
  }

  it should "free a slot once, however often its run reports that it finished" in {
    val (q, executor, runs) = queue(limit = 1)
    Seq("a", "b", "c").foreach(name => q.submit(name)(runs.start(name)))

    runs.finish("a")
    runs.finish("a")
    executor.runAll()

    runs.started shouldBe Seq("a", "b")
    q.isWaiting("c") shouldBe true
  }

  it should "free the slot of a run that fails to start at once, and rethrow the failure" in {
    val (q, _, runs) = queue(limit = 1)

    val error = intercept[IllegalStateException] {
      q.submit("a")(_ => throw new IllegalStateException("no database"))
    }
    error.getMessage shouldBe "no database"

    q.submit("b")(runs.start("b")).isDone shouldBe true
    runs.started shouldBe Seq("b")
  }

  it should "free the slot of a run that fails to start after waiting, and fail its future" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b: CompletableFuture[Unit] =
      q.submit("b")(_ => throw new IllegalStateException("no database"))
    q.submit("c")(runs.start("c"))

    runs.finish("a")
    executor.runAll()

    val error = intercept[ExecutionException](b.get())
    error.getCause shouldBe an[IllegalStateException]
    error.getCause.getMessage shouldBe "no database"
    runs.started shouldBe Seq("a", "c")
  }
}
