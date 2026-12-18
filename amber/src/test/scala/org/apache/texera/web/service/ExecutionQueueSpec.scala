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
  CancellationException,
  CompletableFuture,
  CompletionException,
  ConcurrentLinkedQueue,
  ExecutionException,
  Executors,
  RejectedExecutionException,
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

  /**
    * Starts a run of "w" on a thread of its own, and returns once the run is inside its start, which
    * goes on until the returned hold is released.
    */
  private def blockFirstStart(q: ExecutionQueue[String]): (Thread, Hold) = {
    val finish = new Hold
    val thread = new Thread(() => q.submit("w")(_ => finish.here()))
    thread.start()
    finish.awaitHeld()
    (thread, finish)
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

    runs.finish("a")
    // Not on the thread of the run that finished: that thread may be holding its own state store.
    runs.started shouldBe Seq("a")
    executor.pending shouldBe 1

    executor.runAll()
    runs.started shouldBe Seq("a", "b")
    b.isDone shouldBe true
    b.isCompletedExceptionally shouldBe false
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
    c.isDone shouldBe false
  }

  it should "keep a run in line until it starts, so that a cancel still takes it out" in {
    // Its slot has freed, but the executor has not started it yet.
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b = q.submit("b")(runs.start("b"))
    runs.finish("a")

    q.isInLine("b") shouldBe true
    q.cancel("b") shouldBe true

    executor.runAll()
    runs.started shouldBe Seq("a")
    b.isCancelled shouldBe true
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
    // With no limit every run is admitted at once, each on its own thread, as a re-run is while a
    // run that waited still starts on the pool. Overlapping, the older run could publish its
    // execution after the newer one, or replace it.
    val (q, _, _) = queue(limit = 0)
    val (first, finishFirst) = blockFirstStart(q)
    val started = new ConcurrentLinkedQueue[String]()
    def submitOnNewThread(name: String): (Thread, AtomicReference[CompletableFuture[Unit]]) = {
      val future = new AtomicReference[CompletableFuture[Unit]]()
      val thread = new Thread(() => future.set(q.submit("w") { _ => started.add(name) }))
      thread.start()
      (thread, future)
    }

    val (second, secondFuture) = submitOnNewThread("second")
    TestQueues.awaitWaiting(second)
    val (third, thirdFuture) = submitOnNewThread("third")
    TestQueues.awaitWaiting(third)
    started shouldBe empty

    finishFirst.release()
    Seq(first, second, third).foreach(_.join(10000))
    started.asScala.toSeq shouldBe Seq("third")
    an[ExecutionQueue.Replaced] should be thrownBy secondFuture.get.get(10, TimeUnit.SECONDS)
    thirdFuture.get.isCancelled shouldBe false
    thirdFuture.get.isDone shouldBe true
  }

  it should "start a run interrupted while it waits for its workflow's other start, keeping the interrupt" in {
    // The run took over the slot of the run whose start it waits for. Giving up on the interrupt
    // would free that slot while the replaced run goes on, one over the limit.
    val (q, _, _) = queue(limit = 1)
    val (first, finishFirst) = blockFirstStart(q)
    val secondStarted = new AtomicBoolean
    val stillInterrupted = new AtomicBoolean
    val second = new Thread(() => {
      q.submit("w")(_ => secondStarted.set(true))
      stillInterrupted.set(Thread.currentThread().isInterrupted)
    })
    second.start()
    TestQueues.awaitWaiting(second)

    second.interrupt()
    finishFirst.release()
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
    val b = q.submit("b")(runs.start("b"))

    val a2 = q.submit("a")(runs.start("a2"))
    runs.started shouldBe Seq("a1", "a2")
    a2.isDone shouldBe true
    b.isDone shouldBe false

    // The replaced run finishing late must not free the slot its successor now holds.
    runs.finish("a1")
    executor.pending shouldBe 0
    b.isDone shouldBe false

    runs.finish("a2")
    executor.runAll()
    runs.started shouldBe Seq("a1", "a2", "b")
  }

  it should "let a new run of a waiting workflow take its place in line" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b1 = q.submit("b")(runs.start("b1"))
    val c = q.submit("c")(runs.start("c"))

    val b2 = q.submit("b")(runs.start("b2"))
    // Replaced, not a plain cancel.
    an[ExecutionQueue.Replaced] should be thrownBy b1.get()
    b2.isDone shouldBe false

    runs.finish("a")
    executor.runAll()
    runs.started shouldBe Seq("a", "b2")
    b2.isDone shouldBe true
    c.isDone shouldBe false
  }

  it should "take a waiting run out of line when it is cancelled" in {
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b = q.submit("b")(runs.start("b"))

    q.cancel("b") shouldBe true
    intercept[CancellationException](b.get()) should not be an[ExecutionQueue.Replaced]
    q.isInLine("b") shouldBe false

    runs.finish("a")
    executor.runAll()
    runs.started shouldBe Seq("a")

    // The slot the cancelled run would have taken is free.
    q.submit("c")(runs.start("c")).isDone shouldBe true
  }

  it should "cancel only the run it is given, not a newer run that took its place in line" in {
    // The caller giving up on its run must not drop someone else's run of the same workflow.
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b1 = q.submit("b")(runs.start("b1"))
    val b2 = q.submit("b")(runs.start("b2"))

    q.cancel("b", Some(b1)) shouldBe false
    q.isInLine("b") shouldBe true
    q.cancel("b", Some(b2)) shouldBe true
    b2.isCancelled shouldBe true

    runs.finish("a")
    executor.runAll()
    runs.started shouldBe Seq("a")
  }

  it should "hand out the start of a run that left the line until it has finished starting" in {
    // A command meant for the run waits on it, or it would reach the run before; and its
    // workflow's clean-up must not remove the state the run is being started in.
    val (q, executor, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    var underWayDuringStart: Option[CompletableFuture[Unit]] = None
    var inLineDuringStart = true
    val b = q.submit("b") { _ =>
      underWayDuringStart = q.startUnderWay("b")
      inLineDuringStart = q.isInLine("b")
    }
    q.isInLine("b") shouldBe true
    q.startUnderWay("b") shouldBe None
    runs.finish("a")

    executor.runAll()
    underWayDuringStart.exists(_ eq b) shouldBe true
    inLineDuringStart shouldBe false
    q.startUnderWay("b") shouldBe None
  }

  it should "give each waiting run its place in line, and move those behind up as one leaves" in {
    val (q, executor, runs) = queue(limit = 1)
    Seq("a", "b", "c", "d").foreach(name => q.submit(name)(runs.start(name)))
    var moves = 0
    q.placesMoved.subscribe { _: Unit => moves += 1 }
    Seq("a", "b", "c", "d", "unknown").map(q.placeInLine) shouldBe
      Seq(None, Some(1), Some(2), Some(3), None)

    q.cancel("c") shouldBe true
    Seq("b", "d").map(q.placeInLine) shouldBe Seq(Some(1), Some(2))
    moves shouldBe 1

    runs.finish("a")
    executor.runAll()
    Seq("b", "d").map(q.placeInLine) shouldBe Seq(None, Some(1))
    moves shouldBe 2
  }

  it should "start the run that leaves the line even if telling the line of it fails fatally" in {
    // The run holds its slot by then, and would hold it for good.
    val (q, executor, runs) = queue(limit = 1)
    Seq("a", "b").foreach(name => q.submit(name)(runs.start(name)))
    q.placesMoved.subscribe { _: Unit => throw new LinkageError("telling the line failed") }

    runs.finish("a")
    a[LinkageError] should be thrownBy executor.runAll()
    runs.started shouldBe Seq("a", "b")
  }

  it should "call back on a run it takes out of line, before the line hears of it" in {
    val (q, _, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))
    val b = q.submit("b")(runs.start("b"))
    val heard = mutable.ArrayBuffer.empty[String]
    q.placesMoved.subscribe { _: Unit => heard += "moved" }

    q.cancel("b", onRemoved = () => heard += s"removed, cancelled: ${b.isCancelled}") shouldBe true
    q.cancel("b", onRemoved = () => heard += "removed again") shouldBe false
    heard shouldBe Seq("removed, cancelled: true", "moved")
  }

  it should "move no place when a run joins the line or a newer run takes its place" in {
    // Neither moves a run already in line, so those runs need not hear about it.
    val (q, _, runs) = queue(limit = 1)
    var moves = 0
    q.placesMoved.subscribe { _: Unit => moves += 1 }
    Seq("a", "b", "c", "b").foreach(name => q.submit(name)(runs.start(name)))

    Seq("b", "c").map(q.placeInLine) shouldBe Seq(Some(1), Some(2))
    q.cancel("unknown") shouldBe false
    moves shouldBe 0
  }

  it should "cancel nothing for a workflow that is running or unknown" in {
    val (q, _, runs) = queue(limit = 1)
    q.submit("a")(runs.start("a"))

    q.cancel("a") shouldBe false
    q.cancel("unknown") shouldBe false
  }

  it should "free a slot once, however often its run reports that it finished" in {
    val (q, executor, runs) = queue(limit = 1)
    val c = Seq("a", "b", "c").map(name => q.submit(name)(runs.start(name))).last

    runs.finish("a")
    runs.finish("a")
    executor.runAll()

    runs.started shouldBe Seq("a", "b")
    c.isDone shouldBe false
  }

  it should "free the slot of a run that fails to start at once, and fail its future" in {
    val (q, _, runs) = queue(limit = 1)

    val a = q.submit("a")(_ => throw new IllegalStateException("no database"))
    val error = intercept[ExecutionException](a.get())
    error.getCause.getMessage shouldBe "no database"

    q.submit("b")(runs.start("b")).isDone shouldBe true
    runs.started shouldBe Seq("b")
  }

  it should "fail, not cancel, the future of a run whose start throws a CancellationException" in {
    val (q, _, _) = queue(limit = 1)

    val a = q.submit("a")(_ => throw new CancellationException("a lookup was cancelled"))
    a.isCancelled shouldBe false
    intercept[ExecutionException](a.get()).getCause.getMessage shouldBe "a lookup was cancelled"
  }

  it should "give the cause of a start that throws a CompletionException, not the wrapper" in {
    val (q, _, _) = queue(limit = 1)

    val a = q.submit("a")(_ =>
      throw new CompletionException(new IllegalStateException("the warehouse is gone"))
    )
    intercept[ExecutionException](a.get()).getCause.getMessage shouldBe "the warehouse is gone"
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

  it should "fail the future of a run that fails to start even when freeing its slot fails" in {
    // Freeing the slot hands the next start to the executor, which can refuse it. The run's future
    // must still complete, or whoever waits on it waits forever.
    val executor = new ManualExecutor
    var full = false
    val q = new ExecutionQueue[String](
      1,
      (task: Runnable) =>
        if (full) throw new RejectedExecutionException("full") else executor.execute(task)
    )
    val runs = new Runs
    q.submit("a")(runs.start("a"))
    val b = q.submit("b")(_ => throw new IllegalStateException("no database"))
    q.submit("c")(runs.start("c"))
    runs.finish("a")
    full = true

    a[RejectedExecutionException] should be thrownBy executor.runAll()
    intercept[ExecutionException](b.get(10, TimeUnit.SECONDS)).getCause.getMessage shouldBe
      "no database"
  }
}
