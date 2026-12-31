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

import io.reactivex.rxjava3.core.Observable
import io.reactivex.rxjava3.subjects.{PublishSubject, Subject}

import java.util.concurrent.{
  CancellationException,
  CompletableFuture,
  CompletionException,
  Executor
}
import scala.collection.mutable

object ExecutionQueue {

  /** Cancels a run that a newer run of the same key replaced before it started. */
  final class Replaced extends CancellationException("a newer run took this run's place")
}

/**
  * FIFO admission queue for a computing unit's executions: at most `limit` run concurrently, and
  * the rest wait in submission order (#10065).
  *
  * The key is a workflow, which has at most one execution per computing unit, so a key holds at
  * most one slot or one queue entry. A new run of a key replaces its previous run: it reuses the
  * running run's slot, or the waiting run's queue position, so the running count does not grow.
  * Starts of one key are serialized, and a run replaced before it starts is cancelled.
  *
  * @param limit          max concurrent executions; 0 or less means no limit.
  * @param deferredStarts runs the start of a dequeued run. A slot frees on the thread that reports
  *                       the finished run, which may hold that run's state store lock, so the next
  *                       start must run on another thread.
  */
class ExecutionQueue[K](limit: Int, deferredStarts: Executor) {

  private final case class Waiting(
      start: (() => Unit) => Unit,
      started: CompletableFuture[Unit]
  )

  // Admitted runs. The future identifies the admission, so a replaced run that finishes late
  // cannot free the slot of the run that replaced it.
  private val running = mutable.HashMap.empty[K, CompletableFuture[Unit]]
  // FIFO order; replacing an entry keeps its position.
  private val waiting = mutable.LinkedHashMap.empty[K, Waiting]
  // Keys whose start is in progress.
  private val starting = mutable.HashSet.empty[K]
  // Serialized, since runs leave the queue on several threads. A thread that emits while another
  // is emitting hands its emission over and returns, so emitting under a workflow's lock cannot
  // deadlock.
  private val placesMovedSubject: Subject[Unit] = PublishSubject.create[Unit]().toSerialized

  /**
    * Emits each time a run leaves the queue (started or cancelled), which moves every run behind it
    * up one position. Subscribers read the current positions with `placeInLine`; this emits
    * outside the queue's lock, so that is safe.
    */
  val placesMoved: Observable[Unit] = placesMovedSubject

  /**
    * Starts a run of `key` now if a slot is free, else queues it. `start` gets a callback that frees
    * the slot; it is idempotent, and a no-op for a replaced run.
    *
    * An admitted run starts on the calling thread, after any start of `key` in progress. The
    * returned future completes once the run has started, fails with the start error (a
    * CancellationException is wrapped in a CompletionException, which `get` unwraps), or is
    * cancelled, with [[ExecutionQueue.Replaced]] if a newer run of `key` replaced it.
    */
  def submit(key: K)(start: (() => Unit) => Unit): CompletableFuture[Unit] = {
    val started = new CompletableFuture[Unit]()
    val (admitted, replaced) = synchronized {
      // FIFO: a new run takes a free slot only if nothing is waiting.
      if (limit <= 0 || running.contains(key) || (running.size < limit && waiting.isEmpty)) {
        running(key) = started
        (true, None)
      } else {
        (false, waiting.put(key, Waiting(start, started)))
      }
    }
    replaced.foreach(_.started.completeExceptionally(new ExecutionQueue.Replaced))
    if (admitted) run(key, start, started)
    started
  }

  /**
    * Removes `key`'s waiting run from the queue and cancels it. With `run`, removes it only if it is
    * that run, not a newer one. Returns false if no such run is waiting. `onRemoved` runs after the
    * cancel and before `placesMoved` emits.
    */
  def cancel(
      key: K,
      run: Option[CompletableFuture[Unit]] = None,
      onRemoved: () => Unit = () => ()
  ): Boolean = {
    val removed = synchronized {
      val entry = waiting.get(key).filter(entry => run.forall(_ eq entry.started))
      entry.foreach(_ => waiting.remove(key))
      entry
    }
    removed.foreach { entry =>
      entry.started.cancel(false)
      onRemoved()
      placesMovedSubject.onNext(())
    }
    removed.isDefined
  }

  /** Whether `key` has a waiting run. */
  def isInLine(key: K): Boolean = synchronized(waiting.contains(key))

  /** The 1-based queue position of `key`'s waiting run, if any. */
  def placeInLine(key: K): Option[Int] =
    synchronized {
      val index = waiting.keysIterator.indexOf(key)
      if (index < 0) None else Some(index + 1)
    }

  /** The future of `key`'s admitted run whose start has not completed, if any. */
  def startUnderWay(key: K): Option[CompletableFuture[Unit]] =
    synchronized(running.get(key).filterNot(_.isDone))

  /**
    * Runs `start` once no other start of `key` is in progress. On failure, frees the slot and fails
    * `started`. A run replaced while waiting is cancelled instead.
    *
    * The wait ignores interrupts and restores the interrupt flag afterwards: the start is what tears
    * down the replaced run, so giving up would free the slot while that run keeps going.
    */
  private def run(
      key: K,
      start: (() => Unit) => Unit,
      started: CompletableFuture[Unit]
  ): Unit = {
    var interrupted = false
    val current = synchronized {
      while (starting.contains(key)) {
        try wait()
        catch { case _: InterruptedException => interrupted = true }
      }
      val current = isCurrent(key, started)
      if (current) starting += key
      current
    }
    try {
      if (current) {
        val failure =
          try {
            start(() => release(key, started))
            None
          } catch {
            case error: Throwable => Some(error)
          } finally synchronized {
            starting -= key
            notifyAll()
          }
        failure match {
          case None        => started.complete(())
          case Some(error) =>
            // Wrap a CancellationException so it is not mistaken for a cancel or a replacement;
            // `get` still reports it as the cause.
            try release(key, started)
            finally started.completeExceptionally(
              if (error.isInstanceOf[CancellationException]) new CompletionException(error)
              else error
            )
        }
      } else started.completeExceptionally(new ExecutionQueue.Replaced)
    } finally {
      if (interrupted) Thread.currentThread().interrupt()
    }
  }

  /** Whether the run of `started` still holds `key`'s slot. Call with the lock held. */
  private def isCurrent(key: K, started: CompletableFuture[Unit]): Boolean =
    running.get(key).contains(started)

  private def release(key: K, started: CompletableFuture[Unit]): Unit = {
    val someoneWaits = synchronized {
      if (isCurrent(key, started)) {
        running.remove(key)
        waiting.nonEmpty
      } else false
    }
    if (someoneWaits) deferredStarts.execute(() => startNext())
  }

  /** Starts the run at the head of the queue, if a slot is free. */
  private def startNext(): Unit = {
    val next = synchronized {
      if (running.size >= limit) None
      else
        waiting.headOption.map {
          case (key, entry) =>
            waiting.remove(key)
            running(key) = entry.started
            (key, entry)
        }
    }
    next.foreach {
      case (key, entry) =>
        // Start even if a subscriber throws: the run already holds the slot.
        try placesMovedSubject.onNext(())
        finally run(key, entry.start, entry.started)
    }
  }
}
