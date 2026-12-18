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

  /** Cancels a run that a newer run of its key replaced before it could start. */
  final class Replaced extends CancellationException("a newer run took this run's place")
}

/**
  * Admits a computing unit's executions: at most `limit` run at the same time, and the rest wait
  * in the order they were submitted (#10065).
  *
  * A key is a workflow, which has at most one execution in a computing unit, so it holds at most
  * one slot or one place in line. A new run of a workflow takes the place of its previous run:
  * it starts at once in the slot of a running one, which it replaces, and takes the place in line
  * of a waiting one. Either way the number of running executions does not grow. A key starts one
  * run at a time, and a run that a newer one replaced before it could start is cancelled instead.
  *
  * @param limit          the most executions that run at the same time; 0 or less means no limit.
  * @param deferredStarts starts the run at the head of the line once a slot frees. A slot frees
  *                       when a run finishes, and the thread reporting that may be holding the
  *                       finished run's state store, so the next start must not run on it.
  */
class ExecutionQueue[K](limit: Int, deferredStarts: Executor) {

  private final case class Waiting(
      start: (() => Unit) => Unit,
      started: CompletableFuture[Unit]
  )

  // Each admitted run, by the future `submit` returned for it, which tells this run's admission
  // apart from a newer one: a replaced run that finishes late cannot free its successor's slot.
  private val running = mutable.HashMap.empty[K, CompletableFuture[Unit]]
  // Insertion-ordered; updating an existing key keeps its place.
  private val waiting = mutable.LinkedHashMap.empty[K, Waiting]
  // Keys with a start under way.
  private val starting = mutable.HashSet.empty[K]
  // Serialized, since runs leave the line on several threads. One thread at a time runs the
  // subscribers: a thread that emits while another does queues its emission for that one and
  // returns at once. So threads that emit while holding a workflow's lock cannot deadlock.
  private val placesMovedSubject: Subject[Unit] = PublishSubject.create[Unit]().toSerialized

  /**
    * Emits each time a run leaves the line, to start or cancelled, which moves every run behind it
    * one place up. It carries no places, which may have moved again by the time a subscriber hears
    * of it; a subscriber asks for them, which it may, since this emits outside the queue's lock.
    */
  val placesMoved: Observable[Unit] = placesMovedSubject

  /**
    * Starts a run of `key` now, or once a slot frees. `start` is handed the callback that frees the
    * run's slot, to call when the run finishes; calls after the first, and calls from a run that a
    * newer run of `key` replaced, do nothing.
    *
    * Admitted at once, the run starts on the calling thread, after any start of `key` already under
    * way; otherwise it waits in line. Either way the returned future completes when the run has
    * started, fails with the reason it could not start (a CancellationException comes in a
    * CompletionException, which `get` unwraps), or is cancelled: with [[ExecutionQueue.Replaced]]
    * when a newer run of `key` replaced it before it started.
    */
  def submit(key: K)(start: (() => Unit) => Unit): CompletableFuture[Unit] = {
    val started = new CompletableFuture[Unit]()
    val (admitted, replaced) = synchronized {
      // A free slot goes to the head of the line first, so a newcomer takes it only if none waits.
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
    * Takes `key`'s waiting run out of line, or, given `run`, only the run `submit` returned `run`
    * for: a newer run of `key` may have taken its place. False when there is no such run waiting.
    * `onRemoved` is called once the run is out of line and cancelled, before the line hears of it.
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

  /** Whether `key` has a run in line. */
  def isInLine(key: K): Boolean = synchronized(waiting.contains(key))

  /** The place in line of `key`'s waiting run, 1 for the run that starts next, if it has one. */
  def placeInLine(key: K): Option[Int] =
    synchronized {
      val index = waiting.keysIterator.indexOf(key)
      if (index < 0) None else Some(index + 1)
    }

  /** The future of `key`'s run that left the line and has not finished starting, if any. */
  def startUnderWay(key: K): Option[CompletableFuture[Unit]] =
    synchronized(running.get(key).filterNot(_.isDone))

  /**
    * Runs `start` once no other start of `key` is under way, and frees the run's slot again if it
    * fails to start, failing `started` with the reason. A run that a newer run of `key` replaced in
    * the meantime is cancelled instead.
    *
    * The wait does not end on an interrupt: a run admitted to the slot of a running one is what
    * tears that one down, so giving up would free the slot while the replaced run goes on. The
    * interrupt is kept for the caller instead.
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
            // A CancellationException is wrapped, so that it does not read as the run taken out of
            // line or replaced; `get` still gives it as the cause.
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

  /** Whether the run `started` belongs to still holds `key`'s slot; call holding the lock. */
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

  /** Starts the run at the head of the line, if a slot is free for it. */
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
        // Started even if a fatal error escapes telling the line: the run holds its slot already.
        try placesMovedSubject.onNext(())
        finally run(key, entry.start, entry.started)
    }
  }
}
