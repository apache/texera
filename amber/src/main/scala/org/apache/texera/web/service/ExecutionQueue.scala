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

import java.util.concurrent.{CompletableFuture, Executor}
import scala.collection.mutable

/**
  * Admits a computing unit's executions: at most `limit` run at the same time, and the rest wait
  * in the order they were submitted (#10065).
  *
  * A key is a workflow, which has at most one execution in a computing unit, so it holds at most
  * one slot or one place in line. A new run of a workflow takes the place of its previous run:
  * it starts at once in the slot of a running one, which it replaces, and takes the place in line
  * of a waiting one. Either way the number of running executions does not grow.
  *
  * @param limit          the most executions that run at the same time; 0 or less means no limit.
  * @param deferredStarts starts the run at the head of the line once a slot frees. A slot frees
  *                       when a run finishes, and the thread reporting that may be holding the
  *                       finished run's state store, so the next start must not run on it.
  */
class ExecutionQueue[K](limit: Int, deferredStarts: Executor) {

  /** Identifies one admission, so a replaced run that finishes late cannot free its successor's slot. */
  private final class Slot

  private final case class Waiting(
      start: (() => Unit) => Unit,
      started: CompletableFuture[Unit]
  )

  private val running = mutable.HashMap.empty[K, Slot]
  // Insertion-ordered; updating an existing key keeps its place. A run stays here until the
  // moment it starts, so it can be replaced or cancelled until then.
  private val waiting = mutable.LinkedHashMap.empty[K, Waiting]
  // Runs that left the line for a slot and are being started on `deferredStarts`.
  private val starting = mutable.HashSet.empty[K]

  /**
    * Starts a run of `key` now, or once a slot frees. `start` is handed the callback that frees the
    * run's slot, to call when the run finishes; calls after the first, and calls from a run that a
    * newer run of `key` replaced, do nothing.
    *
    * Admitted at once, the run starts on the calling thread, and a failure to start is thrown here.
    * Otherwise the returned future completes when the run has started, fails with the reason it
    * could not, or is cancelled when the run leaves the line without starting.
    */
  def submit(key: K)(start: (() => Unit) => Unit): CompletableFuture[Unit] = {
    val started = new CompletableFuture[Unit]()
    val (admitted, replaced) = synchronized {
      // A free slot goes to the head of the line first, so a newcomer takes it only if none waits.
      if (limit <= 0 || running.contains(key) || (running.size < limit && waiting.isEmpty)) {
        (Some(admit(key)), None)
      } else {
        (None, waiting.put(key, Waiting(start, started)))
      }
    }
    replaced.foreach(_.started.cancel(false))
    admitted.foreach(run(key, _, start, started))
    started
  }

  /** Takes `key`'s waiting run out of line. False when `key` has no run waiting. */
  def cancel(key: K): Boolean = {
    val removed = synchronized(waiting.remove(key))
    removed.foreach(_.started.cancel(false))
    removed.isDefined
  }

  /** Whether `key` has a run in line, or one that left it and has not finished starting yet. */
  def isWaiting(key: K): Boolean = synchronized(waiting.contains(key) || starting.contains(key))

  /** Gives `key` a new slot. Call with the lock held. */
  private def admit(key: K): Slot = {
    val slot = new Slot
    running(key) = slot
    slot
  }

  /** Runs `start` in `slot`, and frees the slot again if the run fails to start. */
  private def run(
      key: K,
      slot: Slot,
      start: (() => Unit) => Unit,
      started: CompletableFuture[Unit]
  ): Unit = {
    try start(() => release(key, slot))
    catch {
      case error: Throwable =>
        release(key, slot)
        throw error
    }
    started.complete(())
  }

  private def release(key: K, slot: Slot): Unit = {
    val someoneWaits = synchronized {
      running.get(key).contains(slot) && {
        running.remove(key)
        waiting.nonEmpty
      }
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
            starting += key
            (key, admit(key), entry)
        }
    }
    next.foreach {
      case (key, slot, entry) =>
        try run(key, slot, entry.start, entry.started)
        catch { case error: Throwable => entry.started.completeExceptionally(error) }
        finally synchronized(starting -= key)
    }
  }
}
