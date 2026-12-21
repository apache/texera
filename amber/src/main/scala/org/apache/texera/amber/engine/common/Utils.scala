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

import com.twitter.util.{Duration, Future, Timer}
import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState

import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.locks.Lock
import scala.util.control.NonFatal

object Utils extends LazyLogging {

  /**
    * Gets the real path of the amber home directory by:
    * 1): check if the current directory is texera/amber
    * if it's not then:
    * 2): search the siblings and children to find the texera home path
    *
    * @return the real absolute path to amber home directory
    */
  lazy val amberHomePath: Path = {
    val currentWorkingDirectory = Paths.get(".").toRealPath()
    // check if the current directory is the amber home path
    if (isAmberHomePath(currentWorkingDirectory)) {
      currentWorkingDirectory
    } else {
      // from current path's directory, search its children to find amber home path
      // current max depth is set to 2 (current path's siblings and direct children)
      val searchChildren = Files
        .walk(currentWorkingDirectory, 2)
        .filter((path: Path) => isAmberHomePath(path))
        .findAny
      if (searchChildren.isPresent) {
        searchChildren.get
      } else {
        throw new RuntimeException(
          "Finding texera home path failed. Current working directory is " + currentWorkingDirectory
        )
      }
    }
  }
  val AMBER_HOME_FOLDER_NAME = "amber";

  /**
    * Retry the given logic with a backoff time interval, doubling the backoff after each attempt.
    *
    * The waits are scheduled on `timer`, so no thread is blocked between attempts. That matters
    * for callers on an actor or coordinator thread, where a `Thread.sleep` would also stall
    * unrelated work queued on that thread.
    *
    * This is the non-blocking half of the pair: for blocking work, use
    * `org.apache.texera.common.util.RetryUtil.withBackoff` in `common/util`, which takes the same
    * attempts-and-doubling knobs. It lives in a separate module because this variant needs
    * `com.twitter:util-core`, which only `amber` declares.
    *
    * A synchronous throw while evaluating `fn` counts as a failed attempt, same as a failed
    * `Future`. Fatal errors are never retried in either shape: they propagate immediately.
    *
    * @param attempts            total number of attempts. if n <= 1 then it will not retry at all.
    * @param baseBackoffTimeInMS time to wait before next attempt, started with the base time, and doubled after each attempt.
    * @param timer               schedules the waits between attempts; no thread is blocked.
    * @param onRetry             invoked before each wait with the failure, the 1-based number of the
    *                            attempt that just failed, and the backoff about to be waited in ms.
    *                            Override it to log with caller context.
    * @param fn                  the target function to execute, re-evaluated on each attempt.
    * @tparam T any value type the provided function fn's `Future` yields.
    * @return `fn`'s eventual value, or the last failure once `attempts` is exhausted.
    */
  def retry[T](
      attempts: Int,
      baseBackoffTimeInMS: Long,
      timer: Timer,
      onRetry: (Throwable, Int, Long) => Unit = logRetryAttempt
  )(fn: => Future[T]): Future[T] = {
    def attempt(attemptNumber: Int, backoffTimeInMS: Long): Future[T] =
      Future(fn).flatten.rescue {
        // `NonFatal` so that a fatal handed back as a failed `Future` is not retried either, matching
        // the blocking sibling `RetryUtil.withBackoff`, which uses the same `NonFatal` predicate.
        case NonFatal(e) if attemptNumber < attempts =>
          onRetry(e, attemptNumber, backoffTimeInMS)
          Future
            .sleep(Duration.fromMilliseconds(backoffTimeInMS))(timer)
            .flatMap(_ => attempt(attemptNumber + 1, backoffTimeInMS * 2))
      }

    attempt(attemptNumber = 1, backoffTimeInMS = baseBackoffTimeInMS)
  }

  private def logRetryAttempt(failure: Throwable, attempt: Int, backoffTimeInMS: Long): Unit =
    logger.warn(
      "retrying after " + backoffTimeInMS + "ms, attempts made so far: " + attempt,
      failure
    )

  private def isAmberHomePath(path: Path): Boolean = {
    path.toRealPath().endsWith(AMBER_HOME_FOLDER_NAME)
  }

  def aggregatedStateToString(state: WorkflowAggregatedState): String = {
    state match {
      case WorkflowAggregatedState.UNINITIALIZED => "Uninitialized"
      case WorkflowAggregatedState.READY         => "Initializing"
      case WorkflowAggregatedState.RUNNING       => "Running"
      case WorkflowAggregatedState.PAUSING       => "Pausing"
      case WorkflowAggregatedState.PAUSED        => "Paused"
      case WorkflowAggregatedState.RESUMING      => "Resuming"
      case WorkflowAggregatedState.COMPLETED     => "Completed"
      case WorkflowAggregatedState.TERMINATED    => "Terminated"
      case WorkflowAggregatedState.FAILED        => "Failed"
      case WorkflowAggregatedState.KILLED        => "Killed"
      case WorkflowAggregatedState.UNKNOWN       => "Unknown"
      case WorkflowAggregatedState.Unrecognized(unrecognizedValue) =>
        s"Unrecognized($unrecognizedValue)"
    }
  }

  def stringToAggregatedState(str: String): WorkflowAggregatedState = {
    str.trim.toLowerCase match {
      case "uninitialized" => WorkflowAggregatedState.UNINITIALIZED
      case "ready"         => WorkflowAggregatedState.READY
      case "initializing"  => WorkflowAggregatedState.READY // accept alias
      case "running"       => WorkflowAggregatedState.RUNNING
      case "pausing"       => WorkflowAggregatedState.PAUSING
      case "paused"        => WorkflowAggregatedState.PAUSED
      case "resuming"      => WorkflowAggregatedState.RESUMING
      case "completed"     => WorkflowAggregatedState.COMPLETED
      case "failed"        => WorkflowAggregatedState.FAILED
      case "killed"        => WorkflowAggregatedState.KILLED
      case "terminated"    => WorkflowAggregatedState.TERMINATED
      case "unknown"       => WorkflowAggregatedState.UNKNOWN
      case other           => throw new IllegalArgumentException(s"Unrecognized state: $other")
    }
  }

  /**
    * @param state indicates the workflow state
    * @return code indicates the status of the execution in the DB it is 0 by default for any unused states.
    *         This code is stored in the DB and read in the frontend.
    *         If these codes are changed, they also have to be changed in the frontend `ngbd-modal-workflow-executions.component.ts`
    */
  def maptoStatusCode(state: WorkflowAggregatedState): Byte = {
    state match {
      case WorkflowAggregatedState.UNINITIALIZED => 0
      case WorkflowAggregatedState.READY         => 0
      case WorkflowAggregatedState.RUNNING       => 1
      case WorkflowAggregatedState.PAUSED        => 2
      case WorkflowAggregatedState.COMPLETED     => 3
      case WorkflowAggregatedState.FAILED        => 4
      case WorkflowAggregatedState.KILLED        => 5
      case _                                     => -1
    }
  }

  /**
    * The state a status code in the DB stands for: the reverse of `maptoStatusCode`, to be changed
    * together with it. Code 0 is filed for both UNINITIALIZED and READY and reads back as READY;
    * a code `maptoStatusCode` does not write reads back as UNKNOWN.
    */
  def statusCodeToState(code: Short): WorkflowAggregatedState = {
    code.toInt match {
      case 0 => WorkflowAggregatedState.READY
      case 1 => WorkflowAggregatedState.RUNNING
      case 2 => WorkflowAggregatedState.PAUSED
      case 3 => WorkflowAggregatedState.COMPLETED
      case 4 => WorkflowAggregatedState.FAILED
      case 5 => WorkflowAggregatedState.KILLED
      case _ => WorkflowAggregatedState.UNKNOWN
    }
  }

  def withLock[X](instructions: => X)(implicit lock: Lock): X = {
    lock.lock()
    try {
      instructions
    } finally {
      lock.unlock()
    }
  }
}
