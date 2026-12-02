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

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.storage.{
  DocumentNotFoundException,
  ExecutionLogEntry,
  ExecutionLogStore,
  VFSURIFactory
}
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._

import java.net.URI
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import scala.collection.mutable
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.control.NonFatal

/**
  * Records how an execution goes. The services learn it from there, also when the computing unit is
  * gone. No call waits for the storage, so that the engine does not stop when the storage does.
  */
trait ExecutionRecorder {

  /**
    * Records a change of the status. Statuses between two others, like PAUSING, are not recorded, and
    * neither is anything after the end.
    */
  def recordStatus(status: WorkflowAggregatedState): Unit

  /**
    * Has `commit` done before the end of the execution is recorded. So when the log shows the end, the
    * other tables of the execution are complete. Only a commit that fails is not tried again.
    */
  def beforeEnd(commit: () => Unit): Unit

  /**
    * Waits until the end of the execution is recorded, at most `timeout`.
    *
    * @return whether nothing is left to be recorded.
    */
  def awaitEnd(timeout: FiniteDuration): Boolean
}

object ExecutionRecorder {

  /**
    * How often the log shows that the engine is alive. An execution without a sign of life is taken
    * for lost after `execution-closing.lost-after-seconds`, which has to be several times longer.
    */
  val SignOfLifeInterval: FiniteDuration = 30.seconds

  private val EndStates: Set[WorkflowAggregatedState] = Set(COMPLETED, FAILED, KILLED)

  /** Whether an execution does not leave `status` any more. */
  def isEnd(status: WorkflowAggregatedState): Boolean =
    EndStates.contains(status) || status == TERMINATED

  /** Starts to record the execution of `context` in the log of the execution. */
  def start(context: WorkflowContext): ExecutionRecorder =
    new ExecutionLogRecorder(
      VFSURIFactory
        .createExecutionLogURI(context.workflowId, context.executionId, context.warehouse)
    )

  /** Records nothing, for an execution whose log nobody reads. */
  def none: ExecutionRecorder =
    new ExecutionRecorder {
      private val commits = mutable.ArrayBuffer.empty[() => Unit]
      override def recordStatus(status: WorkflowAggregatedState): Unit =
        if (isEnd(status)) synchronized {
          commits.foreach(_.apply())
          commits.clear()
        }
      override def beforeEnd(commit: () => Unit): Unit = synchronized(commits += commit)
      override def awaitEnd(timeout: FiniteDuration): Boolean = true
    }
}

/**
  * Records an execution in its log (see [[ExecutionLogStore]]).
  *
  * One thread does all the writing: each change of the status at once, and a sign of life when
  * nothing was written for a while. What could not be written is kept, and written with the next
  * sign of life. So a storage that is away for a time delays the log, but does not change it.
  *
  * @param uri the log of the execution.
  */
private[common] class ExecutionLogRecorder(
    uri: URI,
    store: ExecutionLogStore = ExecutionLogStore,
    signOfLifeInterval: FiniteDuration = ExecutionRecorder.SignOfLifeInterval
) extends ExecutionRecorder
    with LazyLogging {

  private val executionId = VFSURIFactory.decodeURI(uri).executionId.id

  // Guarded by this object.
  private val unwritten = mutable.ArrayBuffer.empty[ExecutionLogEntry]
  private val commitsBeforeEnd = mutable.ArrayBuffer.empty[() => Unit]
  private var lastStatus: WorkflowAggregatedState = UNINITIALIZED
  private var closed = false

  // Used by the thread alone.
  private var created = false
  private var failing = false

  private val thread: ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor { (task: Runnable) =>
      val thread = new Thread(task, s"execution-recorder-$executionId")
      thread.setDaemon(true)
      thread
    }
  thread.scheduleWithFixedDelay(
    () => write(),
    0,
    signOfLifeInterval.toMillis,
    TimeUnit.MILLISECONDS
  )

  override def recordStatus(status: WorkflowAggregatedState): Unit = {
    val recorded = if (status == TERMINATED) KILLED else status
    recorded match {
      case READY | RUNNING | PAUSED | COMPLETED | FAILED | KILLED =>
        synchronized {
          if (!closed && recorded != lastStatus) {
            lastStatus = recorded
            unwritten += ExecutionLogEntry(System.currentTimeMillis(), recorded.name)
            closed = ExecutionRecorder.isEnd(recorded)
            thread.execute(() => write())
          }
        }
      case _ =>
    }
  }

  override def beforeEnd(commit: () => Unit): Unit = synchronized(commitsBeforeEnd += commit)

  override def awaitEnd(timeout: FiniteDuration): Boolean =
    thread.awaitTermination(timeout.toMillis, TimeUnit.MILLISECONDS)

  /** Writes what is not written yet, or else a sign of life. */
  private def write(): Unit =
    try {
      if (!thread.isShutdown) {
        if (!created) {
          store.create(uri)
          created = true
        }
        // If the end is among the entries, it is the last one.
        val (entries, ending) = synchronized((unwritten.toList, closed))
        if (ending) commitBeforeEnd()
        if (entries.isEmpty) store.signOfLife(uri, System.currentTimeMillis())
        else store.append(uri, entries, System.currentTimeMillis())
        synchronized(unwritten.dropInPlace(entries.size))
        if (failing) logger.info(s"The log of execution $executionId is written again.")
        failing = false
        if (ending) thread.shutdown()
      }
    } catch {
      case _: DocumentNotFoundException =>
        logger.info(s"The log of execution $executionId is gone, so the execution was deleted.")
        synchronized { closed = true }
        // This fails as well, but lets go of what is kept for it.
        commitBeforeEnd()
        thread.shutdown()
      // Whatever it is: a scheduled task that throws is not run again, and an execution that shows no
      // sign of life is taken for lost.
      case failure: Throwable =>
        if (!failing) {
          logger.warn(
            s"The log of execution $executionId could not be written, which is tried again.",
            failure
          )
        }
        failing = true
    }

  private def commitBeforeEnd(): Unit = {
    val commits = synchronized {
      val all = commitsBeforeEnd.toList
      commitsBeforeEnd.clear()
      all
    }
    commits.foreach { commit =>
      try commit()
      catch {
        case NonFatal(failure) =>
          logger.warn(s"A table of execution $executionId may be incomplete.", failure)
      }
    }
  }
}
