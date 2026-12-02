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

package org.apache.texera.web.service.execution

import com.typesafe.scalalogging.LazyLogging
import io.dropwizard.lifecycle.Managed
import org.apache.texera.amber.core.storage.{ExecutionLogHead, ExecutionLogStore}
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.FAILED
import org.apache.texera.amber.engine.common.ExecutionRecorder
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.common.config.{ApplicationConfig, StorageConfig}
import org.apache.texera.web.service.WorkflowEmailNotifier
import org.apache.texera.web.service.execution.ExecutionClosingJob._

import java.time.Instant
import java.util.concurrent.{
  ConcurrentHashMap,
  ExecutorService,
  Executors,
  ScheduledExecutorService,
  ThreadFactory,
  TimeUnit
}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

object ExecutionClosingJob {

  /** How many logs are read at once. */
  private val Concurrency = 8

  /**
    * How long an execution that was taken for lost can still show that it was not. A computing unit
    * that was cut off from the storage writes its log when it is back.
    */
  private val ReconsideredFor: FiniteDuration = 1.hour

  /**
    * What the job saw when it last looked at an execution.
    *
    * @param silentLooks how often in a row it has seen this sign of life before.
    */
  private final case class Seen(signOfLifeMs: Long, silentLooks: Int)

  /** @param sinceMs since when an execution has this status, on the clock of its computing unit. */
  private final case class CurrentStatus(state: WorkflowAggregatedState, sinceMs: Long)

  private def sendStatusEmail(
      execution: ExecutionRecord,
      email: StatusEmail,
      state: WorkflowAggregatedState,
      sinceMs: Long
  ): Unit = {
    val notifier =
      new WorkflowEmailNotifier(execution.workflowId.id, email.address, email.linkBase)
    notifier.sendStatusEmail(state, Instant.ofEpochMilli(sinceMs))
  }

  private def daemon(name: String): ThreadFactory =
    (task: Runnable) => {
      val thread = new Thread(task, name)
      thread.setDaemon(true)
      thread
    }
}

/**
  * Keeps the status of the executions in the database up to date. At fixed times, it reads the logs
  * that the engine keeps of the executions that have not ended (see [[ExecutionRecorder]]).
  *
  * An execution whose log shows no sign of life for a while has lost its computing unit, and is
  * recorded as failed. The job never compares the clock of a unit with its own: it counts how often it
  * has seen the same sign of life. A log that it cannot read says nothing, so a storage that is away
  * ends no execution.
  *
  * Several Dashboard Services can run this job at the same time. Each change of a status is made by one
  * of them, which also tells the user about it by e-mail, if they asked for that.
  *
  * @param intervalSeconds   how often the logs are read.
  * @param lostAfterSeconds  after how long without a sign of life an execution is lost.
  * @param log               where the logs are.
  * @param sendEmail         tells a user about the status that an execution has since a time.
  * @param clock             the time now, in epoch milliseconds.
  * @param warehousesEnabled whether executions write into the warehouses of their users.
  */
class ExecutionClosingJob(
    intervalSeconds: Int = ApplicationConfig.executionClosingIntervalInSecs,
    lostAfterSeconds: Int = ApplicationConfig.executionClosingLostAfterInSecs,
    log: ExecutionLogStore = ExecutionLogStore,
    sendEmail: (ExecutionRecord, StatusEmail, WorkflowAggregatedState, Long) => Unit =
      sendStatusEmail,
    clock: () => Long = () => System.currentTimeMillis(),
    warehousesEnabled: Boolean = StorageConfig.warehouseEnabled
) extends Managed
    with LazyLogging {

  require(intervalSeconds > 0, "execution-closing.interval-seconds must be greater than 0")
  require(
    lostAfterSeconds > 2 * ExecutionRecorder.SignOfLifeInterval.toSeconds,
    "execution-closing.lost-after-seconds must be greater than " +
      s"${2 * ExecutionRecorder.SignOfLifeInterval.toSeconds}, since a computing unit shows a sign " +
      s"of life every ${ExecutionRecorder.SignOfLifeInterval}"
  )

  private val lostAfterLooks = math.ceil(lostAfterSeconds.toDouble / intervalSeconds).toInt

  private val lastSeen = new ConcurrentHashMap[ExecutionIdentity, Seen]()

  private val scheduler: ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor(daemon("execution-closing"))
  private val readers: ExecutorService =
    Executors.newFixedThreadPool(Concurrency, daemon("execution-closing-reader"))
  // E-mails have a thread of their own, since a mail server can take its time.
  private val mailer: ExecutorService =
    Executors.newSingleThreadExecutor(daemon("execution-closing-mailer"))

  override def start(): Unit = {
    val task: Runnable = () =>
      try runOnce()
      catch {
        case _: InterruptedException => // The service is stopping.
        // Whatever it is: a task that throws is not scheduled again.
        case failure: Throwable =>
          logger.error("The status of no execution could be updated.", failure)
      }
    scheduler.scheduleWithFixedDelay(task, 0, intervalSeconds, TimeUnit.SECONDS)
  }

  override def stop(): Unit = {
    scheduler.shutdownNow()
    readers.shutdownNow()
    mailer.shutdown()
  }

  /** Looks once at each execution that has not ended, or may have been taken for lost by mistake. */
  private[execution] def runOnce(): Unit = {
    val executions =
      ExecutionRecords.notEndedOrFailedSince(clock() - ReconsideredFor.toMillis)
    lastSeen.keySet().retainAll(executions.map(_.executionId).toSet.asJava)
    readers.invokeAll(
      executions.map(execution => Executors.callable(() => lookAt(execution))).asJava
    )
  }

  private def lookAt(execution: ExecutionRecord): Unit =
    try {
      val head = if (isReadable(execution)) log.head(execution.logUri) else None
      currentStatus(execution, head)
        .filter(current =>
          maptoStatusCode(current.state).toShort != execution.status ||
            execution.updatedAtMs.isEmpty
        )
        .foreach(record(execution, _))
    } catch {
      case NonFatal(failure) =>
        // Without the stack trace: a storage that is away says the same of every execution.
        logger.warn(s"The status of ${nameOf(execution)} could not be updated: ${failure.toString}")
    }

  /**
    * While warehouses of users are disabled, nothing is read from them. So an execution in one shows no
    * sign of life.
    */
  private def isReadable(execution: ExecutionRecord): Boolean =
    warehousesEnabled || execution.warehouse.isEmpty

  /** The status that an execution has now, as far as its log and its signs of life tell. */
  private def currentStatus(
      execution: ExecutionRecord,
      head: Option[ExecutionLogHead]
  ): Option[CurrentStatus] = {
    val signOfLifeMs = head.fold(0L)(_.signOfLifeMs)
    val before = Option(lastSeen.get(execution.executionId))
    val showsLife = before.exists(_.signOfLifeMs != signOfLifeMs)
    val silentLooks = before.filterNot(_ => showsLife).fold(0)(_.silentLooks + 1)
    lastSeen.put(execution.executionId, Seen(signOfLifeMs, silentLooks))

    val logged = for {
      entry <- head.flatMap(_.latest)
      state <- WorkflowAggregatedState.fromName(entry.status)
    } yield CurrentStatus(state, entry.timeMs)

    if (logged.exists(status => ExecutionRecorder.isEnd(status.state))) logged
    else if (silentLooks >= lostAfterLooks) Some(CurrentStatus(FAILED, lastActive(execution, head)))
    else if (execution.hasFailed && !showsLife) None
    else logged
  }

  private def lastActive(execution: ExecutionRecord, head: Option[ExecutionLogHead]): Long =
    head
      .map(_.signOfLifeMs)
      .orElse(execution.updatedAtMs)
      .getOrElse(execution.startedAtMs)

  private def record(execution: ExecutionRecord, current: CurrentStatus): Unit = {
    // The time is from the clock of the computing unit, which may be wrong.
    val sinceMs = current.sinceMs.min(clock()).max(execution.startedAtMs)
    if (ExecutionRecords.updateStatus(execution, maptoStatusCode(current.state), sinceMs)) {
      logger.info(s"The status of ${nameOf(execution)} is ${current.state.name}.")
      if (WorkflowEmailNotifier.shouldSendEmail(current.state)) {
        execution.email.foreach { email =>
          mailer.execute { () =>
            try sendEmail(execution, email, current.state, sinceMs)
            catch {
              case NonFatal(failure) =>
                logger.warn(s"No e-mail was sent about ${nameOf(execution)}.", failure)
            }
          }
        }
      }
    }
  }

  private def nameOf(execution: ExecutionRecord): String =
    s"execution ${execution.executionId.id} of workflow ${execution.workflowId.id}"
}
