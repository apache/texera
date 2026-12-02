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
import org.apache.texera.amber.core.storage.{
  ExecutionLogHead,
  ExecutionLogStore,
  ExecutionTable,
  ExecutionTables
}
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.FAILED
import org.apache.texera.amber.engine.common.ExecutionRecorder
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.common.config.{ApplicationConfig, StorageConfig}
import org.apache.texera.web.service.WorkflowEmailNotifier
import org.apache.texera.web.service.execution.ExecutionClosingJob._

import java.net.URI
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
    * How much longer an execution is waited for while its log is out of reach. Then it is given up, since
    * the fault can be one that stays, such as a bucket that was deleted.
    */
  private val GivenUpAfter: FiniteDuration = 1.hour

  /** How long the job may take to stop. */
  private val StopTimeout: FiniteDuration = 5.seconds

  /**
    * What the job saw when it last looked at an execution.
    *
    * @param signOfLifeMs the last sign of life in its log; 0 if there is none, and None if the log was out
    *                     of reach since the job started.
    * @param silentLooks  how often in a row the job had seen no other sign of life before.
    * @param countedLooks how often in a row, up to this look, the engine could have shown another one.
    * @param status       the status that the database had.
    * @param showsLife    whether there was a new sign of life while the database had this status.
    */
  private final case class Seen(
      signOfLifeMs: Option[Long],
      silentLooks: Int,
      countedLooks: Int,
      status: Short,
      showsLife: Boolean
  )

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
  * Keeps the database up to date about the executions: their status, and where their tables are and how
  * much they hold. At fixed times, it reads the logs that the engine keeps of the executions that have
  * not ended (see [[ExecutionRecorder]]), and looks at their tables if the engine has written since.
  *
  * An execution whose log shows no sign of life for a while has lost its computing unit, and is
  * recorded as failed. The job never compares the clock of a unit with its own: it counts how often it
  * has seen the same sign of life. It only counts while the log can be read and written, so a storage that
  * is away ends no execution, unless it stays away for more than an hour.
  *
  * Several Dashboard Services can run this job at the same time. Each change of a status is made by one
  * of them, which also tells the user about it by e-mail, if they asked for that, and deletes the
  * results of the executions that were replaced.
  *
  * @param intervalSeconds   how often the logs are read.
  * @param lostAfterSeconds  after how long without a sign of life an execution is lost.
  * @param log               where the logs are.
  * @param tablesOf          the tables that an execution has now.
  * @param sendEmail         tells a user about the status that an execution has since a time.
  * @param clearResults      deletes the results of an execution.
  * @param clock             the time now, in epoch milliseconds.
  * @param warehousesEnabled whether executions write into the warehouses of their users.
  */
class ExecutionClosingJob(
    intervalSeconds: Int = ApplicationConfig.executionClosingIntervalInSecs,
    lostAfterSeconds: Int = ApplicationConfig.executionClosingLostAfterInSecs,
    log: ExecutionLogStore = ExecutionLogStore,
    tablesOf: ExecutionRecord => Seq[ExecutionTable] = execution =>
      ExecutionTables.of(execution.workflowId, execution.executionId, execution.warehouse),
    sendEmail: (ExecutionRecord, StatusEmail, WorkflowAggregatedState, Long) => Unit =
      sendStatusEmail,
    clearResults: ExecutionIdentity => Unit = ExecutionStorage.clearResults,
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

  private def looksIn(seconds: Long): Int = math.ceil(seconds.toDouble / intervalSeconds).toInt
  private val lostAfterLooks = looksIn(lostAfterSeconds)
  // Two signs of life are missing, so this is not because one came a little late.
  private val overdueAfterLooks = looksIn(2 * ExecutionRecorder.SignOfLifeInterval.toSeconds)
  private val givenUpAfterLooks = lostAfterLooks + looksIn(GivenUpAfter.toSeconds)

  private val lastSeen = new ConcurrentHashMap[ExecutionIdentity, Seen]()

  private val scheduler: ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor(daemon("execution-closing"))
  private val readers: ExecutorService =
    Executors.newFixedThreadPool(Concurrency, daemon("execution-closing-reader"))
  // What follows a change of a status has threads of its own, since it can take its time.
  private val mailer: ExecutorService =
    Executors.newSingleThreadExecutor(daemon("execution-closing-mailer"))
  private val cleaner: ExecutorService =
    Executors.newSingleThreadExecutor(daemon("execution-closing-cleaner"))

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

  /**
    * Finishes what it has begun, as nobody looks at an execution again that has ended. It does not wait
    * long for that.
    */
  override def stop(): Unit = {
    val deadline = StopTimeout.fromNow
    // Each of them can still give the ones after it something to do.
    Seq(scheduler, readers, mailer, cleaner).foreach { threads =>
      threads.shutdown()
      if (!threads.awaitTermination(deadline.timeLeft.toMillis, TimeUnit.MILLISECONDS)) {
        threads.shutdownNow()
      }
    }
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
      val read = readLogOf(execution)
      val head = read.flatten
      val seen = see(execution, read)
      val change = currentStatus(execution, head, seen).filter(current =>
        maptoStatusCode(current.state).toShort != execution.status ||
          execution.updatedAtMs.isEmpty
      )
      val hasNews = head.isDefined && (seen.silentLooks == 0 || change.isDefined)
      val hasRecorded = hasNews && attempt(s"record the tables of ${nameOf(execution)}") {
        record(execution, Some(tablesOf(execution)), change)
      }.isDefined
      // Nobody looks at the tables after the end. So the end waits for them, but not for ever.
      val waits =
        hasNews && change.exists(current => ExecutionRecorder.isEnd(current.state)) && canWait(seen)
      if (change.isDefined && !hasRecorded && !waits) record(execution, tables = None, change)
    } catch {
      case NonFatal(failure) =>
        logger.warn(s"The status of ${nameOf(execution)} could not be updated.", failure)
    }

  /**
    * What its log says: None if it is out of reach, and Some(None) if there is no log. While warehouses of
    * users are disabled, nothing is read from them. So an execution in one has no log.
    */
  private def readLogOf(execution: ExecutionRecord): Option[Option[ExecutionLogHead]] =
    if (warehousesEnabled || execution.warehouse.isEmpty) reach(execution)(log.head) else Some(None)

  /** What `use` makes of the log of `execution`; None if the log is out of reach. */
  private def reach[T](execution: ExecutionRecord)(use: URI => T): Option[T] =
    try Some(use(execution.logUri))
    catch {
      case NonFatal(failure) =>
        // Without the stack trace: a storage that is away says the same of every execution.
        logger.warn(s"The log of ${nameOf(execution)} is out of reach: ${failure.toString}")
        None
    }

  private def see(execution: ExecutionRecord, read: Option[Option[ExecutionLogHead]]): Seen = {
    val before = Option(lastSeen.get(execution.executionId))
    val signOfLifeMs =
      read.map(_.fold(0L)(_.signOfLifeMs)).orElse(before.flatMap(_.signOfLifeMs))
    val isSilent = before.exists(seen => seen.signOfLifeMs.forall(signOfLifeMs.contains))
    val silentLooks = if (isSilent) before.fold(0)(_.silentLooks + 1) else 0
    // An engine that cannot write to its log is silent as well. That is only checked when a silence is long.
    def canBeWritten =
      read.flatten.isEmpty || execution.hasFailed || silentLooks < overdueAfterLooks ||
        reach(execution)(log.requireWritable(_, clock())).isDefined
    val counts = isSilent && read.isDefined && canBeWritten
    val seen = Seen(
      signOfLifeMs,
      silentLooks,
      countedLooks = if (counts) before.fold(0)(_.countedLooks + 1) else 0,
      execution.status,
      showsLife = before
        .filter(_.status == execution.status)
        .exists(before => before.showsLife || !isSilent)
    )
    lastSeen.put(execution.executionId, seen)
    seen
  }

  private def isLost(seen: Seen): Boolean = seen.countedLooks >= lostAfterLooks

  private def isGivenUp(seen: Seen): Boolean =
    seen.countedLooks == 0 && seen.silentLooks >= givenUpAfterLooks

  /** An execution that is lost gets as many looks again. */
  private def canWait(seen: Seen): Boolean =
    seen.countedLooks < 2 * lostAfterLooks && !isGivenUp(seen)

  /** The status that an execution has now, as far as its log and its signs of life tell. */
  private def currentStatus(
      execution: ExecutionRecord,
      head: Option[ExecutionLogHead],
      seen: Seen
  ): Option[CurrentStatus] = {
    val logged = for {
      entry <- head.flatMap(_.latest)
      state <- WorkflowAggregatedState.fromName(entry.status)
    } yield CurrentStatus(state, entry.timeMs)

    if (logged.exists(status => ExecutionRecorder.isEnd(status.state))) logged
    else if (isLost(seen)) Some(CurrentStatus(FAILED, lastActive(execution, head)))
    // Nobody knows until when it was active, and it can still turn out that it is.
    else if (isGivenUp(seen)) Some(CurrentStatus(FAILED, clock()))
    else if (execution.hasFailed && !seen.showsLife) None
    else logged
  }

  private def lastActive(execution: ExecutionRecord, head: Option[ExecutionLogHead]): Long =
    head
      .map(_.signOfLifeMs)
      .orElse(execution.updatedAtMs)
      .getOrElse(execution.startedAtMs)

  private def record(
      execution: ExecutionRecord,
      tables: Option[Seq[ExecutionTable]],
      change: Option[CurrentStatus]
  ): Unit = {
    // The time is from the clock of the computing unit, which may be wrong.
    val current = change.map(status =>
      status.copy(sinceMs = status.sinceMs.min(clock()).max(execution.startedAtMs))
    )
    val changed = ExecutionRecords.record(
      execution,
      tables,
      current.map(status => (maptoStatusCode(status.state).toShort, status.sinceMs))
    )
    current.filter(_ => changed).foreach { status =>
      logger.info(s"The status of ${nameOf(execution)} is ${status.state.name}.")
      tellUser(execution, status)
      clearReplaced(execution)
    }
  }

  private def tellUser(execution: ExecutionRecord, status: CurrentStatus): Unit =
    if (WorkflowEmailNotifier.shouldSendEmail(status.state)) {
      execution.email.foreach { email =>
        mailer.execute { () =>
          attempt(s"send an e-mail about ${nameOf(execution)}") {
            sendEmail(execution, email, status.state, status.sinceMs)
          }
        }
      }
    }

  /** A change of `execution` can be what was missing: that it has ended, or that it has started. */
  private def clearReplaced(execution: ExecutionRecord): Unit =
    execution.computingUnitId.foreach { computingUnitId =>
      cleaner.execute { () =>
        attempt(s"find the replaced executions of workflow ${execution.workflowId.id}") {
          ExecutionRecords.replaced(execution.workflowId, computingUnitId)
        }.foreach(_.foreach { replaced =>
          logger.info(s"Execution ${replaced.id} was replaced, so its results are deleted.")
          attempt(s"delete the results of execution ${replaced.id}")(clearResults(replaced))
        })
      }
    }

  /** What `task` comes to; None if it fails, which is only logged. */
  private def attempt[T](what: String)(task: => T): Option[T] =
    try Some(task)
    catch {
      case NonFatal(failure) =>
        logger.warn(s"Could not $what.", failure)
        None
    }

  private def nameOf(execution: ExecutionRecord): String =
    s"execution ${execution.executionId.id} of workflow ${execution.workflowId.id}"
}
