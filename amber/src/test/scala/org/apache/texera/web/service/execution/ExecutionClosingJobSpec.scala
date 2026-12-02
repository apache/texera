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

import org.apache.texera.amber.core.storage.VFSResourceType.{CONSOLE_MESSAGES, RUNTIME_STATISTICS}
import org.apache.texera.amber.core.storage.{
  ExecutionLogEntry,
  ExecutionLogHead,
  ExecutionLogStore,
  ExecutionTable,
  VFSURIFactory
}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.Tables.{
  OPERATOR_EXECUTIONS,
  OPERATOR_PORT_EXECUTIONS,
  USER,
  USER_WAREHOUSE,
  WORKFLOW
}
import org.apache.texera.dao.jooq.generated.enums.UserWarehouseFlavorEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.WorkflowExecutions
import org.apache.texera.web.ExecutionDatabaseTestSupport
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Millis, Seconds, Span}

import java.net.URI
import java.sql.Timestamp
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import scala.jdk.CollectionConverters._

class ExecutionClosingJobSpec
    extends DatabaseFlatSpec
    with ExecutionDatabaseTestSupport
    with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(20, Millis))

  private val uid = 98320
  private val wid = 98320
  private val startedAtMs = 1796000000000L
  private var vid: Int = _

  /** The logs of executions, by their URIs, as the engine would have written them. */
  private class Logs extends ExecutionLogStore {
    private val heads = new ConcurrentHashMap[URI, ExecutionLogHead]()
    @volatile var away = false
    @volatile var readOnly = false
    val reads = new AtomicInteger()

    override def head(uri: URI): Option[ExecutionLogHead] = {
      reads.incrementAndGet()
      if (away) throw new RuntimeException("the storage is away")
      Option(heads.get(uri))
    }

    override def requireWritable(uri: URI, nowMs: Long): Unit =
      if (away || readOnly) throw new RuntimeException("the storage is away")

    def comeBack(): Unit = {
      away = false
      readOnly = false
    }

    /** The log of `eid` says that it has `status` since then, and that its engine lived after that. */
    def says(
        eid: Int,
        status: WorkflowAggregatedState,
        sinceSecond: Int,
        aliveAtSecond: Option[Int] = None
    ): Unit =
      heads.put(
        uriOf(eid),
        ExecutionLogHead(
          Some(ExecutionLogEntry(atSecond(sinceSecond), status.name)),
          atSecond(aliveAtSecond.getOrElse(sinceSecond))
        )
      )
  }

  private def uriOf(eid: Int, warehouse: Option[String] = None): URI =
    VFSURIFactory
      .createExecutionLogURI(WorkflowIdentity(wid), ExecutionIdentity(eid.toLong), warehouse)

  private def atSecond(second: Int): Long = startedAtMs + second * 1000L

  override protected def cleanup(): Unit = {
    getDSLContext.deleteFrom(WORKFLOW).where(WORKFLOW.WID.eq(wid)).execute()
    getDSLContext.deleteFrom(USER).where(USER.UID.eq(uid)).execute()
  }

  override protected def onBeforeEach(): Unit = {
    emails.clear()
    insertUser(uid, "closing_job_user", "closing.job@example.com")
    insertWorkflow(wid, "closing_job_workflow")
    vid = insertWorkflowVersion(wid).getVid
  }

  /** An execution that was created at [[startedAtMs]], as the database has it then. */
  private def execution(
      status: WorkflowAggregatedState = RUNNING,
      updatedAtSecond: Option[Int] = None,
      whid: Option[Integer] = None,
      emailLinkBase: Option[String] = None,
      cuid: Option[Int] = None
  ): Int = {
    val execution = new WorkflowExecutions
    execution.setVid(vid)
    execution.setUid(uid)
    execution.setStatus(maptoStatusCode(status).toShort)
    execution.setEnvironmentVersion("test")
    execution.setStartingTime(new Timestamp(startedAtMs))
    updatedAtSecond.foreach(second => execution.setLastUpdateTime(new Timestamp(atSecond(second))))
    whid.foreach(execution.setWhid)
    emailLinkBase.foreach(execution.setEmailLinkBase)
    cuid.foreach(id => execution.setCuid(id))
    workflowExecutionsDao.insert(execution)
    execution.getEid
  }

  private def statusOf(eid: Int): (WorkflowAggregatedState, Option[Long]) = {
    val row = workflowExecutionsDao.fetchOneByEid(eid)
    val state = Seq(UNKNOWN, READY, RUNNING, PAUSED, COMPLETED, FAILED, KILLED)
      .find(state => maptoStatusCode(state) == row.getStatus.byteValue())
      .getOrElse(fail(s"no state has the code ${row.getStatus}"))
    (state, Option(row.getLastUpdateTime).map(_.getTime))
  }

  /** The e-mails that were sent: to whom, with which link, about which status since when. */
  private val emails = new ConcurrentLinkedQueue[(String, URI, WorkflowAggregatedState, Long)]()

  private def emailsAreAbout(states: WorkflowAggregatedState*): Unit = {
    def about = emails.asScala.map(_._3).toSeq
    eventually(about shouldBe states)
    Thread.sleep(50)
    about shouldBe states
  }

  /** A job that takes an execution for lost after three looks in a row without a sign of life. */
  private def jobOn(
      logs: Logs,
      nowSecond: => Int = 1000,
      tablesOf: ExecutionRecord => Seq[ExecutionTable] = _ => Nil,
      sendEmail: (ExecutionRecord, StatusEmail, WorkflowAggregatedState, Long) => Unit =
        (_, email, state, sinceMs) => emails.add((email.address, email.linkBase, state, sinceMs)),
      clearResults: ExecutionIdentity => Unit = _ => ()
  ): ExecutionClosingJob =
    new ExecutionClosingJob(
      intervalSeconds = 60,
      lostAfterSeconds = 180,
      log = logs,
      tablesOf = tablesOf,
      sendEmail = sendEmail,
      clearResults = clearResults,
      clock = () => atSecond(nowSecond)
    )

  "The closing job" should "record each status that the log of an execution shows" in {
    val logs = new Logs
    val job = jobOn(logs)
    val eid = execution()

    Seq(READY -> 1, RUNNING -> 2, PAUSED -> 30, RUNNING -> 40, COMPLETED -> 50).foreach {
      case (status, second) =>
        logs.says(eid, status, second)
        job.runOnce()
        withClue(s"$status: ") { statusOf(eid) shouldBe ((status, Some(atSecond(second)))) }
    }
  }

  it should "record how an execution ended, and not look at it any more" in {
    val logs = new Logs
    val job = jobOn(logs)
    val ends = Seq(COMPLETED, KILLED).map(end => (end, execution()))
    ends.foreach { case (end, eid) => logs.says(eid, end, 10) }

    job.runOnce()
    ends.foreach { case (end, eid) => statusOf(eid) shouldBe ((end, Some(atSecond(10)))) }

    logs.reads.set(0)
    job.runOnce()
    logs.reads.get shouldBe 0
  }

  it should "look in the warehouse that an execution writes into" in {
    val logs = new Logs {
      override def head(uri: URI): Option[ExecutionLogHead] = {
        uri.getPath should startWith("/wh/closing-job-wh/")
        Some(ExecutionLogHead(Some(ExecutionLogEntry(atSecond(5), COMPLETED.name)), atSecond(5)))
      }
    }
    val warehouse = getDSLContext
      .insertInto(USER_WAREHOUSE)
      .set(USER_WAREHOUSE.UID, Integer.valueOf(uid))
      .set(USER_WAREHOUSE.NAME, "mine")
      .set(USER_WAREHOUSE.LAKEKEEPER_WAREHOUSE_NAME, "closing-job-wh")
      .set(USER_WAREHOUSE.LAKEKEEPER_WAREHOUSE_ID, java.util.UUID.randomUUID())
      .set(USER_WAREHOUSE.FLAVOR, UserWarehouseFlavorEnum.local)
      .returning(USER_WAREHOUSE.WHID)
      .fetchOne()
      .getWhid
    val eid = execution(whid = Some(warehouse))

    new ExecutionClosingJob(60, 180, logs, _ => Nil, warehousesEnabled = true).runOnce()
    statusOf(eid)._1 shouldBe COMPLETED
  }

  "An execution without a sign of life" should "be recorded as failed, as of the last one" in {
    val logs = new Logs
    val job = jobOn(logs)
    val eid = execution()
    logs.says(eid, RUNNING, 2, aliveAtSecond = Some(100))

    // The first look only shows where the execution stands.
    (1 to 3).foreach { _ =>
      job.runOnce()
      statusOf(eid)._1 shouldBe RUNNING
    }
    job.runOnce()
    statusOf(eid) shouldBe ((FAILED, Some(atSecond(100))))
  }

  it should "be recorded as failed when its unit never wrote a log" in {
    val job = jobOn(new Logs)
    val created = execution()
    // One from before executions had logs, whose end its unit could not record.
    val stuck = execution(status = PAUSED, updatedAtSecond = Some(70))

    (1 to 3).foreach(_ => job.runOnce())
    statusOf(created)._1 shouldBe RUNNING
    statusOf(stuck)._1 shouldBe PAUSED

    job.runOnce()
    statusOf(created) shouldBe ((FAILED, Some(startedAtMs)))
    statusOf(stuck) shouldBe ((FAILED, Some(atSecond(70))))
  }

  it should "not be taken for lost while signs of life keep coming, whatever the clocks say" in {
    val logs = new Logs
    val job = jobOn(logs)
    val eid = execution()
    // The clock of the unit stands a year behind.
    (1 to 20).foreach { look =>
      logs.says(eid, PAUSED, 2, aliveAtSecond = Some(look - 31536000))
      job.runOnce()
      job.runOnce()
    }
    statusOf(eid)._1 shouldBe PAUSED
  }

  // The catalog can still answer what is in a log when no unit can show a sign of life in it.
  private val outOfReach =
    Seq[(String, Logs => Unit)]("read" -> (_.away = true), "written" -> (_.readOnly = true))

  it should "not be taken for lost because its log cannot be read or written" in {
    outOfReach.foreach {
      case (use, take) =>
        withClue(s"cannot be $use: ") {
          val logs = new Logs
          val job = jobOn(logs)
          val eid = execution()
          logs.says(eid, RUNNING, 2)
          job.runOnce()

          take(logs)
          (1 to 20).foreach(_ => job.runOnce())
          statusOf(eid)._1 shouldBe RUNNING

          // From then on, its engine has as much time as ever.
          logs.comeBack()
          (1 to 2).foreach(_ => job.runOnce())
          statusOf(eid)._1 shouldBe RUNNING
          job.runOnce()
          statusOf(eid) shouldBe ((FAILED, Some(atSecond(2))))
        }
    }
  }

  it should "be given up, as of then, when its log stays out of reach for an hour" in {
    outOfReach.foreach {
      case (use, take) =>
        withClue(s"cannot be $use: ") {
          val logs = new Logs
          val job = jobOn(logs)
          val eid = execution()
          logs.says(eid, RUNNING, 2)
          job.runOnce()

          take(logs)
          // 60 looks are an hour, and 3 are what any execution has.
          (1 to 62).foreach(_ => job.runOnce())
          statusOf(eid)._1 shouldBe RUNNING
          job.runOnce()
          statusOf(eid) shouldBe ((FAILED, Some(atSecond(1000))))

          logs.comeBack()
          (1 to 5).foreach(_ => job.runOnce())
          statusOf(eid)._1 shouldBe FAILED
          logs.says(eid, RUNNING, 2, aliveAtSecond = Some(9000))
          job.runOnce()
          statusOf(eid)._1 shouldBe RUNNING
        }
    }
  }

  it should "be given up, too, when its log was out of reach from the start" in {
    val logs = new Logs
    logs.away = true
    val job = jobOn(logs)
    val eid = execution()
    (1 to 63).foreach(_ => job.runOnce())
    statusOf(eid)._1 shouldBe RUNNING
    job.runOnce()
    statusOf(eid)._1 shouldBe FAILED
  }

  "An execution that was taken for lost" should "go on when it shows life again" in {
    val logs = new Logs
    val job = jobOn(logs)
    val eid = execution()
    logs.says(eid, RUNNING, 2, aliveAtSecond = Some(100))
    (1 to 5).foreach(_ => job.runOnce())
    statusOf(eid)._1 shouldBe FAILED

    logs.says(eid, RUNNING, 2, aliveAtSecond = Some(500))
    job.runOnce()
    statusOf(eid) shouldBe ((RUNNING, Some(atSecond(2))))
  }

  it should "not be brought back by another Dashboard Service that is behind" in {
    val logs = new Logs
    val (ahead, behind) = (jobOn(logs), jobOn(logs))
    val eid = execution(emailLinkBase = Some("https://texera.example.com/"))
    // Both have seen it alive.
    Seq(50, 100).foreach { second =>
      logs.says(eid, RUNNING, 2, aliveAtSecond = Some(second))
      Seq(ahead, behind).foreach(_.runOnce())
    }
    (1 to 3).foreach(_ => ahead.runOnce())
    statusOf(eid)._1 shouldBe FAILED

    (1 to 5).foreach { _ =>
      Seq(behind, ahead).foreach { job =>
        job.runOnce()
        statusOf(eid)._1 shouldBe FAILED
      }
    }
    emailsAreAbout(FAILED)
  }

  it should "get the end that its log shows later" in {
    val logs = new Logs
    val job = jobOn(logs)
    val eid = execution()
    (1 to 4).foreach(_ => job.runOnce())
    statusOf(eid)._1 shouldBe FAILED

    logs.says(eid, COMPLETED, 800)
    // Also when the Dashboard Service was restarted in between.
    jobOn(logs).runOnce()
    statusOf(eid) shouldBe ((COMPLETED, Some(atSecond(800))))
  }

  it should "stay failed while it shows no life, also when the Dashboard Service was restarted" in {
    Seq(false, true).foreach { isAwayAtFirst =>
      val logs = new Logs
      val eid = execution(status = FAILED, updatedAtSecond = Some(100))
      logs.says(eid, RUNNING, 2, aliveAtSecond = Some(100))
      val job = jobOn(logs)
      logs.away = isAwayAtFirst
      (1 to 2).foreach(_ => job.runOnce())
      logs.comeBack()
      (1 to 10).foreach { _ =>
        job.runOnce()
        statusOf(eid) shouldBe ((FAILED, Some(atSecond(100))))
      }
    }
  }

  it should "be left alone after an hour" in {
    val logs = new Logs
    execution(status = FAILED, updatedAtSecond = Some(100))
    jobOn(logs, nowSecond = 100 + 3599).runOnce()
    logs.reads.get shouldBe 1
    jobOn(logs, nowSecond = 100 + 3601).runOnce()
    logs.reads.get shouldBe 1
  }

  "The end of an execution" should "not be before its start, or after now" in {
    val logs = new Logs
    val job = jobOn(logs, nowSecond = 60)
    val (early, late) = (execution(), execution())
    logs.says(early, COMPLETED, sinceSecond = -500)
    logs.says(late, COMPLETED, sinceSecond = 500)

    job.runOnce()
    statusOf(early) shouldBe ((COMPLETED, Some(startedAtMs)))
    statusOf(late) shouldBe ((COMPLETED, Some(atSecond(60))))
  }

  "A log that cannot be read" should "not keep the others from being read" in {
    val broken = execution()
    val logs = new Logs {
      override def head(uri: URI): Option[ExecutionLogHead] =
        if (uri == uriOf(broken)) throw new RuntimeException("broken") else super.head(uri)
    }
    val others = (1 to 30).map(_ => execution())
    others.foreach(logs.says(_, COMPLETED, 5))

    jobOn(logs).runOnce()
    statusOf(broken)._1 shouldBe RUNNING
    others.map(statusOf(_)._1).distinct shouldBe Seq(COMPLETED)
  }

  private val console = ExecutionTable(CONSOLE_MESSAGES, "udf", URI.create("vfs:///console"), 1, 70)

  private def consoleSizeOf(eid: Int): Option[Long] =
    Option(
      getDSLContext
        .select(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_SIZE)
        .from(OPERATOR_EXECUTIONS)
        .where(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid))
        .fetchOne(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_SIZE)
    ).map(_.longValue)

  "The tables of an execution" should "be recorded when its engine has written since the last look" in {
    val logs = new Logs
    var looks = 0
    val eid = execution()
    val job = jobOn(
      logs,
      tablesOf = record => {
        record.executionId shouldBe ExecutionIdentity(eid.toLong)
        looks += 1
        Seq(console.copy(bytes = looks * 10L))
      }
    )
    job.runOnce()
    consoleSizeOf(eid) shouldBe None // The engine has not started yet.

    logs.says(eid, RUNNING, 1)
    (1 to 2).foreach(_ => job.runOnce())
    consoleSizeOf(eid) shouldBe Some(10)

    logs.says(eid, RUNNING, 1, aliveAtSecond = Some(31))
    (1 to 2).foreach(_ => job.runOnce())
    consoleSizeOf(eid) shouldBe Some(20)

    logs.says(eid, COMPLETED, 40)
    (1 to 2).foreach(_ => job.runOnce())
    consoleSizeOf(eid) shouldBe Some(30)
  }

  it should "be recorded by the time the database shows the end" in {
    val logs = new Logs
    val eid = execution()
    logs.says(eid, COMPLETED, 40)
    var statusThen: WorkflowAggregatedState = UNKNOWN
    jobOn(logs, tablesOf = _ => { statusThen = statusOf(eid)._1; Nil }).runOnce()
    statusThen shouldBe RUNNING
    statusOf(eid)._1 shouldBe COMPLETED
  }

  it should "be recorded, too, when the execution has lost its unit" in {
    val logs = new Logs
    val eid = execution()
    logs.says(eid, RUNNING, 1)
    var looks = 0
    val job = jobOn(logs, tablesOf = _ => { looks += 1; Nil })
    (1 to 4).foreach(_ => job.runOnce())
    statusOf(eid)._1 shouldBe FAILED
    looks shouldBe 2
  }

  it should "be waited for at the end, since nobody looks at them later" in {
    // It completes, or it is lost, as the third look in a row without a sign of life shows.
    Seq(COMPLETED -> 40, FAILED -> 30).foreach {
      case (end, endSecond) =>
        val logs = new Logs
        val eid = execution()
        var canBeRead = false
        val job = jobOn(
          logs,
          tablesOf = _ => if (canBeRead) Seq(console) else throw new RuntimeException("no tables")
        )

        // Nobody waits for them before that.
        logs.says(eid, PAUSED, 30)
        job.runOnce()
        statusOf(eid)._1 shouldBe PAUSED

        if (end == COMPLETED) logs.says(eid, COMPLETED, endSecond)
        (1 to 5).foreach { _ =>
          job.runOnce()
          statusOf(eid)._1 shouldBe PAUSED
        }
        canBeRead = true
        job.runOnce()
        statusOf(eid) shouldBe ((end, Some(atSecond(endSecond))))
        consoleSizeOf(eid) shouldBe Some(70)
    }
  }

  it should "not hold up the end for ever when they cannot be read, or not be recorded" in {
    val tooLongForTheDatabase = console.copy(owner = "x" * 101)
    Seq[() => Seq[ExecutionTable]](
      () => throw new RuntimeException("no tables"),
      () => Seq(tooLongForTheDatabase)
    ).foreach { tables =>
      val logs = new Logs
      val eid = execution()
      val job = jobOn(logs, tablesOf = _ => tables())
      logs.says(eid, PAUSED, 30)
      job.runOnce()
      statusOf(eid)._1 shouldBe PAUSED

      logs.says(eid, COMPLETED, 40)
      (1 to 6).foreach { _ =>
        job.runOnce()
        statusOf(eid)._1 shouldBe PAUSED
      }
      job.runOnce()
      statusOf(eid) shouldBe ((COMPLETED, Some(atSecond(40))))
    }
  }

  "An e-mail" should "be sent for each status that the user is told about, to one who asked for it" in {
    val logs = new Logs
    val job = jobOn(logs)
    val asked = execution(emailLinkBase = Some("https://texera.example.com/"))
    val didNotAsk = execution()

    Seq(READY -> 1, RUNNING -> 2, PAUSED -> 3, RUNNING -> 4, FAILED -> 5).foreach {
      case (status, second) =>
        Seq(asked, didNotAsk).foreach(logs.says(_, status, second))
        job.runOnce()
        job.runOnce()
    }
    val to = ("closing.job@example.com", URI.create("https://texera.example.com/"))
    eventually {
      emails.asScala.toList shouldBe
        List((to._1, to._2, PAUSED, atSecond(3)), (to._1, to._2, FAILED, atSecond(5)))
    }
  }

  it should "be sent once, however many Dashboard Services look at the execution" in {
    val logs = new Logs
    val jobs = (1 to 6).map(_ => jobOn(logs))
    val eid = execution(emailLinkBase = Some("https://texera.example.com/"))
    logs.says(eid, COMPLETED, 5)

    jobs.map(job => new Thread(() => job.runOnce())).tapEach(_.start()).foreach(_.join())
    emailsAreAbout(COMPLETED)
  }

  it should "still be sent when the job is stopped" in {
    val logs = new Logs
    val job = jobOn(
      logs,
      sendEmail = (_, email, state, sinceMs) => {
        Thread.sleep(50)
        emails.add((email.address, email.linkBase, state, sinceMs))
      }
    )
    (1 to 3).foreach { _ =>
      logs.says(execution(emailLinkBase = Some("https://texera.example.com/")), COMPLETED, 5)
    }
    job.runOnce()
    job.stop()
    emails should have size 3
  }

  it should "not hold up the statuses when it cannot be sent" in {
    val logs = new Logs
    val mailServerAnswers = new CountDownLatch(1)
    val job = jobOn(
      logs,
      sendEmail = (_, _, _, _) => {
        mailServerAnswers.await(30, TimeUnit.SECONDS)
        throw new RuntimeException("no mail server")
      }
    )
    val eids = (1 to 3).map(_ => execution(emailLinkBase = Some("https://texera.example.com/")))
    eids.foreach(logs.says(_, COMPLETED, 5))
    job.runOnce()
    eids.map(statusOf(_)._1).distinct shouldBe Seq(COMPLETED)
    mailServerAnswers.countDown()
  }

  private def executionWithResult(cuid: Int, status: WorkflowAggregatedState): Int = {
    val eid = execution(status, cuid = Some(cuid))
    ExecutionRecords.recordTables(
      ExecutionIdentity(eid.toLong),
      Seq(console)
    )
    eid
  }

  /** Records that a computing unit has started `eid`. */
  private def start(eid: Int): Unit =
    ExecutionRecords.recordTables(
      ExecutionIdentity(eid.toLong),
      Seq(ExecutionTable(RUNTIME_STATISTICS, "", URI.create("vfs:///statistics"), 1, 0))
    )

  "The results of an execution" should "be deleted when another one has replaced it, whoever ends first" in {
    val logs = new Logs
    val cleared = new ConcurrentLinkedQueue[Int]()
    val job = jobOn(
      logs,
      clearResults = replaced => {
        cleared.add(replaced.id.toInt)
        WorkflowExecutionsResource.deleteConsoleMessageAndExecutionResultUris(replaced)
      }
    )
    val unit: Int = insertComputingUnit(uid, "unit").getCuid
    def clearedAre(eids: Int*): Unit = {
      eventually(cleared.asScala.toSeq shouldBe eids)
      Thread.sleep(50)
      cleared.asScala.toSeq shouldBe eids
    }

    val (first, second) = (executionWithResult(unit, COMPLETED), executionWithResult(unit, READY))
    logs.says(second, READY, 1)
    job.runOnce()
    clearedAre() // The second has not started yet, and may not.

    start(second)
    logs.says(second, RUNNING, 1)
    job.runOnce()
    clearedAre(first)

    // The third one replaces the second one while that still goes on, and ends before it.
    val third = executionWithResult(unit, READY)
    start(third)
    logs.says(third, COMPLETED, 2)
    job.runOnce()
    clearedAre(first)
    logs.says(second, KILLED, 2)
    job.runOnce()
    clearedAre(first, second)

    // The end of the fourth and that of the fifth are seen at once.
    val (fourth, fifth) = (executionWithResult(unit, RUNNING), executionWithResult(unit, READY))
    Seq(fourth, fifth).foreach(start)
    logs.says(fourth, KILLED, 3)
    logs.says(fifth, COMPLETED, 4)
    job.runOnce()
    eventually(cleared.asScala.toSet shouldBe Set(first, second, third, fourth))
  }

  it should "be deleted, too, when those of another execution cannot be" in {
    val logs = new Logs
    val tried = new ConcurrentLinkedQueue[Int]()
    val job = jobOn(
      logs,
      clearResults = replaced => {
        tried.add(replaced.id.toInt)
        throw new RuntimeException("no storage")
      }
    )
    val unit: Int = insertComputingUnit(uid, "unit").getCuid
    val replaced = Seq(FAILED, COMPLETED).map(executionWithResult(unit, _))
    val last = executionWithResult(unit, RUNNING)
    start(last)

    logs.says(last, PAUSED, 1)
    job.runOnce()
    eventually(tried.asScala.toSeq should contain theSameElementsAs replaced)

    // What could not be deleted is tried again.
    logs.says(last, COMPLETED, 2)
    job.runOnce()
    eventually(tried.asScala.toSeq should contain theSameElementsAs replaced ++ replaced)
  }

  it should "be deleted, but not its statistics" in {
    // One has its tables in its namespace, and the other where they were before there were any. Only
    // its records say where that is.
    Seq(
      new ExecutionTablesFixture(wid, execution(COMPLETED)).create(),
      new ExecutionTablesFixture(wid, execution(COMPLETED)).createShared()
    ).foreach { tables =>
      try {
        tables.kinds shouldBe tables.uris.keySet
        ExecutionStorage.clearResults(ExecutionIdentity(tables.eid.toLong))

        tables.kinds shouldBe Set(RUNTIME_STATISTICS)
        Seq(
          OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID,
          OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID
        ).foreach(id => getDSLContext.fetchCount(id.getTable, id.eq(tables.eid)) shouldBe 0)
        workflowExecutionsDao.fetchOneByEid(tables.eid).getRuntimeStatsUri should not be empty
      } finally tables.cleanUp()
    }
  }

  "A started job" should "run until it is stopped" in {
    val logs = new Logs
    val eid = execution()
    logs.says(eid, RUNNING, 1)
    val job = new ExecutionClosingJob(
      intervalSeconds = 1,
      lostAfterSeconds = 180,
      log = logs,
      clock = () => atSecond(1000)
    )
    job.start()
    try {
      eventually(statusOf(eid) shouldBe ((RUNNING, Some(atSecond(1)))))
      logs.says(eid, COMPLETED, 2)
      eventually(statusOf(eid)._1 shouldBe COMPLETED)
    } finally job.stop()
  }

  "The settings" should "leave a computing unit enough time to show a sign of life" in {
    an[IllegalArgumentException] should be thrownBy new ExecutionClosingJob(0, 180)
    an[IllegalArgumentException] should be thrownBy new ExecutionClosingJob(10, 60)
    noException should be thrownBy new ExecutionClosingJob()
  }
}
