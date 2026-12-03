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

import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.Tables.{USER, WORKFLOW}
import org.apache.texera.web.ExecutionDatabaseTestSupport
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Millis, Seconds, Span}

import java.nio.file.{Files, Path}

class ReplayLogCleanUpJobSpec
    extends DatabaseFlatSpec
    with ExecutionDatabaseTestSupport
    with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(20, Millis))

  private val uid = 98324
  private val wid = 98324
  private val timeToLiveSeconds = 100
  private var vid: Int = _

  override protected def cleanup(): Unit = {
    getDSLContext.deleteFrom(WORKFLOW).where(WORKFLOW.WID.eq(wid)).execute()
    getDSLContext.deleteFrom(USER).where(USER.UID.eq(uid)).execute()
  }

  override protected def onBeforeEach(): Unit = {
    insertUser(uid, "replay_log_user", "replay.log@example.com")
    insertWorkflow(wid, "replay_log_workflow")
    vid = insertWorkflowVersion(wid).getVid
  }

  private def logFolder(): Path = {
    val folder = Files.createTempDirectory("replay-log-clean-up-spec")
    Files.createFile(folder.resolve("0.log"))
    folder
  }

  /** An execution that has had `status` for so many seconds, and has a replay log. */
  private def execution(
      status: WorkflowAggregatedState,
      forSeconds: Int,
      location: String
  ): Integer =
    insertWorkflowExecution(
      vid,
      uid,
      status = maptoStatusCode(status),
      logLocation = Some(location),
      startOffsetMillis = Some((forSeconds + 1) * 1000L),
      durationMillis = Some(1000L)
    ).getEid

  private def locationOf(eid: Integer): Option[String] =
    Option(workflowExecutionsDao.fetchOneByEid(eid).getLogLocation)

  "Old replay logs" should "be deleted, and those of executions that run or ended lately be kept" in {
    val ended = Seq(COMPLETED, FAILED, KILLED)
      .map(end => (logFolder(), end))
      .map { case (folder, end) => (folder, execution(end, 200, folder.toUri.toString)) }
    val kept = Seq(COMPLETED -> 50, RUNNING -> 200, PAUSED -> 200)
      .map { case (status, seconds) => (logFolder(), status, seconds) }
      .map {
        case (folder, status, seconds) =>
          (folder, execution(status, seconds, folder.toUri.toString))
      }

    new ReplayLogCleanUpJob(timeToLiveSeconds).runOnce()

    ended.foreach {
      case (folder, eid) =>
        Files.exists(folder) shouldBe false
        locationOf(eid) shouldBe None
    }
    kept.foreach {
      case (folder, eid) =>
        Files.exists(folder.resolve("0.log")) shouldBe true
        locationOf(eid) shouldBe Some(folder.toUri.toString)
    }
  }

  "A replay log that cannot be deleted" should "be tried again, and not keep the others" in {
    val broken =
      Seq("no-scheme/logs", "has space/logs").map(location => execution(FAILED, 200, location))
    val folder = logFolder()
    val fine = execution(COMPLETED, 200, folder.toUri.toString)

    new ReplayLogCleanUpJob(timeToLiveSeconds).runOnce()

    broken.foreach(locationOf(_) should not be empty)
    locationOf(fine) shouldBe None
    Files.exists(folder) shouldBe false
  }

  "A started job" should "look again and again until it is stopped" in {
    val job = new ReplayLogCleanUpJob(timeToLiveSeconds, intervalSeconds = 1)
    job.start()
    try {
      (1 to 2).foreach { _ =>
        val eid = execution(COMPLETED, 200, logFolder().toUri.toString)
        eventually(locationOf(eid) shouldBe None)
      }
    } finally job.stop()
  }
}
