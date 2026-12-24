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

package org.apache.texera.service.resource

import org.apache.texera.auth.SessionUser
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.Tables.{
  USER => USER_TABLE,
  WORKFLOW,
  WORKFLOW_COMPUTING_UNIT,
  WORKFLOW_EXECUTIONS,
  WORKFLOW_VERSION
}
import org.apache.texera.dao.jooq.generated.enums.{
  WorkflowComputingUnitTerminationReasonEnum,
  WorkflowComputingUnitTypeEnum
}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  UserDao,
  WorkflowComputingUnitDao,
  WorkflowDao,
  WorkflowExecutionsDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  Workflow,
  WorkflowComputingUnit,
  WorkflowExecutions,
  WorkflowVersion
}
import org.apache.texera.service.resource.ComputingUnitManagingResource.StoppedComputingUnitInfo
import org.apache.texera.service.resource.ComputingUnitManagingResourceSpec.{
  moveStopTimeLast,
  testUser
}
import org.apache.texera.service.util.{ContainerStatusSnapshot, KubernetesClient, PodStatusSnapshot}
import org.mockito.ArgumentMatchers.anyInt
import org.mockito.Mockito.{doThrow, mock, never, verify, verifyNoInteractions, when}
import java.sql.Timestamp
import java.util.UUID
import java.util.concurrent.TimeUnit

class ComputingUnitIdleCleanupSpec extends DatabaseFlatSpec(cleanupAfterEach = true) {

  private val testUserId = 810000 + scala.util.Random.nextInt(10000)
  private val testWorkflowId = 820000 + scala.util.Random.nextInt(10000)
  private val now = new Timestamp(TimeUnit.DAYS.toMillis(20))
  private val idleTimeoutMinutes = 60L
  private val gpuIdleTimeoutMinutes = 5L

  private var userDao: UserDao = _
  private var workflowDao: WorkflowDao = _
  private var workflowVersionDao: WorkflowVersionDao = _
  private var workflowComputingUnitDao: WorkflowComputingUnitDao = _
  private var workflowExecutionsDao: WorkflowExecutionsDao = _
  private var testVersion: WorkflowVersion = _

  override protected def onBeforeEach(): Unit = {
    userDao = new UserDao(getDSLContext.configuration())
    workflowDao = new WorkflowDao(getDSLContext.configuration())
    workflowVersionDao = new WorkflowVersionDao(getDSLContext.configuration())
    workflowComputingUnitDao = new WorkflowComputingUnitDao(getDSLContext.configuration())
    workflowExecutionsDao = new WorkflowExecutionsDao(getDSLContext.configuration())

    userDao.insert(
      testUser(
        "idle-cu-owner",
        s"idle-cu-${UUID.randomUUID()}@example.com",
        role = null,
        uid = testUserId
      )
    )

    val workflow = new Workflow
    workflow.setWid(testWorkflowId)
    workflow.setName("idle-cu-workflow")
    workflow.setContent("{}")
    workflow.setCreationTime(new Timestamp(now.getTime - TimeUnit.DAYS.toMillis(2)))
    workflow.setLastModifiedTime(new Timestamp(now.getTime - TimeUnit.DAYS.toMillis(2)))
    workflowDao.insert(workflow)

    testVersion = new WorkflowVersion
    testVersion.setWid(testWorkflowId)
    testVersion.setContent("{}")
    testVersion.setCreationTime(new Timestamp(now.getTime - TimeUnit.DAYS.toMillis(2)))
    workflowVersionDao.insert(testVersion)
  }

  override protected def cleanup(): Unit = {
    getDSLContext
      .deleteFrom(WORKFLOW_EXECUTIONS)
      .where(WORKFLOW_EXECUTIONS.UID.eq(testUserId))
      .execute()
    getDSLContext
      .deleteFrom(WORKFLOW_COMPUTING_UNIT)
      .where(WORKFLOW_COMPUTING_UNIT.UID.eq(testUserId))
      .execute()
    getDSLContext
      .deleteFrom(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(testWorkflowId))
      .execute()
    getDSLContext.deleteFrom(WORKFLOW).where(WORKFLOW.WID.eq(testWorkflowId)).execute()
    getDSLContext.deleteFrom(USER_TABLE).where(USER_TABLE.UID.eq(testUserId)).execute()
  }

  private def timestampMinutesBefore(minutes: Long): Timestamp =
    new Timestamp(now.getTime - TimeUnit.MINUTES.toMillis(minutes))

  private def insertComputingUnit(
      name: String,
      unitType: WorkflowComputingUnitTypeEnum = WorkflowComputingUnitTypeEnum.kubernetes,
      creationMinutesBefore: Long = 120,
      terminated: Boolean = false,
      resource: String = "{}"
  ): WorkflowComputingUnit = {
    val unit = new WorkflowComputingUnit
    unit.setUid(testUserId)
    unit.setName(name)
    unit.setCreationTime(timestampMinutesBefore(creationMinutesBefore))
    unit.setType(unitType)
    unit.setUri("kubernetes://test")
    unit.setResource(resource)
    if (terminated) {
      unit.setTerminateTime(timestampMinutesBefore(10))
      unit.setTerminationReason(WorkflowComputingUnitTerminationReasonEnum.USER_REQUESTED)
    }
    workflowComputingUnitDao.insert(unit)
    unit
  }

  private def insertExecution(
      unit: WorkflowComputingUnit,
      status: Short,
      startingMinutesBefore: Long,
      lastUpdateMinutesBefore: Option[Long] = None
  ): Unit = {
    val execution = new WorkflowExecutions
    execution.setVid(testVersion.getVid)
    execution.setUid(testUserId)
    execution.setCuid(unit.getCuid)
    execution.setStatus(status)
    execution.setStartingTime(timestampMinutesBefore(startingMinutesBefore))
    lastUpdateMinutesBefore.foreach(minutes =>
      execution.setLastUpdateTime(timestampMinutesBefore(minutes))
    )
    execution.setBookmarked(false)
    execution.setName("execution-" + UUID.randomUUID().toString.substring(0, 8))
    execution.setEnvironmentVersion("test-env")
    workflowExecutionsDao.insert(execution)
  }

  private def sessionUser(
      uid: Integer = testUserId,
      name: String = "idle-cu-owner"
  ): SessionUser =
    new SessionUser(testUser(name, email = null, role = null, uid = uid))

  // The sweep drives the Kubernetes client through the same by-name seam ComputingUnitHelpers
  // uses, so a stub stands in for the production singleton.
  private def stubKubernetesClient(
      pods: (WorkflowComputingUnit, PodStatusSnapshot)*
  ): KubernetesClient = {
    val k8s = mock(classOf[KubernetesClient])
    when(k8s.getAllPodStatusSnapshots).thenReturn(pods.map {
      case (unit, pod) => KubernetesClient.generatePodName(unit.getCuid) -> pod
    }.toMap)
    k8s
  }

  private def runningPod(startedMinutesBefore: Long): PodStatusSnapshot =
    PodStatusSnapshot.empty.copy(
      phase = Some("Running"),
      containers = Seq(
        ContainerStatusSnapshot(
          waitingReason = None,
          lastTerminatedReason = None,
          restartCount = 0,
          runningSince = Some(timestampMinutesBefore(startedMinutesBefore).toInstant)
        )
      )
    )

  private def stopIdleUnits(
      k8s: => KubernetesClient,
      gpuTimeout: Long = gpuIdleTimeoutMinutes
  ): List[StoppedComputingUnitInfo] =
    ComputingUnitManagingResource.stopIdleKubernetesComputingUnits(
      idleTimeoutMinutes,
      gpuTimeout,
      now,
      k8s
    )

  private def stopTimeOf(unit: WorkflowComputingUnit): Timestamp =
    workflowComputingUnitDao.fetchOneByCuid(unit.getCuid).getStopTime

  "stopIdleKubernetesComputingUnits" should "stop only inactive Kubernetes computing units past the timeout" in {
    val stale = insertComputingUnit("stale")
    val active = insertComputingUnit("active")
    val recent = insertComputingUnit("recent")
    val local = insertComputingUnit("local", WorkflowComputingUnitTypeEnum.local)
    val alreadyTerminated = insertComputingUnit("already-terminated", terminated = true)

    insertExecution(active, status = 1, startingMinutesBefore = 180)
    insertExecution(
      recent,
      status = 3,
      startingMinutesBefore = 180,
      lastUpdateMinutesBefore = Some(5)
    )
    insertExecution(local, status = 3, startingMinutesBefore = 180)

    val k8s = stubKubernetesClient()
    val stopped = stopIdleUnits(k8s)

    stopped.map(_.cuid) shouldBe List(stale.getCuid)
    stopped.head.username shouldBe Some("idle-cu-owner")
    verify(k8s).deletePod(stale.getCuid)
    verify(k8s, never()).deletePod(active.getCuid)
    verify(k8s, never()).deletePod(recent.getCuid)
    verify(k8s, never()).deletePod(local.getCuid)

    stopTimeOf(stale) shouldBe now
    // Stopped, not terminated: the owner can start it again.
    workflowComputingUnitDao.fetchOneByCuid(stale.getCuid).getTerminateTime shouldBe null
    Seq(active, recent, local, alreadyTerminated).foreach(stopTimeOf(_) shouldBe null)
    workflowComputingUnitDao.fetchOneByCuid(alreadyTerminated.getCuid).getTerminationReason shouldBe
      WorkflowComputingUnitTerminationReasonEnum.USER_REQUESTED
  }

  it should "never touch the cluster when no unit is idle" in {
    val active = insertComputingUnit("active-only")
    insertExecution(active, status = 1, startingMinutesBefore = 180)
    val k8s = stubKubernetesClient()

    stopIdleUnits(k8s) shouldBe empty

    verifyNoInteractions(k8s)
  }

  it should "roll the stop back and keep stopping other units when one pod deletion fails" in {
    val failing = insertComputingUnit("stale-delete-fails")
    val successful = insertComputingUnit("stale-delete-succeeds")
    val k8s = stubKubernetesClient()
    doThrow(new RuntimeException("pod deletion failed")).when(k8s).deletePod(failing.getCuid)

    val stopped = stopIdleUnits(k8s)

    stopped.map(_.cuid) shouldBe List(successful.getCuid)
    // The stamp is written before the pod is deleted, so the failed delete rolls it back and the
    // unit is retried on the next sweep rather than being left as a live pod marked stopped.
    stopTimeOf(failing) shouldBe null
    stopTimeOf(successful) shouldBe now
  }

  it should "mark an idle unit stopped even when its pod is already gone" in {
    // Deleting an absent pod is a no-op in the Kubernetes API, so the sweep issues the delete
    // unconditionally rather than paying a second round trip to ask whether the pod exists.
    val stale = insertComputingUnit("stale-missing-pod")
    val k8s = stubKubernetesClient()

    val stopped = stopIdleUnits(k8s)

    stopped.map(_.cuid) shouldBe List(stale.getCuid)
    verify(k8s).deletePod(stale.getCuid)
    stopTimeOf(stale) shouldBe now
  }

  it should "keep units whose latest execution is in any non-terminal state running" in {
    // 0/1/2 are UNINITIALIZED-or-READY, RUNNING and PAUSED; -1 is what maptoStatusCode collapses
    // PAUSING, RESUMING, UNKNOWN and TERMINATED to. None of them may be read as idle.
    val units = Seq[Short](0, 1, 2, -1).map { status =>
      val unit = insertComputingUnit(s"active-status-$status")
      insertExecution(unit, status = status, startingMinutesBefore = 180)
      unit
    }
    val k8s = stubKubernetesClient()

    stopIdleUnits(k8s) shouldBe empty

    verify(k8s, never()).deletePod(anyInt())
    units.foreach(stopTimeOf(_) shouldBe null)
  }

  it should "stop a unit whose latest execution finished past the timeout" in {
    // 3/4/5 are COMPLETED, FAILED and KILLED -- the terminal codes, so the unit counts as idle.
    Seq[Short](3, 4, 5).foreach { status =>
      val stale = insertComputingUnit(s"stale-status-$status")
      insertExecution(
        stale,
        status = status,
        startingMinutesBefore = 180,
        lastUpdateMinutesBefore = Some(90)
      )
      val k8s = stubKubernetesClient()

      val stopped = stopIdleUnits(k8s)

      stopped.map(_.cuid) shouldBe List(stale.getCuid)
      verify(k8s).deletePod(stale.getCuid)
      stopTimeOf(stale) shouldBe now
    }
  }

  it should "omit an empty owner name from stopped unit info" in {
    val user = userDao.fetchOneByUid(testUserId)
    user.setName("")
    userDao.update(user)
    insertComputingUnit("stale-empty-owner")

    val stopped = stopIdleUnits(stubKubernetesClient())

    stopped should have size 1
    stopped.head.username shouldBe None
  }

  it should "stop a unit that holds a GPU after the shorter GPU timeout" in {
    def unitWithGpus(name: String, gpuLimit: String, creationMinutesBefore: Long) =
      insertComputingUnit(
        name,
        creationMinutesBefore = creationMinutesBefore,
        resource = s"""{"gpuLimit":"$gpuLimit"}"""
      )
    val gpu = unitWithGpus("gpu", "1", creationMinutesBefore = 10)
    val recentGpu = unitWithGpus("recent-gpu", "1", creationMinutesBefore = 4)
    val cpu = unitWithGpus("cpu", "0", creationMinutesBefore = 10)

    stopIdleUnits(stubKubernetesClient()).map(_.cuid) shouldBe List(gpu.getCuid)

    Seq(recentGpu, cpu).foreach(stopTimeOf(_) shouldBe null)
  }

  it should "stop no unit that holds a GPU when the GPU timeout is not positive" in {
    val gpu = insertComputingUnit("gpu", resource = """{"gpuLimit":"1"}""")

    Seq(0L, -1L).foreach { gpuTimeout =>
      val cpu = insertComputingUnit(s"cpu-$gpuTimeout")
      stopIdleUnits(stubKubernetesClient(), gpuTimeout).map(_.cuid) shouldBe List(cpu.getCuid)
    }

    stopTimeOf(gpu) shouldBe null
  }

  it should "not count the time a unit was stopped or starting as idle" in {
    // Every unit last ran three hours ago, so only its pod tells how long it has been idle.
    def unitThatRanLongAgo(name: String, resource: String = "{}"): WorkflowComputingUnit = {
      val unit = insertComputingUnit(name, creationMinutesBefore = 240, resource = resource)
      insertExecution(unit, 3, startingMinutesBefore = 180, lastUpdateMinutesBefore = Some(180))
      unit
    }
    val idle = unitThatRanLongAgo("idle")
    val justStarted = unitThatRanLongAgo("just-started")
    // Its GPU timeout is only five minutes.
    val stillStarting = unitThatRanLongAgo("still-starting", """{"gpuLimit":"1"}""")
    val stuckStarting = unitThatRanLongAgo("stuck-starting")
    val failed = unitThatRanLongAgo("failed")
    def pendingPod(createdMinutesBefore: Long) =
      PodStatusSnapshot.empty.copy(
        phase = Some("Pending"),
        createdAt = Some(timestampMinutesBefore(createdMinutesBefore).toInstant)
      )
    val k8s = stubKubernetesClient(
      idle -> runningPod(startedMinutesBefore = 61),
      justStarted -> runningPod(startedMinutesBefore = 59),
      stillStarting -> pendingPod(createdMinutesBefore = 59),
      stuckStarting -> pendingPod(createdMinutesBefore = 61),
      failed -> PodStatusSnapshot.empty.copy(phase = Some("Failed"))
    )

    stopIdleUnits(k8s).map(_.cuid) should contain theSameElementsAs Seq(
      idle.getCuid,
      stuckStarting.getCuid,
      failed.getCuid
    )

    Seq(justStarted, stillStarting).foreach(stopTimeOf(_) shouldBe null)
  }

  // The engine takes a while to boot, and the run that started the unit waits for it.
  it should "give a unit five minutes to receive its first run after it started" in {
    def gpuUnit(name: String, lastRunMinutesBefore: Long): WorkflowComputingUnit = {
      val unit =
        insertComputingUnit(name, creationMinutesBefore = 240, resource = """{"gpuLimit":"1"}""")
      // Only a new run counts, not an update of an old one.
      insertExecution(unit, 3, lastRunMinutesBefore, lastUpdateMinutesBefore = Some(2))
      unit
    }
    val waitingForRun = gpuUnit("waiting-for-run", lastRunMinutesBefore = 180)
    val neverUsed = gpuUnit("never-used", lastRunMinutesBefore = 180)
    val doneWithRun = gpuUnit("done-with-run", lastRunMinutesBefore = 2)
    // Kubernetes cuts the pod's start time to seconds, so it can be before the unit's creation.
    val newUnit =
      insertComputingUnit("new-unit", creationMinutesBefore = 3, resource = """{"gpuLimit":"1"}""")
    val k8s = stubKubernetesClient(
      waitingForRun -> runningPod(startedMinutesBefore = 4),
      neverUsed -> runningPod(startedMinutesBefore = 6),
      doneWithRun -> runningPod(startedMinutesBefore = 4),
      newUnit -> runningPod(startedMinutesBefore = 4)
    )

    val stopped = stopIdleUnits(k8s, gpuTimeout = 1)

    stopped.map(_.cuid) should contain theSameElementsAs Seq(neverUsed.getCuid, doneWithRun.getCuid)
    Seq(waitingForRun, newUnit).foreach(stopTimeOf(_) shouldBe null)
  }

  it should "stop idle units in a database that was migrated to have stop_time" in {
    moveStopTimeLast(getDSLContext)
    val idle = insertComputingUnit("idle")

    stopIdleUnits(stubKubernetesClient()).map(_.cuid) shouldBe List(idle.getCuid)

    stopTimeOf(idle) shouldBe now
  }

  it should "skip a unit that is already stopped" in {
    val unit = insertComputingUnit("already-stopped")
    unit.setStopTime(timestampMinutesBefore(90))
    workflowComputingUnitDao.update(unit)
    val k8s = stubKubernetesClient()

    stopIdleUnits(k8s) shouldBe empty

    verifyNoInteractions(k8s)
    stopTimeOf(unit) shouldBe timestampMinutesBefore(90)
  }

  // The sweep reads every candidate before stopping any of them, so the window between the scan
  // and a given unit's UPDATE is as wide as the whole sweep. These drive the two steps separately
  // and mutate the DB in between, which is what that window looks like from the unit's side.
  private def scanCandidate(unit: WorkflowComputingUnit) = {
    val cutoff = timestampMinutesBefore(idleTimeoutMinutes)
    val candidate = ComputingUnitManagingResource
      .idleKubernetesComputingUnitCandidates(cutoff)
      .find(_.unit.getCuid == unit.getCuid)
    candidate should not be empty
    (candidate.get, cutoff)
  }

  "the stopping update" should "leave a unit alone when a run starts after the scan" in {
    val unit = insertComputingUnit("raced-run-started")
    val (candidate, cutoff) = scanCandidate(unit)

    // The user starts a workflow on the unit after the scan listed it as idle.
    insertExecution(unit, status = 1, startingMinutesBefore = 0)

    val k8s = stubKubernetesClient()
    ComputingUnitManagingResource.stopIdleKubernetesComputingUnitCandidate(
      candidate,
      cutoff,
      now,
      k8s
    ) shouldBe None

    verifyNoInteractions(k8s)
    stopTimeOf(unit) shouldBe null
  }

  it should "leave a unit alone when an execution finished after the scan" in {
    // Terminal status, so the status half of the guard does not fire -- only the activity
    // timestamps place the execution at or after the cutoff.
    val unit = insertComputingUnit("raced-run-finished")
    val (candidate, cutoff) = scanCandidate(unit)

    insertExecution(
      unit,
      status = 3,
      startingMinutesBefore = 1,
      lastUpdateMinutesBefore = Some(1)
    )

    val k8s = stubKubernetesClient()
    ComputingUnitManagingResource.stopIdleKubernetesComputingUnitCandidate(
      candidate,
      cutoff,
      now,
      k8s
    ) shouldBe None

    verifyNoInteractions(k8s)
    stopTimeOf(unit) shouldBe null
  }

  it should "leave a unit alone when it was terminated after the scan" in {
    val unit = insertComputingUnit("raced-user-terminated")
    val (candidate, cutoff) = scanCandidate(unit)

    // What the guard reads is the row, and this is the row a user termination leaves behind.
    val terminatedByUser = workflowComputingUnitDao.fetchOneByCuid(unit.getCuid)
    terminatedByUser.setTerminateTime(timestampMinutesBefore(1))
    terminatedByUser.setTerminationReason(
      WorkflowComputingUnitTerminationReasonEnum.USER_REQUESTED
    )
    workflowComputingUnitDao.update(terminatedByUser)

    val k8s = stubKubernetesClient()
    ComputingUnitManagingResource.stopIdleKubernetesComputingUnitCandidate(
      candidate,
      cutoff,
      now,
      k8s
    ) shouldBe None

    verifyNoInteractions(k8s)
    stopTimeOf(unit) shouldBe null
  }

  it should "stop the unit when nothing changed since the scan" in {
    val unit = insertComputingUnit("unraced")
    val (candidate, cutoff) = scanCandidate(unit)
    // A stale execution, still entirely before the cutoff, must not trip the guard.
    insertExecution(
      unit,
      status = 3,
      startingMinutesBefore = 180,
      lastUpdateMinutesBefore = Some(90)
    )

    val k8s = stubKubernetesClient()
    ComputingUnitManagingResource
      .stopIdleKubernetesComputingUnitCandidate(candidate, cutoff, now, k8s)
      .map(_.cuid) shouldBe Some(unit.getCuid)

    verify(k8s).deletePod(unit.getCuid)
    stopTimeOf(unit) shouldBe now
  }

  "terminateComputingUnit" should "mark manual termination as user requested" in {
    val local = insertComputingUnit("manual-local", WorkflowComputingUnitTypeEnum.local)

    val response =
      new ComputingUnitManagingResource().terminateComputingUnit(local.getCuid, sessionUser())

    response.getStatus shouldBe 200
    val terminated = workflowComputingUnitDao.fetchOneByCuid(local.getCuid)
    terminated.getTerminateTime should not be null
    terminated.getTerminationReason shouldBe WorkflowComputingUnitTerminationReasonEnum.USER_REQUESTED
  }

  it should "reject manual termination from a non-owner" in {
    val local = insertComputingUnit("manual-local-non-owner", WorkflowComputingUnitTypeEnum.local)

    val response = new ComputingUnitManagingResource().terminateComputingUnit(
      local.getCuid,
      sessionUser(uid = testUserId + 1)
    )

    response.getStatus shouldBe 400
    workflowComputingUnitDao.fetchOneByCuid(local.getCuid).getTerminateTime shouldBe null
  }

  "lastComputingUnitActivityTime" should "prefer the latest execution timestamp over creation time" in {
    val unit = new WorkflowComputingUnit
    unit.setCreationTime(timestampMinutesBefore(120))

    ComputingUnitManagingResource.lastComputingUnitActivityTime(
      unit,
      latestUpdateTime = Some(timestampMinutesBefore(10)),
      latestStartTime = Some(timestampMinutesBefore(30))
    ) shouldBe timestampMinutesBefore(10)
  }

  it should "fall back to start time and then creation time" in {
    val unit = new WorkflowComputingUnit
    unit.setCreationTime(timestampMinutesBefore(120))

    ComputingUnitManagingResource.lastComputingUnitActivityTime(
      unit,
      latestUpdateTime = None,
      latestStartTime = Some(timestampMinutesBefore(30))
    ) shouldBe timestampMinutesBefore(30)

    ComputingUnitManagingResource.lastComputingUnitActivityTime(
      unit,
      latestUpdateTime = None,
      latestStartTime = None
    ) shouldBe timestampMinutesBefore(120)
  }

  "shouldStopIdleComputingUnit" should "require both no active execution and activity before cutoff" in {
    val cutoff = timestampMinutesBefore(60)

    ComputingUnitManagingResource.shouldStopIdleComputingUnit(
      hasActiveExecution = false,
      lastExecutionTime = timestampMinutesBefore(61),
      cutoff = cutoff
    ) shouldBe true
    ComputingUnitManagingResource.shouldStopIdleComputingUnit(
      hasActiveExecution = true,
      lastExecutionTime = timestampMinutesBefore(61),
      cutoff = cutoff
    ) shouldBe false
    ComputingUnitManagingResource.shouldStopIdleComputingUnit(
      hasActiveExecution = false,
      lastExecutionTime = timestampMinutesBefore(60),
      cutoff = cutoff
    ) shouldBe false
  }
}
