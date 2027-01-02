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

package org.apache.texera.service.util

import io.fabric8.kubernetes.api.model.{Pod, PodBuilder}
import io.fabric8.kubernetes.client.KubernetesClientException
import jakarta.ws.rs.NotFoundException
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.enums.{
  PrivilegeEnum,
  WorkflowComputingUnitTerminationReasonEnum,
  WorkflowComputingUnitTypeEnum
}
import org.apache.texera.dao.jooq.generated.tables.daos.{UserDao, WorkflowComputingUnitDao}
import org.apache.texera.dao.jooq.generated.tables.pojos.WorkflowComputingUnit
import org.apache.texera.service.resource.ComputingUnitManagingResource.WorkflowComputingUnitMetrics
import org.apache.texera.service.resource.ComputingUnitManagingResourceSpec.{testUnit, testUser}
import org.apache.texera.service.resource.ComputingUnitState.{
  ComputingUnitState,
  Failed,
  Pending,
  Running,
  Stopped,
  Terminating,
  Unknown
}
import org.mockito.Mockito.{mock, when}

import java.sql.Timestamp
import java.time.Instant

class ComputingUnitHelpersSpec extends DatabaseFlatSpec() {

  import ComputingUnitHelpersSpec.{podWithContainers, terminatingPod}

  private lazy val userDao = new UserDao(getDSLContext.configuration())
  private lazy val computingUnitDao = new WorkflowComputingUnitDao(getDSLContext.configuration())

  private def localUnit(cuid: Int = 0, uid: Int = 0): WorkflowComputingUnit =
    testUnit(cuid, uid, WorkflowComputingUnitTypeEnum.local)

  private def kubernetesUnit(cuid: Int, uid: Int = 0): WorkflowComputingUnit =
    testUnit(cuid, uid, WorkflowComputingUnitTypeEnum.kubernetes)

  private def stoppedUnit(cuid: Int, uid: Int = 0): WorkflowComputingUnit = {
    val unit = kubernetesUnit(cuid, uid)
    unit.setStopTime(new Timestamp(0L))
    unit
  }

  // A null-type unit (the enum has only local/kubernetes) exercises the "unknown" branch.
  private def untypedUnit(): WorkflowComputingUnit = new WorkflowComputingUnit()

  private def podWithPhase(phase: String): Pod = podWithContainers(phase)

  // A pod whose status has not been populated yet (getStatus == null).
  private def statuslessPod(): Pod = new PodBuilder().build()

  // ── PodBuilder recipes for the failure-state decision table ─────────
  // Each builds the minimal fabric8 Pod that a real cluster would report for
  // the scenario, then goes through the same pure fromPod transform production
  // uses, so these tests cover the snapshot extraction and the state mapping
  // together.

  private val diskEvictionMessage =
    "Pod ephemeral local storage usage exceeds the total limit of containers 1Gi."
  private val diskEvictionReason =
    "The computing unit was evicted because it ran out of local disk storage. Consider " +
      "storing less data on the unit's local file system, or recreate it with more storage."
  private val imagePullReason =
    "The computing unit's image could not be pulled. Please recreate the unit or contact " +
      "an administrator."
  private def crashLoopReason(restarts: Int): String =
    s"The computing unit is repeatedly crashing (restarted $restarts times). Please terminate and " +
      "recreate it, or contact an administrator."
  private def clusterEvictionReason(detail: String): String =
    s"The computing unit was evicted by the cluster ($detail). Consider recreating it."

  private def evictedPod(
      message: String,
      containers: (Int, Option[String], Option[String])*
  ): Pod =
    new PodBuilder(podWithContainers("Failed", containers: _*))
      .editStatus()
      .withReason("Evicted")
      .withMessage(message)
      .endStatus()
      .build()

  /** A pod whose (single) container is stuck in the given waiting reason. */
  private def waitingContainerPod(
      phase: String,
      waitingReason: String,
      lastTerminatedReason: Option[String] = None,
      restartCount: Int = 0
  ): Pod =
    podWithContainers(phase, (restartCount, Some(waitingReason), lastTerminatedReason))

  /** A running pod whose container previously terminated with the given reason. */
  private def restartedPod(lastTerminatedReason: String, restartCount: Int): Pod =
    podWithContainers("Running", (restartCount, None, Some(lastTerminatedReason)))

  private def unschedulablePod(phase: String = "Pending"): Pod =
    new PodBuilder()
      .withNewStatus()
      .withPhase(phase)
      .addNewCondition()
      .withType("PodScheduled")
      .withStatus("False")
      .withReason("Unschedulable")
      .endCondition()
      .endStatus()
      .build()

  private def stubSingleUnitStatus(
      cuid: Int,
      pod: Option[Pod]
  ): (ComputingUnitState, Option[String]) = {
    val k8s = mock(classOf[KubernetesClient])
    when(k8s.generatePodName(cuid)).thenReturn(s"computing-unit-$cuid")
    when(k8s.getPodByName(s"computing-unit-$cuid")).thenReturn(pod)
    ComputingUnitHelpers.singleUnitStatusAndReason(kubernetesUnit(cuid), k8s)
  }

  private def snapshotOf(pod: Pod): PodStatusSnapshot = PodStatusSnapshot.fromPod(pod)

  private def statusAndReasonOf(pod: Pod): (ComputingUnitState, Option[String]) =
    ComputingUnitHelpers.kubernetesStatusAndReason(Some(snapshotOf(pod)))

  // The kubernetes branch does a per-unit pod lookup, so singleUnitStatusAndReason is driven
  // through a stubbed client (the public overloads bind the production singleton).
  "singleUnitStatusAndReason" should "return Running for a kubernetes unit whose pod phase is Running" in {
    stubSingleUnitStatus(40, Some(podWithPhase("Running"))) shouldBe ((Running, None))
  }

  it should "return Pending for a kubernetes unit whose pod has no status yet" in {
    stubSingleUnitStatus(41, Some(statuslessPod())) shouldBe ((Pending, None))
  }

  it should "return Pending for a kubernetes unit whose pod is absent" in {
    stubSingleUnitStatus(42, None) shouldBe ((Pending, None))
  }

  it should "surface the failure state and reason of a dead pod" in {
    stubSingleUnitStatus(43, Some(waitingContainerPod("Pending", "ImagePullBackOff"))) shouldBe
      ((Failed, Some(imagePullReason)))
  }

  "getComputingUnitMetrics" should "return NaN metrics for a local unit" in {
    ComputingUnitHelpers.getComputingUnitMetrics(localUnit()) shouldBe
      WorkflowComputingUnitMetrics("NaN", "NaN")
  }

  it should "return NaN metrics for an unknown (untyped) unit" in {
    ComputingUnitHelpers.getComputingUnitMetrics(untypedUnit()) shouldBe
      WorkflowComputingUnitMetrics("NaN", "NaN")
  }

  // ── Bulk variants resolving from pre-fetched pod maps ────────────────

  "getComputingUnitStatusAndReason(unit, podSnapshots)" should "return Running for a local unit" in {
    ComputingUnitHelpers.getComputingUnitStatusAndReason(localUnit(), Map.empty) shouldBe
      ((Running, None))
  }

  it should "return Running for a kubernetes unit whose pod phase is Running" in {
    val unit = kubernetesUnit(7)
    val podSnapshots =
      Map(KubernetesClient.generatePodName(7) -> snapshotOf(podWithPhase("Running")))
    ComputingUnitHelpers.getComputingUnitStatusAndReason(unit, podSnapshots) shouldBe
      ((Running, None))
  }

  it should "return Pending for a kubernetes unit whose pod is absent or not Running" in {
    val unit = kubernetesUnit(8)
    ComputingUnitHelpers.getComputingUnitStatusAndReason(unit, Map.empty) shouldBe ((Pending, None))
    ComputingUnitHelpers.getComputingUnitStatusAndReason(
      unit,
      Map(KubernetesClient.generatePodName(8) -> snapshotOf(podWithPhase("Pending")))
    ) shouldBe ((Pending, None))
  }

  it should "return Stopped for a stopped unit once its pod is gone, and Terminating until then" in {
    val unit = stoppedUnit(12)
    val podSnapshots = Map(
      KubernetesClient.generatePodName(12) -> snapshotOf(terminatingPod(podWithPhase("Running")))
    )
    ComputingUnitHelpers.getComputingUnitStatusAndReason(unit, Map.empty) shouldBe ((Stopped, None))
    ComputingUnitHelpers.getComputingUnitStatusAndReason(unit, podSnapshots) shouldBe
      ((Terminating, None))
  }

  // A failed start can leave a pod that nobody deletes. As Terminating, the unit could never start.
  it should "return Stopped for a stopped unit whose pod is not being deleted" in {
    ComputingUnitHelpers.getComputingUnitStatusAndReason(
      stoppedUnit(13),
      Map(KubernetesClient.generatePodName(13) -> snapshotOf(podWithPhase("Running")))
    ) shouldBe ((Stopped, None))
  }

  it should "treat a null phase as not Running" in {
    val unit = kubernetesUnit(9)
    val podSnapshots = Map(KubernetesClient.generatePodName(9) -> snapshotOf(statuslessPod()))
    ComputingUnitHelpers.getComputingUnitStatusAndReason(unit, podSnapshots) shouldBe
      ((Pending, None))
  }

  it should "return Pending for an unknown (untyped) unit" in {
    ComputingUnitHelpers.getComputingUnitStatusAndReason(untypedUnit(), Map.empty) shouldBe
      ((Pending, None))
  }

  // ── kubernetesStatusAndReason: one test per decision-table row ───────

  "kubernetesStatusAndReason" should "map an absent pod to Pending with no reason" in {
    ComputingUnitHelpers.kubernetesStatusAndReason(None) shouldBe ((Pending, None))
  }

  it should "map a pod with a deletion timestamp to Terminating regardless of phase" in {
    statusAndReasonOf(terminatingPod(podWithPhase("Running"))) shouldBe ((Terminating, None))
  }

  it should "map a status-less pod that is being deleted to Terminating, not Pending" in {
    // A pod can carry a deletion timestamp before its status is ever populated; the
    // empty-status snapshot must still honor the terminating flag.
    statusAndReasonOf(terminatingPod(statuslessPod())) shouldBe ((Terminating, None))
  }

  it should "let Terminating win over an eviction" in {
    // Deleting an already-evicted pod is the owner acting on the failure: the row should
    // show the deletion in progress, not keep explaining the eviction.
    statusAndReasonOf(terminatingPod(evictedPod(diskEvictionMessage))) shouldBe
      ((Terminating, None))
  }

  it should "map a disk-pressure eviction to Failed with the local-disk reason" in {
    statusAndReasonOf(evictedPod(diskEvictionMessage)) shouldBe ((Failed, Some(diskEvictionReason)))
  }

  it should "map any other eviction to Failed with a short version of the cluster's reason" in {
    statusAndReasonOf(
      evictedPod("The node was low on resource: memory. Container was using more than its request.")
    ) shouldBe ((Failed, Some(clusterEvictionReason("The node was low on resource: memory"))))
  }

  it should "fall back to the pod's Evicted reason when the eviction carries no message" in {
    statusAndReasonOf(evictedPod(null)) shouldBe ((Failed, Some(clusterEvictionReason("Evicted"))))
  }

  it should "fall back to the pod's Evicted reason when the eviction message is only whitespace" in {
    statusAndReasonOf(evictedPod("   ")) shouldBe ((Failed, Some(clusterEvictionReason("Evicted"))))
  }

  it should "use the whole eviction message when it contains no period" in {
    statusAndReasonOf(evictedPod("The node was under memory pressure")) shouldBe
      ((Failed, Some(clusterEvictionReason("The node was under memory pressure"))))
  }

  it should "truncate an eviction sentence longer than 120 characters" in {
    val sentence = "The node reported " + ("x" * 120) // 138 chars, no period
    statusAndReasonOf(evictedPod(sentence)) shouldBe
      ((Failed, Some(clusterEvictionReason(s"${sentence.take(120)}..."))))
  }

  it should "detect the disk-pressure wording case-insensitively" in {
    Seq(
      "EPHEMERAL storage limit exceeded",
      "The node was low on Disk space"
    ).foreach { message =>
      statusAndReasonOf(evictedPod(message)) shouldBe ((Failed, Some(diskEvictionReason)))
    }
  }

  it should "let the eviction wording win over a crash-looping container" in {
    // An evicted pod may still report a crash-looping container from before the eviction;
    // the eviction is the root cause, so its wording must take precedence.
    val pod = evictedPod(diskEvictionMessage, (5, Some("CrashLoopBackOff"), None))

    statusAndReasonOf(pod) shouldBe ((Failed, Some(diskEvictionReason)))
  }

  it should "map every image-pull waiting reason to Failed with the image-pull reason" in {
    Seq("ImagePullBackOff", "ErrImagePull", "InvalidImageName").foreach { waitingReason =>
      statusAndReasonOf(waitingContainerPod("Pending", waitingReason)) shouldBe
        ((Failed, Some(imagePullReason)))
    }
  }

  it should "map a crash loop after an OOM kill to Failed with the out-of-memory reason" in {
    // restartPolicy Always keeps the pod phase "Running" through an OOM crash loop, so the
    // waiting/lastState container fields are the only signal.
    val (state, reason) = statusAndReasonOf(
      waitingContainerPod(
        "Running",
        "CrashLoopBackOff",
        lastTerminatedReason = Some("OOMKilled"),
        restartCount = 4
      )
    )
    state shouldBe Failed
    reason shouldBe Some(
      "The computing unit keeps crashing because it runs out of memory. Please terminate it " +
        "and recreate it with a higher memory limit."
    )
  }

  it should "map a plain crash loop to Failed with the restart count" in {
    statusAndReasonOf(
      waitingContainerPod(
        "Running",
        "CrashLoopBackOff",
        lastTerminatedReason = Some("Error"),
        restartCount = 7
      )
    ) shouldBe ((Failed, Some(crashLoopReason(7))))
  }

  it should "fail the unit when any container crash-loops, not just the first one" in {
    // Multi-container pod (e.g. a sidecar): the healthy first container must not mask the
    // crash-looping second one.
    val pod = podWithContainers("Running", (0, None, None), (3, Some("CrashLoopBackOff"), None))
    statusAndReasonOf(pod) shouldBe ((Failed, Some(crashLoopReason(3))))
  }

  it should "word a crash loop by the crash-looping container's own history, not a sibling's" in {
    // Container A recovered from an OOM kill and is running; container B crash-loops for a
    // non-OOM reason. The wording (and restart count) must come from B's own lastState, so
    // A's OOM history must not upgrade the message to the out-of-memory variant.
    val pod = podWithContainers(
      "Running",
      (2, None, Some("OOMKilled")),
      (6, Some("CrashLoopBackOff"), Some("Error"))
    )
    statusAndReasonOf(pod) shouldBe ((Failed, Some(crashLoopReason(6))))
  }

  it should "let an image-pull failure win over a crash-looping sibling container" in {
    // Precedence pin: the image-pull check runs before the crash-loop one, because a unit
    // whose image cannot be pulled can only be fixed by recreating it.
    val pod = podWithContainers(
      "Pending",
      (0, Some("ErrImagePull"), None),
      (3, Some("CrashLoopBackOff"), None)
    )
    statusAndReasonOf(pod) shouldBe ((Failed, Some(imagePullReason)))
  }

  it should "map a non-evicted Failed phase to Failed with the generic reason" in {
    val (state, reason) = statusAndReasonOf(podWithPhase("Failed"))
    state shouldBe Failed
    reason shouldBe Some(
      "The computing unit stopped unexpectedly. Please terminate and recreate it, or contact " +
        "an administrator."
    )
  }

  it should "map an Unknown phase to Unknown with the unreachable-node reason" in {
    val (state, reason) = statusAndReasonOf(podWithPhase("Unknown"))
    state shouldBe Unknown
    reason shouldBe Some(
      "The state of the computing unit cannot be determined (its node may be unreachable)."
    )
  }

  it should "keep an unschedulable pod Pending but explain the wait" in {
    val (state, reason) = statusAndReasonOf(unschedulablePod())
    state shouldBe Pending
    reason shouldBe Some(
      "The computing unit is waiting for cluster resources to become available."
    )
  }

  it should "ignore a stale Unschedulable condition once the pod is Running" in {
    // The unschedulable explanation is gated on phase Pending, so a leftover
    // PodScheduled=False condition on a pod that has since started must not resurface it.
    statusAndReasonOf(unschedulablePod(phase = "Running")) shouldBe ((Running, None))
  }

  it should "keep a recovered OOM-killed pod Running but attach the memory warning" in {
    // The container restarted in place after the OOM kill (restartPolicy Always), so the unit
    // is usable again — the reason is a warning, not a failure.
    val (state, reason) = statusAndReasonOf(restartedPod("OOMKilled", restartCount = 2))
    state shouldBe Running
    reason shouldBe Some(
      "The last run was terminated because the computing unit ran out of memory (restarted 2 " +
        "times). Consider recreating the unit with a higher memory limit before running the " +
        "same workload."
    )
  }

  it should "not attach the memory warning to a container that restarted for another reason" in {
    statusAndReasonOf(restartedPod("Error", restartCount = 1)) shouldBe ((Running, None))
  }

  it should "let a crash-loop failure win over the recovered-OOM warning" in {
    // Both signals present: the waiting CrashLoopBackOff means the unit is NOT usable, so the
    // failure must take precedence over the phase-Running OOM warning.
    val (state, _) = statusAndReasonOf(
      waitingContainerPod(
        "Running",
        "CrashLoopBackOff",
        lastTerminatedReason = Some("OOMKilled"),
        restartCount = 3
      )
    )
    state shouldBe Failed
  }

  it should "map a plain Running phase to Running and anything else to Pending, without reasons" in {
    statusAndReasonOf(podWithPhase("Running")) shouldBe ((Running, None))
    statusAndReasonOf(podWithPhase("Pending")) shouldBe ((Pending, None))
    statusAndReasonOf(podWithPhase("SomethingNew")) shouldBe ((Pending, None))
  }

  it should "map a Succeeded phase to Pending (current behavior, pinned deliberately)" in {
    // "Succeeded" has no dedicated branch and falls through to Pending. With restartPolicy
    // Always a computing-unit pod essentially never completes, but if one ever did, its unit
    // would show as connecting indefinitely — pinned here so any future change is conscious.
    statusAndReasonOf(podWithPhase("Succeeded")) shouldBe ((Pending, None))
  }

  "PodStatusSnapshot" should "take the times of the pod and its containers from the pod" in {
    val running = new PodBuilder()
      .withNewMetadata()
      .withCreationTimestamp("2026-08-20T01:00:00Z")
      .endMetadata()
      .withNewStatus()
      .addNewContainerStatus()
      .withNewState()
      .withNewRunning()
      .withStartedAt("2026-08-20T01:02:03Z")
      .endRunning()
      .endState()
      .endContainerStatus()
      .endStatus()
      .build()

    snapshotOf(running).createdAt shouldBe Some(Instant.parse("2026-08-20T01:00:00Z"))
    snapshotOf(running).containers.map(_.runningSince) shouldBe
      Seq(Some(Instant.parse("2026-08-20T01:02:03Z")))
    snapshotOf(waitingContainerPod("Pending", "ImagePullBackOff")).containers
      .map(_.runningSince) shouldBe Seq(None)
  }

  "getComputingUnitMetrics(unit, podMetrics)" should "return NaN metrics for a local unit" in {
    ComputingUnitHelpers.getComputingUnitMetrics(localUnit(), Map.empty) shouldBe
      WorkflowComputingUnitMetrics("NaN", "NaN")
  }

  it should "resolve cpu/memory for a kubernetes unit from the map" in {
    val unit = kubernetesUnit(10)
    val podMetrics = Map(
      KubernetesClient.generatePodName(10) -> Map("cpu" -> "500m", "memory" -> "256Mi")
    )
    ComputingUnitHelpers.getComputingUnitMetrics(unit, podMetrics) shouldBe
      WorkflowComputingUnitMetrics("500m", "256Mi")
  }

  it should "return empty cpu/memory for a kubernetes unit absent from the map" in {
    ComputingUnitHelpers.getComputingUnitMetrics(kubernetesUnit(11), Map.empty) shouldBe
      WorkflowComputingUnitMetrics("", "")
  }

  it should "return NaN for an unknown (untyped) unit" in {
    ComputingUnitHelpers.getComputingUnitMetrics(untypedUnit(), Map.empty) shouldBe
      WorkflowComputingUnitMetrics("NaN", "NaN")
  }

  // ── partitionLiveUnits ───────────────────────────────────────────────

  "partitionLiveUnits" should "treat local units as always live" in {
    val units = List(localUnit(cuid = 1), localUnit(cuid = 2))
    val (live, vanished) = ComputingUnitHelpers.partitionLiveUnits(units, Map.empty)
    live.map(_.getCuid) shouldBe List(1, 2)
    vanished shouldBe empty
  }

  it should "classify a kubernetes unit as live iff its pod is present in the map" in {
    val present = kubernetesUnit(20)
    val gone = kubernetesUnit(21)
    val podSnapshots =
      Map(KubernetesClient.generatePodName(20) -> snapshotOf(podWithPhase("Running")))

    val (live, vanished) =
      ComputingUnitHelpers.partitionLiveUnits(List(present, gone), podSnapshots)

    live.map(_.getCuid) shouldBe List(20)
    vanished.map(_.getCuid) shouldBe List(21)
  }

  it should "treat a unit whose pod is present but failed as live (dead, not vanished)" in {
    // Failure states must NOT change the vanish semantics: a pod that still exists in the
    // namespace — however broken — keeps its unit un-terminated so the owner can see why.
    val failed = kubernetesUnit(22)
    val podSnapshots =
      Map(KubernetesClient.generatePodName(22) -> snapshotOf(podWithPhase("Failed")))

    val (live, vanished) = ComputingUnitHelpers.partitionLiveUnits(List(failed), podSnapshots)

    live.map(_.getCuid) shouldBe List(22)
    vanished shouldBe empty
  }

  it should "treat a stopped unit as live although it has no pod" in {
    val (live, vanished) = ComputingUnitHelpers.partitionLiveUnits(List(stoppedUnit(23)), Map.empty)

    live.map(_.getCuid) shouldBe List(23)
    vanished shouldBe empty
  }

  it should "treat an untyped (null-type) unit as live (never kubernetes)" in {
    val (live, vanished) = ComputingUnitHelpers.partitionLiveUnits(List(untypedUnit()), Map.empty)
    live should have size 1
    vanished shouldBe empty
  }

  // ── buildDashboardUnit ───────────────────────────────────────────────

  "buildDashboardUnit" should "populate the row from the caller flags and pre-fetched maps" in {
    val unit = kubernetesUnit(cuid = 30, uid = 100)
    val podName = KubernetesClient.generatePodName(30)

    val row = ComputingUnitHelpers.buildDashboardUnit(
      unit,
      isOwner = true,
      canViewStatusReason = true,
      accessPrivilege = PrivilegeEnum.READ,
      ownerInfo = Map((100: Integer) -> ("avatar", "owner")),
      podSnapshots = Map(podName -> snapshotOf(podWithPhase("Running"))),
      podMetrics = Map(podName -> Map("cpu" -> "100m", "memory" -> "64Mi"))
    )

    row.computingUnit.getCuid shouldBe 30
    row.isOwner shouldBe true
    row.accessPrivilege shouldBe PrivilegeEnum.READ
    row.status shouldBe "Running"
    row.statusReason shouldBe None
    row.metrics shouldBe WorkflowComputingUnitMetrics("100m", "64Mi")
    row.ownerAvatar shouldBe "avatar"
    row.ownerName shouldBe "owner"
  }

  it should "fall back to null owner info when the owner is missing from the map" in {
    val row = ComputingUnitHelpers.buildDashboardUnit(
      localUnit(cuid = 31, uid = 200),
      isOwner = false,
      canViewStatusReason = false,
      accessPrivilege = PrivilegeEnum.WRITE,
      ownerInfo = Map.empty,
      podSnapshots = Map.empty,
      podMetrics = Map.empty
    )

    row.ownerAvatar shouldBe null
    row.ownerName shouldBe null
    row.status shouldBe "Running"
    row.metrics shouldBe WorkflowComputingUnitMetrics("NaN", "NaN")
  }

  it should "include the status reason only when the caller permits it" in {
    val unit = kubernetesUnit(cuid = 32, uid = 100)
    val podName = KubernetesClient.generatePodName(32)
    val podSnapshots = Map(podName -> snapshotOf(podWithPhase("Failed")))

    def build(isOwner: Boolean, canViewStatusReason: Boolean) =
      ComputingUnitHelpers.buildDashboardUnit(
        unit,
        isOwner = isOwner,
        canViewStatusReason = canViewStatusReason,
        accessPrivilege = PrivilegeEnum.READ,
        ownerInfo = Map.empty,
        podSnapshots = podSnapshots,
        podMetrics = Map.empty
      )

    val ownerRow = build(isOwner = true, canViewStatusReason = true)
    ownerRow.status shouldBe "Failed"
    ownerRow.statusReason shouldBe Some(
      "The computing unit stopped unexpectedly. Please terminate and recreate it, or contact " +
        "an administrator."
    )

    val sharedRow = build(isOwner = false, canViewStatusReason = false)
    sharedRow.status shouldBe "Failed"
    sharedRow.statusReason shouldBe None

    val adminRow = build(isOwner = false, canViewStatusReason = true)
    adminRow.isOwner shouldBe false
    adminRow.statusReason shouldBe ownerRow.statusReason
  }

  // ── podSnapshotsFor / podMetricsFor guards ───────────────────────────

  "podSnapshotsFor" should "return empty (issuing no cluster call) when no kubernetes unit is present" in {
    ComputingUnitHelpers.podSnapshotsFor(List(localUnit(), untypedUnit())) shouldBe empty
  }

  it should "fetch all pod snapshots once when a kubernetes unit is present" in {
    val k8s = mock(classOf[KubernetesClient])
    val snapshots = Map("computing-unit-50" -> snapshotOf(podWithPhase("Running")))
    when(k8s.getAllPodStatusSnapshots).thenReturn(snapshots)
    ComputingUnitHelpers.podSnapshotsFor(List(kubernetesUnit(50)), k8s) shouldBe snapshots
  }

  "podMetricsFor" should "return empty (issuing no cluster call) when no kubernetes unit is present" in {
    ComputingUnitHelpers.podMetricsFor(List(localUnit(), untypedUnit())) shouldBe empty
  }

  it should "fetch all pod metrics once when a kubernetes unit is present" in {
    val k8s = mock(classOf[KubernetesClient])
    val metrics = Map("computing-unit-51" -> Map("cpu" -> "100m", "memory" -> "64Mi"))
    when(k8s.getAllPodMetrics).thenReturn(metrics)
    ComputingUnitHelpers.podMetricsFor(List(kubernetesUnit(51)), k8s) shouldBe metrics
  }

  // ── clusterCapacity guard ────────────────────────────────────────────

  // Passing `fail(...)` as the client proves the disabled branch never forces it.
  "clusterCapacity" should "refuse, without touching the cluster, when kubernetes units are disabled" in {
    val refused = intercept[NotFoundException] {
      ComputingUnitHelpers.clusterCapacity(enabled = false, fail("the client must not be forced"))
    }
    refused.getMessage should include("Kubernetes")
  }

  it should "return the cluster's capacity when kubernetes units are enabled" in {
    val k8s = mock(classOf[KubernetesClient])
    val capacity = ClusterCapacity(
      cpu = ResourceCapacity(total = 4000, allocated = 1000, available = 3000),
      memory = ResourceCapacity(total = 8L << 30, allocated = 1L << 30, available = 7L << 30),
      gpu = ResourceCapacity(total = 2, allocated = 1, available = 1)
    )
    when(k8s.getClusterCapacity).thenReturn(capacity)
    ComputingUnitHelpers.clusterCapacity(enabled = true, k8s) shouldBe capacity
  }

  it should "surface a Kubernetes API failure as a service error that keeps the cluster's message" in {
    val denied = new KubernetesClientException("nodes is forbidden: cannot list resource \"nodes\"")
    val k8s = mock(classOf[KubernetesClient])
    when(k8s.getClusterCapacity).thenThrow(denied)

    val thrown = intercept[ComputingUnitManagingServiceException] {
      ComputingUnitHelpers.clusterCapacity(enabled = true, k8s)
    }
    thrown shouldBe InternalError(denied.getMessage)
  }

  // ── resolveOwnerInfo (backed by the embedded database) ───────────────

  "resolveOwnerInfo" should "resolve avatar/name and collapse blank values to null" in {
    userDao.insert(testUser("alice", "alice@example.com", uid = 500, avatar = "alice-avatar"))
    userDao.insert(testUser("", "bob@example.com", uid = 501, avatar = ""))

    val info = ComputingUnitHelpers.resolveOwnerInfo(userDao, Seq[Integer](500, 501))
    info(500) shouldBe (("alice-avatar", "alice"))
    info(501) shouldBe ((null, null))
  }

  it should "return an empty map (and issue no query) for no uids" in {
    ComputingUnitHelpers.resolveOwnerInfo(userDao, Seq.empty) shouldBe empty
  }

  // ── reconcileVanishedKubernetesUnits (backed by the embedded database) ─

  "reconcileVanishedKubernetesUnits" should "terminate vanished kubernetes units and return the live ones" in {
    userDao.insert(testUser("carol", "carol@example.com", uid = 600, avatar = null))

    val present = kubernetesUnit(600, 600)
    present.setName("present")
    val gone = kubernetesUnit(601, 600)
    gone.setName("gone")
    val local = localUnit(602, 600)
    local.setName("local")
    Seq(present, gone, local).foreach(computingUnitDao.insert(_))

    // Only the pod for cuid 600 exists; cuid 601's pod has vanished.
    val podSnapshots =
      Map(KubernetesClient.generatePodName(600) -> snapshotOf(podWithPhase("Running")))
    val live =
      ComputingUnitHelpers.reconcileVanishedKubernetesUnits(
        computingUnitDao,
        List(present, gone, local),
        podSnapshots
      )

    live.map(_.getCuid) should contain theSameElementsAs Seq(600, 602)
    computingUnitDao.fetchOneByCuid(601).getTerminateTime should not be null
    computingUnitDao.fetchOneByCuid(601).getTerminationReason shouldBe
      WorkflowComputingUnitTerminationReasonEnum.GARBAGE_COLLECTED
    computingUnitDao.fetchOneByCuid(600).getTerminateTime shouldBe null
    computingUnitDao.fetchOneByCuid(602).getTerminateTime shouldBe null
  }

  it should "not terminate a unit that was stopped after the caller read it" in {
    userDao.insert(testUser("erin", "erin@example.com", uid = 620, avatar = null))
    val unit = stoppedUnit(620, 620)
    unit.setName("stopped-meanwhile")
    computingUnitDao.insert(unit)
    val readBeforeTheStop = kubernetesUnit(620, 620)

    ComputingUnitHelpers.reconcileVanishedKubernetesUnits(
      computingUnitDao,
      List(readBeforeTheStop),
      Map.empty
    )

    computingUnitDao.fetchOneByCuid(620).getTerminateTime shouldBe null
    computingUnitDao.fetchOneByCuid(620).getStopTime should not be null
  }

  it should "not terminate a unit whose pod is present but in a failure state" in {
    userDao.insert(testUser("dave", "dave@example.com", uid = 610, avatar = null))

    val failed = kubernetesUnit(611, 610)
    failed.setName("failed")
    computingUnitDao.insert(failed)

    val podSnapshots =
      Map(KubernetesClient.generatePodName(611) -> snapshotOf(podWithPhase("Failed")))
    val live =
      ComputingUnitHelpers.reconcileVanishedKubernetesUnits(
        computingUnitDao,
        List(failed),
        podSnapshots
      )

    live.map(_.getCuid) shouldBe List(611)
    computingUnitDao.fetchOneByCuid(611).getTerminateTime shouldBe null
  }
}

object ComputingUnitHelpersSpec {

  /** `pod`, being deleted. */
  private[util] def terminatingPod(pod: Pod): Pod =
    new PodBuilder(pod)
      .editOrNewMetadata()
      .withDeletionTimestamp("2026-08-20T00:00:00Z")
      .endMetadata()
      .build()

  /** A pod with one container per (restart count, waiting reason, last terminated reason). */
  private[util] def podWithContainers(
      phase: String,
      containers: (Int, Option[String], Option[String])*
  ): Pod = {
    val withContainers = containers.foldLeft(new PodBuilder().withNewStatus().withPhase(phase)) {
      case (status, (restarts, waitingReason, lastTerminatedReason)) =>
        val container = status.addNewContainerStatus().withRestartCount(restarts)
        val withState = waitingReason.fold(container)(reason =>
          container.withNewState().withNewWaiting().withReason(reason).endWaiting().endState()
        )
        lastTerminatedReason
          .fold(withState)(reason =>
            withState
              .withNewLastState()
              .withNewTerminated()
              .withReason(reason)
              .endTerminated()
              .endLastState()
          )
          .endContainerStatus()
    }
    withContainers.endStatus().build()
  }
}
