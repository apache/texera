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

import io.fabric8.kubernetes.api.model.metrics.v1beta1.{
  ContainerMetrics,
  ContainerMetricsBuilder,
  PodMetrics,
  PodMetricsBuilder,
  PodMetricsList,
  PodMetricsListBuilder
}
import io.fabric8.kubernetes.api.model.{
  Container,
  ContainerBuilder,
  Node,
  NodeList,
  NodeListBuilder,
  Pod,
  PodBuilder,
  PodList,
  PodListBuilder,
  Quantity,
  ResourceRequirementsBuilder
}
import io.fabric8.kubernetes.client.dsl.{
  AnyNamespaceOperation,
  FilterWatchListDeletable,
  MetricAPIGroupDSL,
  MixedOperation,
  NamespaceableResource,
  NonNamespaceOperation,
  PodMetricOperation,
  PodResource,
  Resource
}
import io.fabric8.kubernetes.client.{KubernetesClient => Fabric8Client}
import org.apache.texera.common.config.KubernetesConfig
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, times, verify, when}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

// Two layers are exercised here:
//   * the pure fabric8 -> map transforms (snapshotsByPodName / metricsByPodName) with
//     builder-constructed model objects, so the transform logic needs no client, and
//   * the thin namespace-wide wrappers (getAllPodStatusSnapshots / getAllPodMetrics /
//     getPodMetrics), which are driven through a freshly constructed KubernetesClient whose
//     fabric8 client is a Mockito stub — no live cluster and no mutable global.
// The status/metrics *decision* logic that consumes these maps (Running vs Failed vs Pending,
// cpu/memory resolution) is covered by ComputingUnitHelpersSpec.
class KubernetesClientSpec extends AnyFlatSpec with Matchers {

  private val testAccessControlServiceUrl =
    "http://access-control-service-svc.texera.svc.cluster.local:9096"
  private val testPodMountRoot = "/mnt/test-mounts"

  private val namespace: String = KubernetesConfig.computeUnitPoolNamespace

  // getVolumes/getVolumeMounts are null rather than empty when nothing was added.
  private def volumeNames(pod: Pod): List[String] =
    Option(pod.getSpec.getVolumes).map(_.asScala.toList).getOrElse(Nil).map(_.getName)

  private def mountNames(container: Container): List[String] =
    Option(container.getVolumeMounts).map(_.asScala.toList).getOrElse(Nil).map(_.getName)

  // A fabric8 client stubbed just enough to answer the namespace-wide pod-list and pod-metrics
  // calls the wrappers make. RETURNS_DEEP_STUBS can't be used: fabric8's fluent API returns type
  // variables, so each step of the chain is mocked explicitly.
  private def stubbedClient(pods: Seq[Pod], metrics: Seq[PodMetrics]): Fabric8Client = {
    val client = mock(classOf[Fabric8Client])

    val podsMixed = mock(classOf[MixedOperation[_, _, _]])
      .asInstanceOf[MixedOperation[Pod, PodList, PodResource]]
    val podsInNamespace = mock(classOf[NonNamespaceOperation[_, _, _]])
      .asInstanceOf[NonNamespaceOperation[Pod, PodList, PodResource]]
    when(client.pods()).thenReturn(podsMixed)
    when(podsMixed.inNamespace(namespace)).thenReturn(podsInNamespace)
    when(podsInNamespace.list()).thenReturn(new PodListBuilder().addAllToItems(pods.asJava).build())

    val top = mock(classOf[MetricAPIGroupDSL])
    val podMetricOp = mock(classOf[PodMetricOperation])
    val metricsList: PodMetricsList =
      new PodMetricsListBuilder().addAllToItems(metrics.asJava).build()
    when(client.top()).thenReturn(top)
    when(top.pods()).thenReturn(podMetricOp)
    when(podMetricOp.metrics(namespace)).thenReturn(metricsList)

    client
  }

  private def namedPodBuilder(cuid: Int): PodBuilder =
    new PodBuilder()
      .withNewMetadata()
      .withName(KubernetesClient.generatePodName(cuid))
      .endMetadata()

  private def pod(cuid: Int, phase: String): Pod =
    namedPodBuilder(cuid).withNewStatus().withPhase(phase).endStatus().build()

  // A pod whose status has not been populated yet (getStatus == null).
  private def statuslessPod(cuid: Int): Pod = namedPodBuilder(cuid).build()

  private def containerMetrics(name: String, cpu: String, memory: String): ContainerMetrics =
    new ContainerMetricsBuilder()
      .withName(name)
      .withUsage(Map("cpu" -> new Quantity(cpu), "memory" -> new Quantity(memory)).asJava)
      .build()

  private def podMetricsOf(cuid: Int, containers: Seq[ContainerMetrics]): PodMetrics =
    new PodMetricsBuilder()
      .withNewMetadata()
      .withName(KubernetesClient.generatePodName(cuid))
      .endMetadata()
      .addAllToContainers(containers.asJava)
      .build()

  private def podMetrics(cuid: Int, cpu: String, memory: String): PodMetrics =
    podMetricsOf(
      cuid,
      Seq(containerMetrics(KubernetesClient.ComputeUnitContainerName, cpu, memory))
    )

  "generatePodName" should "prefix the cuid with computing-unit" in {
    KubernetesClient.generatePodName(42) shouldBe "computing-unit-42"
  }

  it should "handle a cuid of 0" in {
    KubernetesClient.generatePodName(0) shouldBe "computing-unit-0"
  }

  "snapshotsByPodName" should "map every pod name to a snapshot of its phase" in {
    val snapshots = KubernetesClient.snapshotsByPodName(Seq(pod(1, "Running"), pod(2, "Pending")))
    snapshots(KubernetesClient.generatePodName(1)).phase shouldBe Some("Running")
    snapshots(KubernetesClient.generatePodName(2)).phase shouldBe Some("Pending")
  }

  it should "map a pod with no status to an empty snapshot but still include it" in {
    val snapshots = KubernetesClient.snapshotsByPodName(Seq(statuslessPod(3)))
    snapshots should contain key KubernetesClient.generatePodName(3)
    snapshots(KubernetesClient.generatePodName(3)) shouldBe PodStatusSnapshot.empty
  }

  // ── PodStatusSnapshot.fromPod: the pure fabric8 -> snapshot extraction ──
  // The decision table consuming these fields lives in ComputingUnitHelpersSpec; here each
  // fabric8 field is pinned to its snapshot slot, including the null-guard paths.

  "PodStatusSnapshot.fromPod" should "capture the phase, pod-level reason and message" in {
    val evicted = new PodBuilder()
      .withNewStatus()
      .withPhase("Failed")
      .withReason("Evicted")
      .withMessage("The node was low on resource: ephemeral-storage.")
      .endStatus()
      .build()

    val snapshot = PodStatusSnapshot.fromPod(evicted)
    snapshot.phase shouldBe Some("Failed")
    snapshot.podReason shouldBe Some("Evicted")
    snapshot.podMessage shouldBe Some("The node was low on resource: ephemeral-storage.")
    snapshot.terminating shouldBe false
    snapshot.unschedulable shouldBe false
    snapshot.containers shouldBe empty
  }

  it should "flag a pod carrying a deletion timestamp as terminating" in {
    val deleted = ComputingUnitHelpersSpec.terminatingPod(pod(9, "Running"))

    PodStatusSnapshot.fromPod(deleted).terminating shouldBe true
  }

  it should "flag an Unschedulable PodScheduled=False condition and only that condition" in {
    def podWithCondition(condType: String, status: String, reason: String) =
      new PodBuilder()
        .withNewStatus()
        .withPhase("Pending")
        .addNewCondition()
        .withType(condType)
        .withStatus(status)
        .withReason(reason)
        .endCondition()
        .endStatus()
        .build()

    PodStatusSnapshot
      .fromPod(podWithCondition("PodScheduled", "False", "Unschedulable"))
      .unschedulable shouldBe true
    // A scheduled pod, or a False condition of another type/reason, must not count.
    PodStatusSnapshot
      .fromPod(podWithCondition("PodScheduled", "True", ""))
      .unschedulable shouldBe false
    PodStatusSnapshot
      .fromPod(podWithCondition("Ready", "False", "Unschedulable"))
      .unschedulable shouldBe false
    // A malformed condition carrying the Unschedulable reason with status True must not
    // count either: all three fields have to line up.
    PodStatusSnapshot
      .fromPod(podWithCondition("PodScheduled", "True", "Unschedulable"))
      .unschedulable shouldBe false
  }

  it should "capture each container's waiting reason, last termination reason and restart count" in {
    val crashLooping =
      ComputingUnitHelpersSpec.podWithContainers(
        "Running",
        (5, Some("CrashLoopBackOff"), Some("OOMKilled"))
      )

    val container = PodStatusSnapshot.fromPod(crashLooping).containers.head
    container.waitingReason shouldBe Some("CrashLoopBackOff")
    container.lastTerminatedReason shouldBe Some("OOMKilled")
    container.restartCount shouldBe 5
  }

  it should "map a container status with no state details to an empty container snapshot" in {
    val bare = new PodBuilder()
      .withNewStatus()
      .withPhase("Running")
      .addNewContainerStatus()
      .endContainerStatus()
      .endStatus()
      .build()

    val container = PodStatusSnapshot.fromPod(bare).containers.head
    container.waitingReason shouldBe None
    container.lastTerminatedReason shouldBe None
    container.restartCount shouldBe 0
  }

  "metricsByPodName" should "flatten each pod's container usage into a cpu/memory map" in {
    val metrics =
      KubernetesClient.metricsByPodName(Seq(podMetrics(1, "250m", "128Mi")))
    metrics(KubernetesClient.generatePodName(1)) shouldBe Map("cpu" -> "250m", "memory" -> "128Mi")
  }

  // A Linkerd proxy sidecar reports the same cpu/memory keys, so merging every container let
  // whichever the metrics API listed last stand in for the unit.
  it should "report only the computing unit's container, whatever order a sidecar comes in" in {
    val unit = containerMetrics(KubernetesClient.ComputeUnitContainerName, "250m", "128Mi")
    val proxy = containerMetrics("linkerd-proxy", "3m", "20Mi")
    for (containers <- Seq(Seq(unit, proxy), Seq(proxy, unit))) {
      val metrics = KubernetesClient.metricsByPodName(Seq(podMetricsOf(1, containers)))
      metrics(KubernetesClient.generatePodName(1)) shouldBe
        Map("cpu" -> "250m", "memory" -> "128Mi")
    }
  }

  // ── namespace-wide wrappers, driven through a stubbed fabric8 client ──
  // These pin the fabric8 fluent-chain plumbing (list() / top().pods().metrics()); the value
  // transform they delegate to is already pinned by the snapshotsByPodName / metricsByPodName
  // tests, so they only assert that the namespace items flow through keyed by pod name.

  "getAllPodStatusSnapshots" should "list the namespace pods and key them by pod name" in {
    val k8s =
      new KubernetesClient(stubbedClient(Seq(pod(1, "Running"), pod(2, "Pending")), Seq.empty))
    k8s.getAllPodStatusSnapshots.keySet shouldBe
      Set(KubernetesClient.generatePodName(1), KubernetesClient.generatePodName(2))
  }

  "getAllPodMetrics" should "fetch the namespace metrics and key them by pod name" in {
    val k8s = new KubernetesClient(stubbedClient(Seq.empty, Seq(podMetrics(1, "250m", "128Mi"))))
    k8s.getAllPodMetrics.keySet shouldBe Set(KubernetesClient.generatePodName(1))
  }

  // getPodMetrics adds its own collectFirst-by-name lookup on top of the transform, so it asserts
  // both the matched pod's usage and the no-match fallback.
  "getPodMetrics" should "return the matching pod's usage and an empty map when none matches" in {
    val k8s = new KubernetesClient(stubbedClient(Seq.empty, Seq(podMetrics(1, "250m", "128Mi"))))
    k8s.getPodMetrics(1) shouldBe Map("cpu" -> "250m", "memory" -> "128Mi")
    k8s.getPodMetrics(999) shouldBe empty
  }

  // ── cluster-wide capacity ──
  // The stub answers only the all-namespace, unfinished-pod chain, so a wrapper that lists one
  // namespace or skips the selectors fails; the arithmetic is pinned by ClusterCapacitySpec.

  private def clusterClient(nodes: Seq[Node], pods: Seq[Pod]): Fabric8Client = {
    val client = stubbedClient(Seq.empty, Seq.empty)

    val nodeOp = mock(classOf[NonNamespaceOperation[_, _, _]])
      .asInstanceOf[NonNamespaceOperation[Node, NodeList, Resource[Node]]]
    when(client.nodes()).thenReturn(nodeOp)
    when(nodeOp.list()).thenReturn(new NodeListBuilder().addAllToItems(nodes.asJava).build())

    def filterable() =
      mock(classOf[FilterWatchListDeletable[_, _, _]])
        .asInstanceOf[FilterWatchListDeletable[Pod, PodList, PodResource]]
    val podsAnywhere = mock(classOf[AnyNamespaceOperation[_, _, _]])
      .asInstanceOf[AnyNamespaceOperation[Pod, PodList, PodResource]]
    val notSucceeded = filterable()
    val notFinished = filterable()
    when(client.pods().inAnyNamespace()).thenReturn(podsAnywhere)
    when(podsAnywhere.withoutField("status.phase", "Succeeded")).thenReturn(notSucceeded)
    when(notSucceeded.withoutField("status.phase", "Failed")).thenReturn(notFinished)
    when(notFinished.list()).thenReturn(new PodListBuilder().addAllToItems(pods.asJava).build())

    client
  }

  "getClusterCapacity" should "aggregate every node against the unfinished pods of every namespace" in {
    val node = ClusterCapacitySpec.node("node-1", cpu = "4", memory = "16Gi")
    val systemPod = ClusterCapacitySpec.pod("coredns", Some("node-1"), Seq(Map("cpu" -> "100m")))

    val capacity = new KubernetesClient(clusterClient(Seq(node), Seq(systemPod))).getClusterCapacity

    capacity.cpu shouldBe ResourceCapacity(total = 4000, allocated = 100, available = 3900)
  }

  // ── single-pod lookups, creation and deletion ──
  // These reach the rest of the fluent chain: withName(...).get() for the lookups,
  // resource(pod).inNamespace(...).create() for creation, and .delete() for removal. Everything
  // is driven through the constructor seam, so no cluster is involved.

  /** Extends the namespace stub with the by-name pod operations `withName(...)` returns. */
  private def clientWithNamedPod(podName: String, found: Pod): (Fabric8Client, PodResource) = {
    val client = stubbedClient(Seq.empty, Seq.empty)
    val podsInNamespace = client.pods().inNamespace(namespace)
    val podResource = mock(classOf[PodResource])
    when(podsInNamespace.withName(podName)).thenReturn(podResource)
    when(podResource.get()).thenReturn(found)
    (client, podResource)
  }

  private def withNamedPod(cuid: Int, found: Pod): KubernetesClient =
    new KubernetesClient(clientWithNamedPod(KubernetesClient.generatePodName(cuid), found)._1)

  /**
    * Runs `create` for unit `cuid` against a client where that unit has no pod yet, and returns
    * the pod handed to the namespace's create().
    */
  private def captureCreatedPod(cuid: Int)(create: (Fabric8Client, Int) => Unit): Pod = {
    val (client, _) = clientWithNamedPod(KubernetesClient.generatePodName(cuid), null)
    val namespaceable = mock(classOf[NamespaceableResource[Pod]])
    val resource = mock(classOf[Resource[Pod]])
    val captor = ArgumentCaptor.forClass(classOf[Pod])
    when(client.resource(any(classOf[Pod]))).thenReturn(namespaceable)
    when(namespaceable.inNamespace(namespace)).thenReturn(resource)
    // create()'s return value is not asserted; the pod is inspected through the captor.
    when(resource.create()).thenReturn(null)

    create(client, cuid)
    verify(client).resource(captor.capture())
    captor.getValue
  }

  private def containerWithLimits(name: String, limits: Map[String, String]): Container =
    new ContainerBuilder()
      .withName(name)
      .withResources(
        new ResourceRequirementsBuilder()
          .withLimits(limits.map { case (k, v) => k -> new Quantity(v) }.asJava)
          .build()
      )
      .build()

  /** A pod whose containers, in this order, carry the given resource limits. */
  private def podWithContainers(cuid: Int, containers: Seq[Container]): Pod =
    namedPodBuilder(cuid)
      .withNewSpec()
      .addAllToContainers(containers.asJava)
      .endSpec()
      .build()

  /** A pod carrying only the computing unit container, with its resource limits set. */
  private def podWithLimits(cuid: Int, limits: Map[String, String]): Pod =
    podWithContainers(
      cuid,
      Seq(containerWithLimits(KubernetesClient.ComputeUnitContainerName, limits))
    )

  "generatePodURI" should "address the pod through its headless service inside the namespace" in {
    // The URI is how a computing unit is reached once it is up, so every segment matters: a pod
    // name alone, or the wrong namespace, resolves to nothing.
    val uri = KubernetesClient.generatePodURI(7)
    uri should startWith(KubernetesClient.generatePodName(7) + ".")
    uri should include(s".${KubernetesConfig.computeUnitServiceName}.$namespace.svc.cluster.local:")
    uri should endWith(s":${KubernetesConfig.computeUnitPortNumber}")
  }

  "getPodByName" should "wrap a found pod and report a missing one as None" in {
    // fabric8 returns null rather than throwing for an absent pod, so the Option() wrapper is the
    // only thing standing between a caller and an NPE.
    val name = KubernetesClient.generatePodName(1)
    val found = withNamedPod(1, pod(1, "Running"))
    val absent = withNamedPod(1, null)

    found.getPodByName(name).map(_.getMetadata.getName) shouldBe Some(name)
    absent.getPodByName(name) shouldBe None
  }

  "podExists" should "follow the by-name lookup in both directions" in {
    withNamedPod(2, pod(2, "Running")).podExists(2) shouldBe true
    withNamedPod(2, null).podExists(2) shouldBe false
  }

  "getPodLimits" should "read the unit container's limits and fall back to an empty map" in {
    val withLimits = withNamedPod(3, podWithLimits(3, Map("cpu" -> "2", "memory" -> "4Gi")))

    withLimits.getPodLimits(3) shouldBe Map("cpu" -> "2", "memory" -> "4Gi")
    withNamedPod(3, null).getPodLimits(3) shouldBe empty
  }

  // Without native sidecars, Linkerd puts its proxy first in the container list.
  it should "read the unit container even when a sidecar comes first" in {
    val sidecarFirst = podWithContainers(
      3,
      Seq(
        containerWithLimits("linkerd-proxy", Map("cpu" -> "100m", "memory" -> "250Mi")),
        containerWithLimits(
          KubernetesClient.ComputeUnitContainerName,
          Map("cpu" -> "2", "memory" -> "4Gi")
        )
      )
    )
    withNamedPod(3, sidecarFirst).getPodLimits(3) shouldBe Map("cpu" -> "2", "memory" -> "4Gi")
  }

  "createPod" should "refuse to overwrite a pod that already exists" in {
    // Creating over a live unit would silently detach the running one from its owner.
    val k8s = withNamedPod(4, pod(4, "Running"))

    val thrown = intercept[Exception] {
      k8s.createPod(4, "1", "2Gi", "0", Map.empty)
    }
    thrown.getMessage should include("already exists")
  }

  it should "build the pod from the requested limits and env, and create it in the namespace" in {
    val name = KubernetesClient.generatePodName(5)
    val built = captureCreatedPod(5) { (client, cuid) =>
      new KubernetesClient(client)
        .createPod(cuid, "2", "4Gi", "1", Map("UID" -> 9, "MODE" -> "batch"))
    }

    built.getSpec.getHostname shouldBe name
    built.getSpec.getSubdomain shouldBe KubernetesConfig.computeUnitServiceName
    val container = built.getSpec.getContainers.asScala.head
    val limits = container.getResources.getLimits.asScala.map { case (k, v) => k -> v.toString }
    limits("cpu") shouldBe "2"
    limits("memory") shouldBe "4Gi"
    // Env values arrive as Any and reach the container as strings.
    container.getEnv.asScala.map(e => e.getName -> e.getValue).toMap shouldBe
      Map("UID" -> "9", "MODE" -> "batch")

    // The PodSecurity-safe default: no hostPath, so a cluster enforcing `baseline` or
    // `restricted` on the pool namespace still admits the pod.
    volumeNames(built) should not contain "texera-mounts"
    mountNames(container) should not contain "texera-mounts"
  }

  it should "wire the mount contract into the pod only when mounting is enabled" in {
    val built = captureCreatedPod(5) { (client, cuid) =>
      new KubernetesClient(
        client,
        mountingEnabled = true,
        testAccessControlServiceUrl,
        testPodMountRoot
      )
        .createPod(cuid, "2", "4Gi", "1", Map("UID" -> 9, "MODE" -> "batch"))
    }
    val container = built.getSpec.getContainers.asScala.head

    // The host directory is scoped to this CU, so one unit can never see another's mounts.
    val volume = built.getSpec.getVolumes.asScala.find(_.getName == "texera-mounts")
    volume shouldBe defined
    volume.get.getHostPath.getPath shouldBe s"${KubernetesConfig.mounterHostRoot}/5"
    // DirectoryOrCreate: the mounter mounts into a path the kubelet has already created.
    volume.get.getHostPath.getType shouldBe "DirectoryOrCreate"

    // HostToContainer, not Bidirectional: the pod receives the mount the privileged mounter
    // makes and must not be able to propagate one back out to the node.
    val mount = container.getVolumeMounts.asScala.find(_.getName == "texera-mounts")
    mount shouldBe defined
    mount.get.getMountPath shouldBe testPodMountRoot
    mount.get.getMountPropagation shouldBe "HostToContainer"

    // The pod is told which CU it is and where its mounts appear -- and deliberately not
    // how to reach the mounter.
    val env = container.getEnv.asScala.map(e => e.getName -> e.getValue).toMap
    env should contain("TEXERA_CU_ID" -> "5")
    env should contain("TEXERA_MOUNT_IN_POD_ROOT" -> testPodMountRoot)
    // Who the pod asks for a mount. Without it the engine cannot request one, and the pod
    // has no other way to reach a mounter -- which is the point.
    env should contain(
      "ACCESS_CONTROL_SERVICE_URL" -> testAccessControlServiceUrl
    )

    // Still unprivileged: the whole point of mounting out of pod.
    val privileged = Option(container.getSecurityContext).flatMap(c => Option(c.getPrivileged))
    privileged.contains(true) shouldBe false
  }

  it should "give the unit the AppCDS archive only when enabled and on the deployment's image" in {
    def build(enabled: Boolean, curatedImage: Option[String]): Pod =
      captureCreatedPod(7) { (client, cuid) =>
        new KubernetesClient(
          client,
          mountingEnabled = false,
          testAccessControlServiceUrl,
          testPodMountRoot,
          appCdsEnabled = enabled
        ).createPod(cuid, "1", "2Gi", "0", Map("JAVA_OPTS" -> "-Xmx1g"), None, curatedImage)
      }
    def javaOpts(pod: Pod): String =
      pod.getSpec.getContainers.asScala.head.getEnv.asScala
        .find(_.getName == "JAVA_OPTS")
        .get
        .getValue
    def volumes(pod: Pod): List[String] =
      Option(pod.getSpec.getVolumes).map(_.asScala.map(_.getName).toList).getOrElse(Nil)

    val withArchive = build(enabled = true, curatedImage = None)
    // Appended, so the heap size the user asked for is kept.
    javaOpts(withArchive) shouldBe
      "-Xmx1g -XX:SharedArchiveFile=/app-cds/computing-unit.jsa -Xshare:auto"
    val volume = withArchive.getSpec.getVolumes.asScala.find(_.getName == "app-cds")
    volume.get.getHostPath.getPath shouldBe KubernetesConfig.appCdsHostPath
    volume.get.getHostPath.getType shouldBe "DirectoryOrCreate"
    val mount = withArchive.getSpec.getContainers.asScala.head.getVolumeMounts.asScala
      .find(_.getName == "app-cds")
    mount.get.getMountPath shouldBe "/app-cds"
    mount.get.getReadOnly shouldBe true

    // An archive fits only the image it was built from.
    val curated = build(enabled = true, curatedImage = Some("registry/curated:1"))
    javaOpts(curated) shouldBe "-Xmx1g"
    volumes(curated) should not contain "app-cds"

    // The default: no hostPath, as before the feature existed.
    val disabled = build(enabled = false, curatedImage = None)
    javaOpts(disabled) shouldBe "-Xmx1g"
    volumes(disabled) should not contain "app-cds"
  }

  it should "mount a shared-memory volume only when a size is asked for" in {
    // /dev/shm defaults to 64Mi in Kubernetes, which is too small for the Python workers, so the
    // volume is the fix — but it must not appear when no size was requested.
    def build(shm: Option[String]): Pod =
      captureCreatedPod(6) { (client, cuid) =>
        new KubernetesClient(client).createPod(cuid, "1", "2Gi", "0", Map.empty, shm)
      }

    val withShm = build(Some("1Gi"))
    withShm.getSpec.getVolumes.asScala.map(_.getName) should contain("dshm")
    withShm.getSpec.getVolumes.asScala
      .find(_.getName == "dshm")
      .flatMap(v => Option(v.getEmptyDir))
      .map(_.getSizeLimit.toString) shouldBe Some("1Gi")

    Option(build(None).getSpec.getVolumes).map(_.asScala.map(_.getName)).getOrElse(Nil) should
      not contain "dshm"
  }

  "deletePod" should "delete the pod for the cuid inside the namespace" in {
    val name = KubernetesClient.generatePodName(8)
    val (client, podResource) = clientWithNamedPod(name, pod(8, "Running"))

    new KubernetesClient(client).deletePod(8)

    verify(podResource, times(1)).delete()
  }
}
