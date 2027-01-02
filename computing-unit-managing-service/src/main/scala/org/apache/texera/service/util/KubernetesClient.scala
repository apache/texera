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

import io.fabric8.kubernetes.api.model._
import io.fabric8.kubernetes.api.model.metrics.v1beta1.PodMetrics
import io.fabric8.kubernetes.client.KubernetesClientBuilder
import org.apache.texera.common.config.{EnvironmentalVariable, KubernetesConfig}

import scala.jdk.CollectionConverters._

/**
  * Thin wrapper over the fabric8 Kubernetes client. The production singleton is the companion
  * object below, bound to a real in-cluster client. The fabric8 client is a constructor
  * parameter (not a mutable global) so tests can construct an instance backed by a stubbed
  * client and exercise the passthrough wrappers without a live cluster.
  */
class KubernetesClient(
    client: io.fabric8.kubernetes.client.KubernetesClient,
    // A constructor parameter rather than a direct KubernetesConfig read, so the spec can
    // build a pod both ways: the mount contract below is security- and scheduling-sensitive
    // and needs asserting on, but the default must stay the PodSecurity-safe one.
    mountingEnabled: Boolean = KubernetesConfig.mounterEnabled,
    // By-name: only a deployment that opted into mounting has to supply these.
    accessControlServiceUrl: => String =
      MountingEnv.required(EnvironmentalVariable.ENV_ACCESS_CONTROL_SERVICE_URL),
    podMountRoot: => String = MountingEnv.required(EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT),
    // A constructor parameter for the same reason as mountingEnabled: it adds a hostPath.
    appCdsEnabled: Boolean = KubernetesConfig.appCdsEnabled
) {

  // Where a unit sees the archive directory, and the file the chart's Job writes into it.
  private val appCdsMountPath = "/app-cds"
  private val appCdsArchive = s"$appCdsMountPath/computing-unit.jsa"

  private val namespace: String = KubernetesConfig.computeUnitPoolNamespace
  private val podNamePrefix = KubernetesConfig.computeUnitPodNamePrefix

  // The unit's own container. A pod can carry others, such as a Linkerd proxy sidecar, so
  // usage and limits are read from this one by name.
  val ComputeUnitContainerName: String = "computing-unit-master"

  def generatePodURI(cuid: Int): String = {
    s"${generatePodName(cuid)}.${KubernetesConfig.computeUnitServiceName}.$namespace.svc.cluster.local:${KubernetesConfig.computeUnitPortNumber}"
  }

  def generatePodName(cuid: Int): String = s"$podNamePrefix-$cuid"

  def podExists(cuid: Int): Boolean = {
    getPodByName(generatePodName(cuid)).isDefined
  }

  def getPodByName(podName: String): Option[Pod] = {
    Option(client.pods().inNamespace(namespace).withName(podName).get())
  }

  /**
    * Status snapshot of every pod in the namespace, keyed by pod name, in one call — so a bulk
    * listing avoids a per-unit lookup. Unfiltered so callers can test a unit's presence by its
    * pod-name key; a pod with no status yet maps to an empty snapshot but still appears.
    */
  def getAllPodStatusSnapshots: Map[String, PodStatusSnapshot] =
    snapshotsByPodName(client.pods().inNamespace(namespace).list().getItems.asScala)

  /** Pure fabric8 -> map transform; the per-pod extraction is [[PodStatusSnapshot.fromPod]]. */
  private[util] def snapshotsByPodName(pods: Iterable[Pod]): Map[String, PodStatusSnapshot] =
    pods
      .map(pod => pod.getMetadata.getName -> PodStatusSnapshot.fromPod(pod))
      .toMap

  // The computing unit container's resource usage as a metric -> value map.
  private def containerUsage(podMetrics: PodMetrics): Map[String, String] =
    podMetrics.getContainers.asScala
      .find(_.getName == ComputeUnitContainerName)
      .map(_.getUsage.asScala.map { case (metric, value) => metric -> value.toString }.toMap)
      .getOrElse(Map.empty)

  /** Pure fabric8 -> map transform over the raw per-pod metrics items. */
  private[util] def metricsByPodName(
      items: Iterable[PodMetrics]
  ): Map[String, Map[String, String]] =
    items.map(podMetrics => podMetrics.getMetadata.getName -> containerUsage(podMetrics)).toMap

  // One namespace-wide metrics call, returning the raw per-pod items.
  private def fetchPodMetricsItems(): Iterable[PodMetrics] =
    client.top().pods().metrics(namespace).getItems.asScala

  /**
    * CPU/memory of every pod in the namespace, keyed by pod name, in one call — the bulk
    * counterpart to the single-unit lookup.
    */
  def getAllPodMetrics: Map[String, Map[String, String]] =
    metricsByPodName(fetchPodMetricsItems())

  /**
    * Needs the chart's cluster-capacity ClusterRole, since nodes and every namespace's pods are
    * cluster-scoped. The API server drops finished pods so they are not shipped, and
    * `ClusterCapacity` skips them too.
    */
  def getClusterCapacity: ClusterCapacity =
    ClusterCapacity.fromNodesAndPods(
      client.nodes().list().getItems.asScala,
      client
        .pods()
        .inAnyNamespace()
        .withoutField("status.phase", "Succeeded")
        .withoutField("status.phase", "Failed")
        .list()
        .getItems
        .asScala,
      KubernetesConfig.gpuResourceKey
    )

  def getPodMetrics(cuid: Int): Map[String, String] = {
    val targetPodName = generatePodName(cuid)
    fetchPodMetricsItems()
      .collectFirst {
        case podMetrics if podMetrics.getMetadata.getName == targetPodName =>
          containerUsage(podMetrics)
      }
      .getOrElse(Map.empty[String, String])
  }

  def getPodLimits(cuid: Int): Map[String, String] = {
    getPodByName(generatePodName(cuid))
      .flatMap { pod =>
        pod.getSpec.getContainers.asScala.find(_.getName == ComputeUnitContainerName).map {
          container =>
            val limitsMap = container.getResources.getLimits.asScala.map {
              case (key, value) => key -> value.toString
            }.toMap

            limitsMap
        }
      }
      .getOrElse(Map.empty[String, String])
  }

  def createPod(
      cuid: Int,
      cpuLimit: String,
      memoryLimit: String,
      gpuLimit: String,
      envVars: Map[String, Any],
      shmSize: Option[String] = None,
      /** A curated image to run instead of the deployment's own. */
      curatedImage: Option[String] = None
  ): Pod = {
    val podName = generatePodName(cuid)
    if (getPodByName(podName).isDefined) {
      throw new Exception(s"Pod with cuid $cuid already exists")
    }

    // The archive is built from the deployment's own image and fits no other, so a curated
    // image goes without it. -Xshare:auto starts the JVM as before when the archive is
    // missing on this node or was built from another image.
    val useAppCds = appCdsEnabled && curatedImage.isEmpty
    val podEnvVars =
      if (!useAppCds) envVars
      else {
        val javaOpts = envVars.get(EnvironmentalVariable.ENV_JAVA_OPTS).map(_.toString).toList
        envVars.updated(
          EnvironmentalVariable.ENV_JAVA_OPTS,
          (javaOpts :+ s"-XX:SharedArchiveFile=$appCdsArchive -Xshare:auto")
            .mkString(" ")
        )
      }

    val baseEnv = podEnvVars.map {
      case (key, value) =>
        new EnvVarBuilder().withName(key).withValue(value.toString).build()
    }.toList

    // Which CU this is, where its propagated mounts show up, and who to ask for one. The
    // pod is deliberately not given the mounter's address: only an authenticated platform
    // caller may request a mount, so the address would be of no use to code running here
    // except to probe the node's privileged mounter.
    lazy val inPodMountRoot = podMountRoot
    val mounterEnv =
      if (!mountingEnabled) Nil
      else
        List(
          new EnvVarBuilder()
            .withName(EnvironmentalVariable.ENV_CU_ID)
            .withValue(cuid.toString)
            .build(),
          new EnvVarBuilder()
            .withName(EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT)
            .withValue(inPodMountRoot)
            .build(),
          new EnvVarBuilder()
            .withName(EnvironmentalVariable.ENV_ACCESS_CONTROL_SERVICE_URL)
            .withValue(accessControlServiceUrl)
            .build()
        )

    val envList = (baseEnv ++ mounterEnv).asJava

    // Setup the resource requirements
    val resourceBuilder = new ResourceRequirementsBuilder()
      .addToLimits("cpu", new Quantity(cpuLimit))
      .addToLimits("memory", new Quantity(memoryLimit))

    // Only add GPU resources if the requested amount is greater than 0
    if (gpuLimit != "0") {
      // Use the configured GPU resource key directly
      resourceBuilder.addToLimits(KubernetesConfig.gpuResourceKey, new Quantity(gpuLimit))
    }

    // Build the pod with metadata
    val podBuilder = new PodBuilder()
      .withNewMetadata()
      .withName(podName)
      .withNamespace(namespace)
      .addToLabels("type", "computing-unit")
      .addToLabels("cuid", cuid.toString)
      .addToLabels("name", podName)

    // Start building the pod spec
    val specBuilder = podBuilder
      .endMetadata()
      .withNewSpec()

    val runtimeClassOpt: Option[String] = if (gpuLimit != "0") {
      sys.env.get("KUBERNETES_COMPUTING_UNIT_RUNTIME_CLASS_GPU").filter(_.nonEmpty)
    } else {
      sys.env.get("KUBERNETES_COMPUTING_UNIT_RUNTIME_CLASS_CPU").filter(_.nonEmpty)
    }

    runtimeClassOpt.foreach { runtimeClass =>
      specBuilder.withRuntimeClassName(runtimeClass)
    }

    val containerBuilder = specBuilder
      .addNewContainer()
      .withName(ComputeUnitContainerName)
      .withImage(curatedImage.getOrElse(KubernetesConfig.computeUnitImageName))
      .withImagePullPolicy(KubernetesConfig.computingUnitImagePullPolicy)
      .addNewPort()
      .withContainerPort(KubernetesConfig.computeUnitPortNumber)
      .endPort()
      .withEnv(envList)
      .withResources(resourceBuilder.build())

    // A curated image was supplied by an administrator and reviewed by nobody, so a unit
    // started from one is pinned to a non-root user with no way to regain privilege.
    //
    // Curated images only. The deployment's own image is its operator's choice, and one
    // that has replaced it with an image needing root would break on upgrade.
    if (curatedImage.isDefined && KubernetesConfig.computingUnitRunAsNonRoot) {
      containerBuilder
        .withNewSecurityContext()
        .withRunAsNonRoot(true)
        .withRunAsUser(KubernetesConfig.computingUnitRunAsUser)
        .withAllowPrivilegeEscalation(false)
        .withNewCapabilities()
        .withDrop("ALL")
        .endCapabilities()
        .endSecurityContext()
    }

    // The FUSE mount is performed by the per-node texera-mounter (privileged), not here,
    // so this pod stays UNPRIVILEGED. It only *receives* the mount via HostToContainer
    // propagation from a host directory scoped to this CU id (see the hostPath volume below).
    if (mountingEnabled) {
      containerBuilder
        .addNewVolumeMount()
        .withName("texera-mounts")
        .withMountPath(inPodMountRoot)
        .withMountPropagation("HostToContainer")
        .endVolumeMount()
    }

    // If shmSize requested, mount /dev/shm
    shmSize.foreach { _ =>
      containerBuilder
        .addNewVolumeMount()
        .withName("dshm")
        .withMountPath("/dev/shm")
        .endVolumeMount()
    }

    if (useAppCds) {
      containerBuilder
        .addNewVolumeMount()
        .withName("app-cds")
        .withMountPath(appCdsMountPath)
        .withReadOnly(true)
        .endVolumeMount()
    }

    containerBuilder.endContainer()

    // Add tmpfs volume if needed
    shmSize.foreach { size =>
      specBuilder
        .addNewVolume()
        .withName("dshm")
        .withEmptyDir(
          new EmptyDirVolumeSourceBuilder()
            .withMedium("Memory")
            .withSizeLimit(new Quantity(size))
            .build()
        )
        .endVolume()
    }

    // Per-CU host directory the mounter mounts into (DirectoryOrCreate so it exists
    // before the mounter mounts). Scoped by cuid so a CU can only ever see its own mounts.
    // Guarded because `baseline` and `restricted` forbid hostPath: on a cluster enforcing
    // either on the pool namespace, an unconditional one makes every CU pod unschedulable.
    if (mountingEnabled) {
      specBuilder
        .addNewVolume()
        .withName("texera-mounts")
        .withNewHostPath()
        .withPath(s"${KubernetesConfig.mounterHostRoot}/$cuid")
        .withType("DirectoryOrCreate")
        .endHostPath()
        .endVolume()
    }

    // DirectoryOrCreate, so a unit still schedules on a node the archive Job never ran on.
    if (useAppCds) {
      specBuilder
        .addNewVolume()
        .withName("app-cds")
        .withNewHostPath()
        .withPath(KubernetesConfig.appCdsHostPath)
        .withType("DirectoryOrCreate")
        .endHostPath()
        .endVolume()
    }

    val pod = specBuilder
      .withHostname(podName)
      .withSubdomain(KubernetesConfig.computeUnitServiceName)
      .endSpec()
      .build()

    client.resource(pod).inNamespace(namespace).create()
  }

  def deletePod(cuid: Int): Unit = {
    client.pods().inNamespace(namespace).withName(generatePodName(cuid)).delete()
  }
}

/** Production singleton bound to a real in-cluster fabric8 client. */
object KubernetesClient
    extends KubernetesClient(
      new KubernetesClientBuilder().build(),
      // Passed explicitly: a companion object extending its companion class may not rely on
      // the class's default constructor arguments.
      KubernetesConfig.mounterEnabled,
      MountingEnv.required(EnvironmentalVariable.ENV_ACCESS_CONTROL_SERVICE_URL),
      MountingEnv.required(EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT),
      KubernetesConfig.appCdsEnabled
    )

private object MountingEnv {

  /** Passed straight through to the pod, so the chart is the only place these are written. */
  def required(variable: String): String =
    EnvironmentalVariable
      .get(variable)
      .getOrElse(
        throw new IllegalStateException(s"Mounting is enabled but $variable is unset.")
      )
}
