/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.texera.common.config

import com.typesafe.config.{Config, ConfigFactory}

object KubernetesConfig {

  private val conf: Config = ConfigFactory.parseResources("kubernetes.conf").resolve()

  val kubernetesComputingUnitEnabled: Boolean = conf.getBoolean("kubernetes.enabled")

  // Access the Kubernetes settings with environment variable fallback
  val computeUnitServiceName: String = conf.getString("kubernetes.compute-unit-service-name")
  val computeUnitPoolName: String = conf.getString("kubernetes.compute-unit-pool-name")
  val computeUnitPoolNamespace: String = conf.getString("kubernetes.compute-unit-pool-namespace")
  val computeUnitPodNamePrefix: String = conf.getString("kubernetes.compute-unit-pod-name-prefix")
  val computeUnitImageName: String = conf.getString("kubernetes.image-name")
  val computingUnitImagePullPolicy: String = conf.getString("kubernetes.image-pull-policy")

  val computeUnitPortNumber: Int = conf.getInt("kubernetes.port-num")

  val maxNumOfRunningComputingUnitsPerUser: Int =
    conf.getInt("kubernetes.max-num-of-running-computing-units-per-user")

  val computingUnitIdleCleanupEnabled: Boolean =
    conf.getBoolean("kubernetes.computing-unit-idle-cleanup-enabled")

  val computingUnitIdleTimeoutMinutes: Long =
    conf.getLong("kubernetes.computing-unit-idle-timeout-minutes")

  val computingUnitIdleCheckIntervalMinutes: Long =
    conf.getLong("kubernetes.computing-unit-idle-check-interval-minutes")

  val cpuLimitOptions: List[String] =
    conf
      .getString("kubernetes.computing-unit-cpu-limit-options")
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .toList

  val memoryLimitOptions: List[String] =
    conf
      .getString("kubernetes.computing-unit-memory-limit-options")
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .toList

  val gpuLimitOptions: List[String] =
    conf
      .getString("kubernetes.computing-unit-gpu-limit-options")
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .toList

  // GPU resource key used directly in Kubernetes resource specifications
  val gpuResourceKey: String = conf.getString("kubernetes.computing-unit-gpu-resource-key")

  // Per-user JupyterLab pods, gated independently of computing units.
  val jupyterEnabled: Boolean = conf.getBoolean("kubernetes.jupyter-enabled")
  val jupyterNamespace: String = conf.getString("kubernetes.jupyter-namespace")
  val jupyterServiceName: String = conf.getString("kubernetes.jupyter-service-name")
  val jupyterImageName: String = conf.getString("kubernetes.jupyter-image-name")
  val jupyterPortNumber: Int = conf.getInt("kubernetes.jupyter-port-num")
  val jupyterBaseUrl: String = conf.getString("kubernetes.jupyter-base-url")
  val jupyterTexeraOrigin: String = conf.getString("kubernetes.jupyter-texera-origin")
  val jupyterCpuLimit: String = conf.getString("kubernetes.jupyter-cpu-limit")
  val jupyterMemoryLimit: String = conf.getString("kubernetes.jupyter-memory-limit")

  // Browser-facing address with {uid} substituted; empty means use the in-network one.
  val jupyterPublicUrlTemplate: String =
    conf.getString("kubernetes.jupyter-public-url-template")

  // Whether the deployment opted into out-of-pod dataset mounting. When false the CU pod is
  // built exactly as it was before the feature existed -- no hostPath, no mount env -- so a
  // cluster enforcing a Pod Security Standard on the pool namespace is unaffected.
  val mounterEnabled: Boolean = conf.getBoolean("kubernetes.mounter-enabled")

  // Root of the per-node mounter's host directory. This service never talks to the mounter
  // -- access-control-service does -- but it builds the CU pod spec, and the pod's hostPath
  // must be the <root>/<cuid> subtree the mounter mounts into.
  val mounterHostRoot: String = conf.getString("kubernetes.mounter-host-root")

  // Whether computing units load their classes from the AppCDS archive the helm chart's Job
  // writes to this host directory. When false the CU pod is built as before, without hostPath.
  val appCdsEnabled: Boolean = conf.getBoolean("kubernetes.app-cds-enabled")
  val appCdsHostPath: String = conf.getString("kubernetes.app-cds-host-path")

  // See kubernetes.conf on why the uid has to be given alongside runAsNonRoot.
  val computingUnitRunAsNonRoot: Boolean =
    conf.getBoolean("kubernetes.computing-unit-run-as-non-root")
  val computingUnitRunAsUser: Long = conf.getLong("kubernetes.computing-unit-run-as-user")

}
