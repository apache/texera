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

package org.apache.texera.amber.engine.architecture.scheduling.config

import org.apache.texera.common.config.ApplicationConfig
import org.apache.texera.amber.core.executor.OperatorInputs
import org.apache.texera.amber.core.storage.{CatalogSignIn, ExecutionNamespace, ExecutionSignIn}
import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.util.VirtualIdentityUtils
import org.apache.texera.service.util.LargeBinaryManager

case object WorkerConfig {
  def generateWorkerConfigs(
      physicalOp: PhysicalOp,
      cuid: Option[Int] = None
  ): List[WorkerConfig] = {
    val workerCount = if (physicalOp.parallelizable) {
      physicalOp.suggestedWorkerNum match {
        // Keep suggested number of workers
        case Some(num) => num
        // If no suggested number, use default value
        case None => ApplicationConfig.numWorkerPerOperatorByDefault
      }
    } else {
      // Non parallelizable operator has only 1 worker
      1
    }

    lazy val largeBinaryBaseUri = LargeBinaryManager.baseUriForExecution(physicalOp.executionId.id)
    lazy val catalogSignIn =
      CatalogSignIn.ofExecution(ExecutionNamespace.nameOf(physicalOp.executionId))
    List.tabulate(workerCount)(idx =>
      WorkerConfig(
        VirtualIdentityUtils.createWorkerIdentity(physicalOp.workflowId, physicalOp.id, idx),
        pveName = physicalOp.pveName,
        cuid = cuid,
        largeBinaryBaseUri = largeBinaryBaseUri,
        catalogSignIn = catalogSignIn
      )
    )
  }
}

case class WorkerConfig(
    workerId: ActorVirtualIdentity,
    pveName: String = "",
    cuid: Option[Int] = None,
    // Coordinator-named, execution-scoped base URI under which this worker's large binaries
    // live; create() appends a unique suffix. Empty when large binaries are unconfigured.
    largeBinaryBaseUri: String = "",
    // What the operator reads from outside the execution, which the worker gets when it is created
    // (see ExecutorDeployment). Links are secrets, so they are in no message, which can be logged.
    inputs: OperatorInputs = OperatorInputs(),
    // Who this worker signs in to the Iceberg catalog as: its execution. None where nobody signs in.
    catalogSignIn: Option[ExecutionSignIn] = None
)
