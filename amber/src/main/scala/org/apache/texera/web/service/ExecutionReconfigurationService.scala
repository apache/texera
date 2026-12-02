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

package org.apache.texera.web.service

import org.apache.texera.amber.core.executor.OpExecWithClassName
import org.apache.texera.amber.core.state.StateReferencing
import org.apache.texera.amber.core.storage.RepositoryMountManager
import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.core.workflow.{OperatorUpdate, PhysicalOp}
import org.apache.texera.amber.engine.architecture.coordinator.{UpdateExecutorCompleted, Workflow}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  UpdateExecutorRequest,
  WorkflowReconfigureRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.PAUSED
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.operator.udf.UdfRepositoryDirectories
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.web.SubscriptionManager
import org.apache.texera.web.model.websocket.response.ModifyLogicCompletedEvent
import org.apache.texera.web.storage.{ExecutionReconfigurationStore, ExecutionStateStore}

import java.nio.file.Path
import java.util.UUID

class ExecutionReconfigurationService(
    client: AmberClient,
    stateStore: ExecutionStateStore,
    workflow: Workflow
) extends SubscriptionManager {

  // monitors notification from the engine that a reconfiguration on a worker is completed
  registerWorkerCompletionCallback()

  // monitors the reconfiguration state (completed workers) change,
  // notifies the frontend when all workers of an operator complete reconfiguration
  registerCompletionDiffHandler()

  /**
    * Takes a change to an operator that the Dashboard Service had compiled. Changes can only come while
    * the execution is paused, and they are made when it is resumed.
    *
    * @throws IllegalStateException if the operator cannot be changed now, with why
    */
  def modifyOperator(update: OperatorUpdate): Unit =
    synchronized {
      val name = update.opId.logicalOpId.id
      def refuse(reason: String): Nothing = throw new IllegalStateException(reason)
      if (stateStore.metadataStore.getState.state != PAUSED) {
        refuse(s"Operator $name can't be changed, because the execution is not paused.")
      }
      val deployed = workflow.physicalPlan.operators.find(_.id == update.opId).getOrElse {
        refuse(s"Operator $name can't be changed, because the execution does not have it.")
      }
      if (refersToLoopVariables(deployed)) {
        refuse(
          s"Operator $name refers to loop variables, so it can't be changed during an execution."
        )
      }
      val changed = UdfRepositoryDirectories.putInto(update.applyTo(deployed), directoryOf)
      stateStore.reconfigurationStore.updateState(old =>
        old.copy(unscheduledReconfigurations = old.unscheduledReconfigurations :+ changed)
      )
    }

  /**
    * Whether the workers of `op` write loop variables into its settings. A new executor would get none
    * of those that have arrived already.
    */
  private def refersToLoopVariables(op: PhysicalOp): Boolean =
    op.opExecInitInfo match {
      case OpExecWithClassName(_, settings) =>
        !objectMapper.readTree(settings).path(StateReferencing.SIDECAR_PROPERTY).isEmpty
      case _ => false
    }

  // actually performs all reconfiguration requests the user made during pause
  // sends ModifyLogic messages to operators and workers,
  // see the Fries reconfiguration paper for the algorithm.
  // Note: the state of the old executor is not transferred to the new one:
  // UpdateExecutorRequest only carries (targetOpId, newOpExecInitInfo).
  def performReconfigurationOnResume(): Unit =
    synchronized {
      val reconfigurations = stateStore.reconfigurationStore.getState.unscheduledReconfigurations
      if (reconfigurations.isEmpty) {
        return
      }

      val reconfigurationId = UUID.randomUUID().toString
      val updateExecutorRequests = reconfigurations.map { op =>
        // An edited UDF may now name a repository, and its code already refers to the mount.
        op.repositoryMounts.foreach(mounts => ensureMounted(mounts.locators))
        UpdateExecutorRequest(op.id, op.opExecInitInfo)
      }
      dispatch(
        WorkflowReconfigureRequest(
          reconfiguration = updateExecutorRequests,
          reconfigurationId = reconfigurationId
        )
      )

      // clear all un-scheduled reconfigurations, start a new reconfiguration ID
      stateStore.reconfigurationStore.updateState(_ =>
        ExecutionReconfigurationStore(currentReconfigId = Some(reconfigurationId))
      )
    }

  // Seams for unit testing without a computing unit to mount into.
  protected def directoryOf(locator: String): Path = RepositoryMountManager.mountPointOf(locator)
  protected def ensureMounted(locators: Set[String]): Unit =
    RepositoryMountManager.ensureAllMounted(locators)

  // Seam for unit testing the dispatch path without spinning up an AmberClient.
  protected def dispatch(request: WorkflowReconfigureRequest): Unit = {
    client.coordinatorInterface.reconfigureWorkflow(request, ())
  }

  // Seam for unit testing — production wires the engine's UpdateExecutorCompleted
  // events into the reconfiguration store so the diff handler above can fire
  // ModifyLogicCompletedEvent for the frontend.
  protected def registerWorkerCompletionCallback(): Unit = {
    addSubscription(
      client.registerCallback[UpdateExecutorCompleted]((evt: UpdateExecutorCompleted) => {
        onWorkerReconfigured(evt.id)
      })
    )
  }

  // Exposed (instead of inlined in the callback) so tests can drive the
  // completion path directly.
  private[service] def onWorkerReconfigured(worker: ActorVirtualIdentity): Unit = {
    stateStore.reconfigurationStore.updateState(old =>
      old.copy(completedReconfigurations = old.completedReconfigurations + worker)
    )
  }

  // Seam for unit testing — the diff handler dereferences workflow.physicalPlan
  // to map worker → logical op, which makes constructing a service in tests
  // require a full Workflow. Tests override to no-op.
  protected def registerCompletionDiffHandler(): Unit = {
    addSubscription(
      stateStore.reconfigurationStore.registerDiffHandler((oldState, newState) => {
        if (
          oldState.completedReconfigurations != newState.completedReconfigurations
          && oldState.currentReconfigId == newState.currentReconfigId
        ) {
          val diff = newState.completedReconfigurations -- oldState.completedReconfigurations
          val newlyCompletedOps = diff
            .map(workerId => workflow.physicalPlan.getPhysicalOpByWorkerId(workerId).id)
            .map(opId => opId.logicalOpId.id)
          if (newlyCompletedOps.nonEmpty) {
            List(ModifyLogicCompletedEvent(newlyCompletedOps.toList))
          } else {
            List()
          }
        } else {
          List()
        }
      })
    )
  }
}
