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

import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.texera.amber.core.state.StateReferencing.literalReferences
import org.apache.texera.amber.core.storage.{RepositoryMountManager, RepositoryVersionResolver}
import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.engine.architecture.coordinator.{UpdateExecutorCompleted, Workflow}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  UpdateExecutorRequest,
  WorkflowReconfigureRequest
}
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.udf.UdfUiParameterSupport
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.web.SubscriptionManager
import org.apache.texera.web.model.websocket.event.TexeraWebSocketEvent
import org.apache.texera.web.model.websocket.request.ModifyLogicRequest
import org.apache.texera.web.model.websocket.response.{
  ModifyLogicCompletedEvent,
  ModifyLogicResponse
}
import org.apache.texera.web.storage.{ExecutionReconfigurationStore, ExecutionStateStore}

import java.util.UUID
import scala.util.{Failure, Success, Try}

class ExecutionReconfigurationService(
    client: AmberClient,
    stateStore: ExecutionStateStore,
    workflow: Workflow,
    // looks up the datasets and models that a changed UDF names
    repositoryVersionResolver: RepositoryVersionResolver
) extends SubscriptionManager {

  // monitors notification from the engine that a reconfiguration on a worker is completed
  registerWorkerCompletionCallback()

  // monitors the reconfiguration state (completed workers) change,
  // notifies the frontend when all workers of an operator complete reconfiguration
  registerCompletionDiffHandler()

  // handles reconfigure workflow logic from frontend
  // validate the modify logic request and notifies the frontend
  // reconfigurations can only come when the workflow is paused,
  // they are not actually performed until the workflow is resumed
  def modifyOperatorLogic(modifyLogicRequest: ModifyLogicRequest): TexeraWebSocketEvent = {
    val newOp = modifyLogicRequest.operator
    val opId = newOp.operatorIdentifier
    val currentOp = workflow.logicalPlan.getOperator(opId)
    if (refersToLoopVariables(currentOp) || refersToLoopVariables(newOp)) {
      ModifyLogicResponse(
        opId.id,
        isValid = false,
        s"${currentOp.operatorInfo.userFriendlyName} refers to loop variables, so it can't be " +
          "changed while the workflow runs."
      )
    } else {
      // An operator that throws instead of returning Failure, such as one without a
      // runtimeReconfiguration override, is reported as a rejected edit the same way.
      val reconfiguredPhysicalOp =
        Try {
          val workflowId = workflow.context.workflowId
          val executionId = workflow.context.executionId
          val reconfiguration =
            currentOp.runtimeReconfiguration(workflowId, executionId, currentOp, newOp)
          newOp match {
            // A UDF is built twice. runtimeReconfiguration says whether it can be changed, and
            // builds it, but knows nothing of datasets and models, which only UDFs have. So the
            // versions that the changed UDF names are looked up here, and it is built again to
            // read those.
            case udf: UdfUiParameterSupport =>
              reconfiguration.map {
                case (_, stateTransferFunc) =>
                  val locators = udf.resolveRepositoryVersions(repositoryVersionResolver)
                  (udf.getPhysicalOp(workflowId, executionId, locators), stateTransferFunc)
              }
            case _ => reconfiguration
          }
        }.flatten
      reconfiguredPhysicalOp match {
        case Failure(exception) =>
          val reason = Option(exception.getMessage).getOrElse(exception.toString)
          ModifyLogicResponse(opId.id, isValid = false, reason)
        case Success(op) => {
          stateStore.reconfigurationStore.updateState(old =>
            old.copy(unscheduledReconfigurations = old.unscheduledReconfigurations :+ op)
          )
          ModifyLogicResponse(opId.id, isValid = true, "")
        }
      }
    }
  }

  /**
    * Whether `op`, in the deployed operator's place, refers to loop variables: its sidecar names
    * one (the compiler's final one on the deployed operator, the parse's typed ones on an edit),
    * or it sits inside a loop block and holds a whole-string `$name`. The rebuilt executor would
    * parse the placeholders after the loop state that writes them into its setting has arrived
    * (`OperatorExecutor.registerState`), so nothing would ever set them.
    */
  private def refersToLoopVariables(op: LogicalOp): Boolean =
    op.stateReferences.nonEmpty || (
      workflow.logicalPlan.operatorsInsideLoopBlocks.contains(op.operatorIdentifier) &&
        literalReferences(objectMapper.valueToTree[ObjectNode](op)).nonEmpty
    )

  // actually performs all reconfiguration requests the user made during pause
  // sends ModifyLogic messages to operators and workers,
  // see the Fries reconfiguration paper for the algorithm.
  // Note: StateTransferFunc is currently not threaded through to the engine —
  // the new UpdateExecutorRequest only carries (targetOpId, newOpExecInitInfo).
  def performReconfigurationOnResume(): Unit = {
    val reconfigurations = stateStore.reconfigurationStore.getState.unscheduledReconfigurations
    if (reconfigurations.isEmpty) {
      return
    }

    val reconfigurationId = UUID.randomUUID().toString
    val updateExecutorRequests = reconfigurations.map {
      case (op, _) =>
        // An edited UDF may now name a repository, and its code reads from the mount.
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

  // Seam for unit testing without a computing unit to mount into.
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
