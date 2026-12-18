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

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.storage.FileResolver
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.engine.architecture.coordinator.{CoordinatorConfig, Workflow}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.EmptyRequest
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.common.Utils
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.engine.common.executionruntimestate.ExecutionMetadataStore
import org.apache.texera.web.model.websocket.event.{
  TexeraWebSocketEvent,
  WorkflowErrorEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.model.websocket.request.WorkflowExecuteRequest
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.storage.ExecutionStateStore
import org.apache.texera.web.storage.ExecutionStateStore.updateWorkflowState
import org.apache.texera.web.{ComputingUnitMaster, SubscriptionManager, WebsocketInput}
import org.apache.texera.common.compiler.{CompilationErrorHandling, WorkflowCompiler}

import java.net.URI
import scala.collection.mutable

object WorkflowExecutionService {
  def getLatestExecutionId(
      workflowId: WorkflowIdentity,
      computingUnitId: Int
  ): Option[ExecutionIdentity] = {
    WorkflowExecutionsResource
      .getLatestExecutionID(workflowId.id.toInt, computingUnitId)
      .map(eid => new ExecutionIdentity(eid.longValue()))
  }
}

class WorkflowExecutionService(
    coordinatorConfig: CoordinatorConfig,
    val workflowContext: WorkflowContext,
    resultService: ExecutionResultService,
    request: WorkflowExecuteRequest,
    val executionStateStore: ExecutionStateStore,
    errorHandler: Throwable => Unit,
    uid: Integer,
    userEmailOpt: Option[String],
    sessionUri: URI,
    // Frees the run's slot in the computing unit's execution queue, once the run ends or is torn
    // down; calls after the first do nothing.
    releaseSlot: () => Unit = () => ()
) extends SubscriptionManager
    with LazyLogging {

  // Free the run's slot once it ends, however it ends.
  addSubscription(
    executionStateStore.metadataStore.getStateObservable
      .filter((state: ExecutionMetadataStore) => ends(state.state))
      .firstElement()
      .subscribe((_: ExecutionMetadataStore) => releaseSlot())
  )

  // Wire error/state reporting first, before any other construction work, so a
  // fatalErrors update (recorded by errorHandler) always has an emitter.
  // Construction itself does no external work and cannot throw; the throwing
  // work lives in executeWorkflow(), whose failures reach the UI through this
  // same handler.
  addSubscription(
    executionStateStore.metadataStore.registerDiffHandler((oldState, newState) => {
      val outputEvents = new mutable.ArrayBuffer[TexeraWebSocketEvent]()

      if (newState.state != oldState.state || newState.isRecovering != oldState.isRecovering) {
        outputEvents.append(createStateEvent(newState))
      }

      if (newState.fatalErrors != oldState.fatalErrors) {
        outputEvents.append(WorkflowErrorEvent(newState.fatalErrors))
      }

      outputEvents
    })
  )

  workflowContext.workflowSettings = request.workflowSettings
  val wsInput = new WebsocketInput(errorHandler)

  private def createStateEvent(state: ExecutionMetadataStore): WorkflowStateEvent = {
    if (state.isRecovering && state.state != COMPLETED) {
      WorkflowStateEvent("Recovering")
    } else {
      WorkflowStateEvent(Utils.aggregatedStateToString(state.state))
    }
  }

  var workflow: Workflow = _

  // Runtime starts from here:
  logger.info("Initialing an AmberClient, runtime starting...")
  var client: AmberClient = _
  var executionReconfigurationService: ExecutionReconfigurationService = _
  var executionStatsService: ExecutionStatsService = _
  var executionRuntimeService: ExecutionRuntimeService = _
  var executionConsoleService: ExecutionConsoleService = _

  // Returns Some(err) when setup fails synchronously (e.g. compilation) after the
  // failure has already been surfaced to the UI via errorHandler, so the caller can
  // mark its still-open setup span; None once the run has started, after which
  // runtime failures arrive asynchronously through errorHandler and belong to later
  // execution work rather than this setup.
  def executeWorkflow(): Option[Throwable] =
    try {
      val compilationResult = new WorkflowCompiler(workflowContext, FileResolver.forUser(uid))
        .compile(request.logicalPlan, CompilationErrorHandling.Strict)
      workflow = Workflow.fromCompilationResult(workflowContext, compilationResult)
      client = ComputingUnitMaster.createAmberRuntime(
        workflow.context,
        workflow.physicalPlan,
        coordinatorConfig,
        errorHandler
      )
      startEngine()
      None
    } catch {
      case err: Throwable =>
        failToStart(err)
        Some(err)
    }

  /**
    * Reports that the run failed to start, once its engine, if it has one, is stopped: nothing else
    * would stop the engine of a run that never got going, and until it stops the run keeps its slot
    * in the computing unit's execution queue.
    */
  private[service] def failToStart(err: Throwable): Unit = {
    if (client != null) client.shutdown()
    errorHandler(err)
  }

  private def startEngine(): Unit = {
    executionReconfigurationService =
      new ExecutionReconfigurationService(client, executionStateStore, workflow)
    executionStatsService = new ExecutionStatsService(client, executionStateStore, workflow.context)
    executionRuntimeService = new ExecutionRuntimeService(
      client,
      executionStateStore,
      wsInput,
      executionReconfigurationService,
      coordinatorConfig.faultToleranceConfOpt,
      workflowContext.workflowId.id,
      request.emailNotificationEnabled,
      userEmailOpt,
      sessionUri
    )
    executionConsoleService =
      new ExecutionConsoleService(client, executionStateStore, wsInput, workflow.context)

    logger.info("Starting the workflow execution.")
    resultService.attachToExecution(
      workflow.context.executionId,
      executionStateStore,
      workflow.physicalPlan,
      client
    )
    executionStateStore.metadataStore.updateState(metadataStore =>
      updateWorkflowState(READY, metadataStore)
        .withFatalErrors(Seq.empty)
    )
    executionStateStore.statsStore.updateState(stats =>
      stats.withStartTimeStamp(System.currentTimeMillis())
    )
    client.coordinatorInterface
      .startWorkflow(EmptyRequest(), ())
      .onFailure(failToStart)
      .onSuccess(resp =>
        executionStateStore.metadataStore.updateState(metadataStore =>
          if (metadataStore.state != FAILED) {
            updateWorkflowState(resp.workflowState, metadataStore)
          } else {
            metadataStore
          }
        )
      )
  }

  /** Whether the run's engine has stopped, or never started. */
  private def engineStopped: Boolean = client == null || client.isShutDown

  /**
    * Whether the run has ended, however it ended. A FAILED that a callback's error reports while
    * the engine runs on is no end: the engine still holds its resources.
    */
  def hasEnded: Boolean = ends(executionStateStore.metadataStore.getState.state)

  private def ends(state: WorkflowAggregatedState): Boolean =
    ExecutionStateStore.isTerminal(state) && (state != FAILED || engineStopped)

  @volatile private var tornDown = false

  /** Whether the run was torn down, after which its state stores forward nothing to clients. */
  def isTornDown: Boolean = tornDown

  override def unsubscribeAll(): Unit = {
    tornDown = true
    try {
      // The engine is shut down even if a subscription fails to dispose: its slot is freed below.
      try super.unsubscribeAll()
      finally {
        if (client != null) {
          // runtime created; its services may not be, if executeWorkflow failed in between
          client.shutdown()
          Seq(
            executionRuntimeService,
            executionConsoleService,
            executionStatsService,
            executionReconfigurationService
          ).filter(_ != null).foreach(_.unsubscribeAll())
        }
      }
    } finally {
      // Torn down without reaching a final state: a newer run replaced it, or nobody watched it
      // while it was paused and its workflow was cleaned up.
      releaseSlot()
    }
  }

}
