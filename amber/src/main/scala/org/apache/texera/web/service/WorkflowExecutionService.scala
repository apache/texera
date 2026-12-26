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
import org.apache.texera.amber.core.workflow.{
  ExecutablePhysicalPlan,
  PhysicalPlanSerde,
  WorkflowContext
}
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
import org.apache.texera.common.compiler.{CompilationMode, WorkflowCompiler}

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

  /**
    * The context that a computing unit executes `plan` in. The plan is not made for a particular
    * unit, so the unit adds its own id, which its Python environments are found by.
    */
  def contextOf(plan: ExecutablePhysicalPlan, computingUnitId: Option[Int]): WorkflowContext = {
    // A pattern, so that a new field of the plan fails to compile until it is passed on here.
    val ExecutablePhysicalPlan(workflowId, executionId, settings, warehouse, matchedResults, _) =
      plan
    new WorkflowContext(
      workflowId,
      executionId,
      settings,
      computingUnitId,
      warehouse,
      matchedResults
    )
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
    // Frees the run's slot in the execution queue when the run ends or is torn down. Idempotent.
    releaseSlot: () => Unit = () => ()
) extends SubscriptionManager
    with LazyLogging {

  // Free the slot when the run reaches a final state.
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
  def executeWorkflow(): Option[Throwable] = {
    val repositoryVersionResolver = FileResolver.repositoryVersionResolverForUser(uid)
    try {
      val compiled = new WorkflowCompiler(
        workflowContext,
        CompilationMode.Execution(FileResolver.forUser(uid), repositoryVersionResolver)
      ).compile(request.logicalPlan)
      val planJson = PhysicalPlanSerde.serialize(compiled.executablePhysicalPlanOrThrow)
      // The engine executes the deserialized plan, and not the one that was compiled, so that a
      // service can later compile the plan and send it here (#5012).
      val plan = PhysicalPlanSerde.deserialize(planJson)
      workflow = Workflow(
        WorkflowExecutionService.contextOf(plan, workflowContext.cuid),
        compiled.logicalPlan,
        plan.physicalPlan
      )
    } catch {
      case err: Throwable =>
        // stop here: `workflow` is still null, so falling through would NPE
        // below and mask the reported compilation error
        errorHandler(err)
        return Some(err)
    }

    client = createAmberRuntime()
    executionReconfigurationService = new ExecutionReconfigurationService(
      client,
      executionStateStore,
      workflow,
      repositoryVersionResolver
    )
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
      .onFailure(err => {
        failToStart(err)
      })
      .onSuccess(resp =>
        executionStateStore.metadataStore.updateState(metadataStore =>
          if (metadataStore.state != FAILED) {
            updateWorkflowState(resp.workflowState, metadataStore)
          } else {
            metadataStore
          }
        )
      )
    None
  }

  // Seam for unit testing without an engine to start.
  protected def createAmberRuntime(): AmberClient =
    ComputingUnitMaster.createAmberRuntime(
      workflow.context,
      workflow.physicalPlan,
      coordinatorConfig,
      errorHandler
    )

  /**
    * Stops the engine, if created, then reports the start failure. Nothing else stops the engine of
    * a run that never started, and the slot is held until the engine stops.
    */
  private[service] def failToStart(err: Throwable): Unit = {
    if (client != null) client.shutdown()
    errorHandler(err)
  }

  /** Whether the engine has stopped or was never created. */
  private def engineStopped: Boolean = client == null || client.isShutDown

  /**
    * Whether the run reached a final state. FAILED counts only once the engine has stopped: a
    * callback error can mark a run FAILED while its engine keeps running and holding resources.
    */
  def hasEnded: Boolean = ends(executionStateStore.metadataStore.getState.state)

  private def ends(state: WorkflowAggregatedState): Boolean =
    state match {
      case COMPLETED | KILLED | TERMINATED => true
      case FAILED                          => engineStopped
      case _                               => false
    }

  @volatile private var tornDown = false

  /** Whether the run was torn down; after that its state stores send nothing to clients. */
  def isTornDown: Boolean = tornDown

  override def unsubscribeAll(): Unit = {
    tornDown = true
    try {
      super.unsubscribeAll()
      if (client != null) {
        // runtime created
        client.shutdown()
        // Some are null if the setup failed part-way.
        Seq(
          executionRuntimeService,
          executionConsoleService,
          executionStatsService,
          executionReconfigurationService
        ).filter(_ != null).foreach(_.unsubscribeAll())
      }
    } finally {
      // For a run torn down before a final state: replaced by a newer run, or cleaned up while
      // paused with no session open.
      releaseSlot()
    }
  }

}
