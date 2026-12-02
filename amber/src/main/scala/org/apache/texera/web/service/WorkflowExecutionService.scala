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
import org.apache.texera.amber.core.virtualidentity.{
  EmbeddedControlMessageIdentity,
  ExecutionIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{ExecutionPlan, PhysicalPlanCodec, WorkflowContext}
import org.apache.texera.amber.engine.architecture.coordinator.{CoordinatorConfig, Workflow}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.EmptyRequest
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.{
  FaultToleranceConfig,
  StateRestoreConfig
}
import org.apache.texera.amber.engine.common.Utils
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.engine.common.executionruntimestate.ExecutionMetadataStore
import org.apache.texera.amber.operator.udf.UdfRepositoryDirectories
import org.apache.texera.web.model.websocket.event.{
  TexeraWebSocketEvent,
  WorkflowErrorEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.storage.ExecutionStateStore
import org.apache.texera.web.storage.ExecutionStateStore.updateWorkflowState
import org.apache.texera.web.{ComputingUnitMaster, SubscriptionManager, WebsocketInput}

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
    * The execution that the text of a plan describes, as this computing unit executes it. The plan
    * is not made for a particular unit, so the unit adds its own id, which its Python environments
    * are found by, and the directories that it mounts datasets and models at.
    *
    * @throws IllegalArgumentException if the text is not a plan that this version can execute
    */
  def readPlan(text: String, computingUnitId: Option[Int]): ExecutionPlan = {
    val execution = PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(text))
    execution.context.cuid = computingUnitId
    val operators = execution.plan.operators.map(UdfRepositoryDirectories.putInto(_))
    execution.copy(plan = execution.plan.copy(operators = operators))
  }
}

/**
  * One execution on this computing unit.
  *
  * @param errorHandler  is told what goes wrong once the execution has started
  * @param emailNotifier tells the user about the status of the execution; None if they do not want it
  */
class WorkflowExecutionService(
    execution: ExecutionPlan,
    resultService: ExecutionResultService,
    val executionStateStore: ExecutionStateStore,
    errorHandler: Throwable => Unit,
    emailNotifier: Option[EmailNotifier] = None
) extends SubscriptionManager
    with LazyLogging {

  val workflowContext: WorkflowContext = execution.context
  val workflow: Workflow = Workflow(execution.context, execution.plan)

  private val coordinatorConfig = CoordinatorConfig.default.copy(
    stateRestoreConfOpt = execution.replay.map(replay =>
      StateRestoreConfig(
        readFrom = replay.logLocation,
        replayDestination = EmbeddedControlMessageIdentity(replay.interaction)
      )
    ),
    faultToleranceConfOpt = execution.replayLog.map(FaultToleranceConfig)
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

  val wsInput = new WebsocketInput(errorHandler)

  private def createStateEvent(state: ExecutionMetadataStore): WorkflowStateEvent = {
    val name =
      if (state.isRecovering && state.state != COMPLETED) "Recovering"
      else Utils.aggregatedStateToString(state.state)
    WorkflowStateEvent(name, Some(workflowContext.executionId.id))
  }

  // Runtime starts from here:
  logger.info("Initialing an AmberClient, runtime starting...")
  var client: AmberClient = _
  var executionReconfigurationService: ExecutionReconfigurationService = _
  var executionStatsService: ExecutionStatsService = _
  var executionRuntimeService: ExecutionRuntimeService = _
  var executionConsoleService: ExecutionConsoleService = _

  /**
    * Sets the engine up and has it start the execution. This throws what goes wrong with the setup.
    * What goes wrong after that is told to `errorHandler`.
    */
  def executeWorkflow(): Unit = {
    client = createAmberRuntime(coordinatorConfig)
    executionReconfigurationService =
      new ExecutionReconfigurationService(client, executionStateStore, workflow)
    executionStatsService = new ExecutionStatsService(client, executionStateStore, workflow.context)
    executionRuntimeService = new ExecutionRuntimeService(
      client,
      executionStateStore,
      wsInput,
      executionReconfigurationService,
      coordinatorConfig.faultToleranceConfOpt,
      emailNotifier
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
        errorHandler(err)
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
  }

  // Seam for unit testing without an engine to start.
  protected def createAmberRuntime(config: CoordinatorConfig): AmberClient =
    ComputingUnitMaster.createAmberRuntime(
      workflow.context,
      workflow.physicalPlan,
      config,
      errorHandler
    )

  override def unsubscribeAll(): Unit = {
    super.unsubscribeAll()
    Option(client).foreach(_.shutdown())
    // Those that the setup did not get to are missing.
    Seq(
      executionRuntimeService,
      executionConsoleService,
      executionStatsService,
      executionReconfigurationService
    ).flatMap(Option(_)).foreach(_.unsubscribeAll())
  }

}
