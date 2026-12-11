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

package org.apache.texera.amber.engine.architecture.coordinator

import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.engine.architecture.common.{
  PekkoActorRefMappingService,
  PekkoActorService,
  PekkoMessageTransferService,
  AmberProcessor
}
import org.apache.texera.amber.engine.architecture.coordinator.execution.WorkflowExecution
import org.apache.texera.amber.engine.architecture.logreplay.ReplayLogManager
import org.apache.texera.amber.engine.architecture.scheduling.WorkflowExecutionManager
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.MainThreadDelegateMessage
import org.apache.texera.amber.engine.common.ambermessage.WorkflowFIFOMessage
import org.apache.texera.observability.{SpanAttrs, TexeraTracer, TracePropagation}
import io.opentelemetry.api.trace.Span
import io.opentelemetry.context.Context

class CoordinatorProcessor(
    workflowContext: WorkflowContext,
    coordinatorConfig: CoordinatorConfig,
    actorId: ActorVirtualIdentity,
    outputHandler: Either[MainThreadDelegateMessage, WorkflowFIFOMessage] => Unit
) extends AmberProcessor(actorId, outputHandler) {

  // The web request's trace context, rebuilt once from the carrier threaded
  // through WorkflowContext (web -> engine boundary, issue #9849). When no trace
  // was propagated (telemetry off, or an internal run) this is a root context,
  // so engine spans simply start their own trace rather than fail.
  private lazy val remoteTraceContext: Context =
    TracePropagation.extract(workflowContext.traceCarrier)

  /**
    * Start an engine-side span parented to the originating web request's trace,
    * pre-tagged with the standard workflow/execution correlation labels. This is
    * how engine work (previously invisible past the handoff) joins the one
    * connected trace a run produces. The caller owns the returned span's
    * lifecycle and must `end()` it.
    */
  def startEngineSpan(name: String): Span =
    TexeraTracer.tracer
      .spanBuilder(name)
      .setParent(remoteTraceContext)
      .setAttribute(SpanAttrs.WorkflowId, Long.box(workflowContext.workflowId.id))
      .setAttribute(SpanAttrs.ExecutionId, Long.box(workflowContext.executionId.id))
      .startSpan()

  val workflowExecution: WorkflowExecution = WorkflowExecution()
  val workflowScheduler: WorkflowScheduler =
    new WorkflowScheduler(workflowContext, actorId)
  val workflowExecutionManager: WorkflowExecutionManager = new WorkflowExecutionManager(
    workflowExecution,
    coordinatorConfig,
    asyncRPCClient
  )

  private val initializer = new CoordinatorAsyncRPCHandlerInitializer(this)

  @transient var coordinatorTimerService: CoordinatorTimerService = _

  def setupTimerService(coordinatorTimerService: CoordinatorTimerService): Unit = {
    this.coordinatorTimerService = coordinatorTimerService
  }

  @transient var transferService: PekkoMessageTransferService = _

  def setupTransferService(transferService: PekkoMessageTransferService): Unit = {
    this.transferService = transferService
  }

  @transient var actorService: PekkoActorService = _

  def setupActorService(pekkoActorService: PekkoActorService): Unit = {
    this.actorService = pekkoActorService
  }

  @transient var actorRefService: PekkoActorRefMappingService = _

  def setupActorRefService(actorRefService: PekkoActorRefMappingService): Unit = {
    this.actorRefService = actorRefService
    this.workflowExecutionManager.setupActorRefService(this.actorRefService)
  }

  @transient var logManager: ReplayLogManager = _

  def setupLogManager(logManager: ReplayLogManager): Unit = {
    this.logManager = logManager
  }

}
