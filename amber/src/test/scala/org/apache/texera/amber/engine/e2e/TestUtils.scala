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

package org.apache.texera.amber.engine.e2e

import com.twitter.util.{Await, Duration, Promise, Return, Throw, Try}
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.pekko.actor.ActorSystem
import org.apache.texera.amber.core.executor.OpExecInitInfo
import org.apache.texera.amber.core.storage.{DatasetVersionLister, DocumentFactory}
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{
  PhysicalPlanCodec,
  PortIdentity,
  WorkflowContext,
  WorkflowSettings
}
import org.apache.texera.amber.engine.architecture.coordinator.{
  CoordinatorConfig,
  ExecutionStateUpdate,
  FatalError,
  OperatorPortResultUriAvailable,
  Workflow
}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  EmptyRequest,
  UpdateExecutorRequest,
  WorkflowReconfigureRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  COMPLETED,
  PAUSED
}
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.operator.{LogicalOp, TestOperators}
import org.apache.texera.common.compiler.model.LogicalPlanPojo
import org.apache.texera.web.service.WorkflowExecutionService
import org.apache.texera.web.storage.ResultUris
import org.apache.texera.common.compiler.model.LogicalLink
import org.apache.texera.common.compiler.{CompileFor, WorkflowCompiler}

object TestUtils {

  /**
    * A WorkflowContext whose workflow- and execution-id are both `id`. Each e2e
    * suite passes a distinct id so its results land in a disjoint storage
    * keyspace (`vfs:///wid/{id}/eid/{id}/...`), letting the suites run
    * concurrently without colliding on the shared Iceberg catalog.
    */
  def workflowContext(
      id: Int,
      workflowSettings: WorkflowSettings = WorkflowSettings()
  ): WorkflowContext =
    new WorkflowContext(
      workflowId = WorkflowIdentity(id.toLong),
      executionId = ExecutionIdentity(id.toLong),
      workflowSettings = workflowSettings
    )

  def buildWorkflow(
      operators: List[LogicalOp],
      links: List[LogicalLink],
      context: WorkflowContext,
      lister: DatasetVersionLister = versionPath => throw new FileNotFoundException(versionPath)
  ): Workflow = {
    // As on a computing unit, what the tests execute was written as text and read back.
    val execution =
      WorkflowExecutionService.readPlan(planOf(operators, links, context, lister), context.cuid)
    Workflow(execution.context, execution.plan)
  }

  /** The plan of a workflow, as a computing unit gets it to execute it. */
  def planOf(
      operators: List[LogicalOp],
      links: List[LogicalLink],
      context: WorkflowContext,
      lister: DatasetVersionLister = versionPath => throw new FileNotFoundException(versionPath)
  ): String = {
    // the scan sources in these tests read fixture files on the local disk
    val purpose = CompileFor.Execution(
      TestOperators.fixtureFileResolver,
      versionPath => throw new FileNotFoundException(versionPath),
      TestOperators.fixtureFileLocator,
      lister
    )
    val compiled = new WorkflowCompiler(context, purpose)
      .compile(LogicalPlanPojo(operators, links, List(), List()))
    PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(compiled.executionPlanOrThrow))
  }

  /** The operators whose results are kept: the last ones, as `buildWorkflow` names no others. */
  private def terminalOperatorIds(workflow: Workflow): Set[OperatorIdentity] =
    workflow.context.workflowSettings.outputPortsNeedingStorage.map(_.opId.logicalOpId)

  /**
    * Resolve and read each operator's external RESULT document among `resultUris`,
    * applying `extract` to the opened document. Operators with no external
    * RESULT uri (e.g. one whose output wasn't materialized) are omitted. Shared
    * by the e2e specs so the lookup-open-extract block doesn't drift between
    * copies.
    */
  def readMaterializedResults[T](
      resultUris: ResultUris,
      operatorIds: Iterable[OperatorIdentity],
      extract: VirtualDocument[Tuple] => T
  ): Map[OperatorIdentity, T] =
    operatorIds.flatMap { opId =>
      resultUris.of(opId, PortIdentity()).map { uri =>
        opId -> extract(
          DocumentFactory.openDocument(uri)._1.asInstanceOf[VirtualDocument[Tuple]]
        )
      }
    }.toMap

  /**
    * Convenience over `readMaterializedResults` for the common case: read each
    * terminal operator's result of `workflow` as a `List[Tuple]`.
    */
  def readMaterializedResults(
      resultUris: ResultUris,
      workflow: Workflow
  ): Map[OperatorIdentity, List[Tuple]] =
    readMaterializedResults(
      resultUris,
      terminalOperatorIds(workflow),
      _.get().toList
    )

  /**
    * Run `workflow` to COMPLETED, then read the requested operators' materialized
    * results via `readMaterializedResults`. A FatalError aborts the run and is
    * surfaced as the exception from the completion await. Specs that drive the
    * run differently (e.g. a pause/resume flow) read results directly inside
    * their own completion callback instead.
    */
  def runWorkflowAndReadResults[T](
      system: ActorSystem,
      workflow: Workflow,
      operatorIds: Iterable[OperatorIdentity],
      extract: VirtualDocument[Tuple] => T,
      completionTimeout: Duration = Duration.fromMinutes(1)
  ): Map[OperatorIdentity, T] = {
    // The Promise carries the result so completing the run and handing back the
    // value are atomic. Every terminal path uses `updateIfEmpty`, so a second
    // event (a late FatalError after COMPLETED, or a repeated state update)
    // can't throw inside a callback and get swallowed -- which would otherwise
    // mask the real failure as a timeout. A read failure inside the COMPLETED
    // callback fails the Promise (via `Try`) instead of hanging, and
    // `shutdown()` runs in a `finally` so a timeout or error can't leak the
    // client's actors.
    val completion = Promise[Map[OperatorIdentity, T]]()
    val client = new AmberClient(
      system,
      workflow.context,
      workflow.physicalPlan,
      CoordinatorConfig.default,
      e => completion.updateIfEmpty(Throw(e))
    )
    try {
      client.registerCallback[FatalError](evt => completion.updateIfEmpty(Throw(evt.e)))
      val resultUris = resultUrisOf(client)
      client.registerCallback[ExecutionStateUpdate](evt => {
        if (evt.state == COMPLETED) {
          completion.updateIfEmpty(Try(readMaterializedResults(resultUris, operatorIds, extract)))
        }
      })
      Await.result(client.coordinatorInterface.startWorkflow(EmptyRequest(), ()))
      Await.result(completion, completionTimeout)
    } finally {
      client.shutdown()
    }
  }

  /**
    * Where the results of the execution of `client` are, as its engine reports them. Production keeps
    * them in the same way (`ExecutionResultService.attachToExecution`). Has to be called before the
    * workflow starts.
    */
  def resultUrisOf(client: AmberClient): ResultUris = {
    val resultUris = new ResultUris
    client.registerCallback[OperatorPortResultUriAvailable](evt =>
      resultUris.add(evt.globalPortId, evt.uri)
    )
    resultUris
  }

  /**
    * Convenience over `runWorkflowAndReadResults` for the common case: run
    * `workflow` and read each terminal operator's result as a `List[Tuple]`.
    */
  def runWorkflowAndReadTerminalResults(
      system: ActorSystem,
      workflow: Workflow,
      completionTimeout: Duration = Duration.fromMinutes(1)
  ): Map[OperatorIdentity, List[Tuple]] =
    runWorkflowAndReadResults(
      system,
      workflow,
      terminalOperatorIds(workflow),
      _.get().toList,
      completionTimeout
    )

  /**
    * Returns a Promise that completes the next time the client emits an
    * ExecutionStateUpdate with the given target state. Must be called BEFORE
    * the action that triggers the state change, since AmberClient observables
    * do not replay past events.
    */
  def stateReached(
      client: AmberClient,
      target: WorkflowAggregatedState
  ): Promise[Unit] = {
    val p = Promise[Unit]()
    client.registerCallback[ExecutionStateUpdate](evt => {
      if (evt.state == target) {
        p.updateIfEmpty(Return(()))
      }
    })
    p
  }

  /**
    * Pause a freshly-started workflow, swap the executor for the given target
    * operators via WorkflowReconfigureRequest, resume, and collect the
    * terminal-port outputs once the run completes. Shared by ReconfigurationSpec
    * (pure-Scala) and ReconfigurationIntegrationSpec (Python-tagged), so an
    * earlier in-spec copy doesn't drift between the two as new e2e specs
    * land. The caller passes its own `system` (TestKit) and `ctx`
    * (WorkflowContext) since both are tied to the spec lifecycle.
    */
  def shouldReconfigure(
      system: ActorSystem,
      ctx: WorkflowContext,
      operators: List[LogicalOp],
      links: List[LogicalLink],
      targetOps: Seq[LogicalOp],
      newOpExecInitInfo: OpExecInitInfo
  ): Map[OperatorIdentity, List[Tuple]] = {
    val workflow = buildWorkflow(operators, links, ctx)
    val client = new AmberClient(
      system,
      workflow.context,
      workflow.physicalPlan,
      CoordinatorConfig.default,
      error => {}
    )
    // Timeout for control-command acks (start/pause/reconfigure/resume).
    val commandTimeout = Duration.fromSeconds(30)
    val resultUris = resultUrisOf(client)
    val completion = Promise[Unit]()
    var result: Map[OperatorIdentity, List[Tuple]] = null
    client.registerCallback[ExecutionStateUpdate](evt => {
      if (evt.state == COMPLETED) {
        result = readMaterializedResults(resultUris, workflow)
        completion.setDone()
      }
    })
    Await.result(
      client.coordinatorInterface.startWorkflow(EmptyRequest(), ()),
      commandTimeout
    )
    val pausedReached = stateReached(client, PAUSED)
    Await.result(
      client.coordinatorInterface.pauseWorkflow(EmptyRequest(), ()),
      commandTimeout
    )
    Await.result(pausedReached, commandTimeout)
    val physicalOps = targetOps.flatMap(op =>
      workflow.physicalPlan.getPhysicalOpsOfLogicalOp(op.operatorIdentifier)
    )
    // Production dispatches the reconfiguration without awaiting its ack and it
    // only takes effect on resume (see ExecutionReconfigurationService), so the
    // harness must not await the ack while still paused — that await is what
    // used to deadlock for the full 30s command timeout. The reconfigure ack is
    // awaited only after the resume ack, which ResumeHandler completes once
    // every worker has acknowledged the resume. (There is no RUNNING event to
    // wait for: the engine only pushes ExecutionStateUpdate to the client for
    // PAUSED and terminal states.)
    val reconfigured = client.coordinatorInterface.reconfigureWorkflow(
      WorkflowReconfigureRequest(
        reconfiguration = physicalOps.map(op => UpdateExecutorRequest(op.id, newOpExecInitInfo)),
        reconfigurationId = "test-reconfigure-1"
      ),
      ()
    )
    Await.result(
      client.coordinatorInterface.resumeWorkflow(EmptyRequest(), ()),
      commandTimeout
    )
    Await.result(reconfigured, commandTimeout)
    Await.result(completion, Duration.fromMinutes(1))
    result
  }
}
