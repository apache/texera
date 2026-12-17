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

package org.apache.texera.web.resource

import org.apache.texera.amber.core.virtualidentity.WorkflowIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  ConsoleMessage,
  ConsoleMessageType
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.common.Utils.aggregatedStateToString
import org.apache.texera.amber.engine.common.executionruntimestate.{
  ExecutionConsoleStore,
  ExecutionMetadataStore,
  ExecutionStatsStore
}
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{USER, WORKFLOW_EXECUTIONS, WORKFLOW_VERSION}
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.service.{WorkflowExecutionService, WorkflowService}

/** The user an execution was started by. */
case class ExecutionStarter(uid: Int, name: String)

case class OperatorExecutionSnapshot(
    state: String,
    inputTuples: Long,
    outputTuples: Long,
    // The operator's console messages of type ERROR, oldest first.
    consoleErrors: List[String]
)

/** A fatal error of the execution. `operatorId` is as the engine filed it, and may name no operator. */
case class ExecutionErrorSnapshot(`type`: String, message: String, operatorId: String)

/**
  * A workflow's current or last execution on one computing unit, whoever started it.
  *
  * `inMemory` says where it was read from. While the computing unit still holds the execution, the
  * state, the operators and the errors are the live ones. Once it has let go of it, only what the
  * `workflow_executions` row keeps is left: `state` is the last one recorded there, and `operators`
  * and `errors` are empty.
  */
case class ExecutionSnapshot(
    executionId: Long,
    executionName: String,
    state: String,
    inMemory: Boolean,
    startedBy: ExecutionStarter,
    // Epoch milliseconds.
    startTime: Long,
    lastUpdateTime: Option[Long],
    operators: Map[String, OperatorExecutionSnapshot],
    errors: List[ExecutionErrorSnapshot]
)

/** An execution this process holds, with what a reader is told about it. */
case class HeldExecution(execution: WorkflowExecutionService, snapshot: ExecutionSnapshot)

object ExecutionSnapshotReader {

  /** An operator can log an error per tuple; the newest ones are the ones a reader acts on. */
  val MaxConsoleErrorsPerOperator = 10

  /** Per error text. A Python traceback names its cause at the end, so both ends are kept. */
  val MaxErrorChars = 4000

  private val truncationNotice = "...[truncated]..."

  private case class ExecutionRow(
      executionId: Long,
      executionName: String,
      status: Short,
      startedBy: ExecutionStarter,
      startTime: Long,
      lastUpdateTime: Option[Long]
  )

  /**
    * The current or last execution of workflow `wid` on computing unit `cuid`, or None when it has
    * never been executed there. Reading starts no execution and keeps no workflow state alive: a
    * workflow nobody has open is looked up, not created.
    */
  def read(wid: Int, cuid: Int): Option[ExecutionSnapshot] = {
    val live = liveExecution(wid, cuid)
    val executionId = live
      .map(_.executionStateStore.metadataStore.getState.executionId.id)
      .orElse(WorkflowExecutionsResource.getLatestExecutionID(wid, cuid).map(_.longValue()))

    executionId.flatMap(eid => fetchRow(wid, eid)).map { row =>
      live match {
        case Some(execution) => heldSnapshot(row, execution)
        case None =>
          ExecutionSnapshot(
            executionId = row.executionId,
            executionName = row.executionName,
            state = recordedState(row.status),
            inMemory = false,
            startedBy = row.startedBy,
            startTime = row.startTime,
            lastUpdateTime = row.lastUpdateTime,
            operators = Map.empty,
            errors = List.empty
          )
      }
    }
  }

  /**
    * The workflow's execution that is still going in this process, if there is one. Starting
    * another execution of the workflow would end it, on whichever computing unit it runs: this
    * process keeps one execution per workflow.
    */
  def readInFlight(wid: Int): Option[HeldExecution] =
    heldExecution(wid)
      .filter(execution => !isTerminal(execution.executionStateStore.metadataStore.getState.state))
      .flatMap { execution =>
        val executionId = execution.executionStateStore.metadataStore.getState.executionId.id
        fetchRow(wid, executionId).map(row =>
          HeldExecution(execution, heldSnapshot(row, execution))
        )
      }

  /** Whether the state is one an execution no longer leaves. */
  def isTerminal(state: WorkflowAggregatedState): Boolean =
    state match {
      case WorkflowAggregatedState.COMPLETED | WorkflowAggregatedState.FAILED |
          WorkflowAggregatedState.KILLED | WorkflowAggregatedState.TERMINATED =>
        true
      case _ => false
    }

  private def heldSnapshot(row: ExecutionRow, execution: WorkflowExecutionService) = {
    val stores = execution.executionStateStore
    val metadata = stores.metadataStore.getState
    ExecutionSnapshot(
      executionId = row.executionId,
      executionName = row.executionName,
      state = liveState(metadata),
      inMemory = true,
      startedBy = row.startedBy,
      startTime = row.startTime,
      lastUpdateTime = row.lastUpdateTime,
      operators = operatorSnapshots(stores.statsStore.getState, stores.consoleStore.getState),
      errors = metadata.fatalErrors
        .map(error =>
          ExecutionErrorSnapshot(error.`type`.name, truncate(error.message), error.operatorId)
        )
        .toList
    )
  }

  private def heldExecution(wid: Int): Option[WorkflowExecutionService] =
    WorkflowService
      .get(WorkflowIdentity(wid.toLong))
      .flatMap(service => Option(service.executionService.getValue))

  /**
    * The execution this computing unit holds for the workflow. A single-node deployment serves
    * every computing unit from one process, and a workflow's state is kept under its id alone, so
    * what is held may belong to another unit; that is not this unit's execution.
    */
  private def liveExecution(wid: Int, cuid: Int): Option[WorkflowExecutionService] =
    WorkflowService
      .get(WorkflowIdentity(wid.toLong))
      .filter(_.computingUnitId == cuid)
      .flatMap(service => Option(service.executionService.getValue))

  private def fetchRow(wid: Int, executionId: Long): Option[ExecutionRow] = {
    val record = SqlServer
      .getInstance()
      .createDSLContext()
      .select(
        WORKFLOW_EXECUTIONS.EID,
        WORKFLOW_EXECUTIONS.NAME,
        WORKFLOW_EXECUTIONS.STATUS,
        WORKFLOW_EXECUTIONS.UID,
        USER.NAME,
        WORKFLOW_EXECUTIONS.STARTING_TIME,
        WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME
      )
      .from(WORKFLOW_EXECUTIONS)
      .join(WORKFLOW_VERSION)
      .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
      .join(USER)
      .on(USER.UID.eq(WORKFLOW_EXECUTIONS.UID))
      .where(
        WORKFLOW_EXECUTIONS.EID
          .eq(Integer.valueOf(executionId.toInt))
          .and(WORKFLOW_VERSION.WID.eq(Integer.valueOf(wid)))
      )
      .fetchOne()
    Option(record).map { r =>
      ExecutionRow(
        executionId = r.get(WORKFLOW_EXECUTIONS.EID).longValue(),
        executionName = r.get(WORKFLOW_EXECUTIONS.NAME),
        status = r.get(WORKFLOW_EXECUTIONS.STATUS).shortValue(),
        startedBy = ExecutionStarter(
          r.get(WORKFLOW_EXECUTIONS.UID).intValue(),
          Option(r.get(USER.NAME)).getOrElse("")
        ),
        startTime = r.get(WORKFLOW_EXECUTIONS.STARTING_TIME).getTime,
        lastUpdateTime = Option(r.get(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME)).map(_.getTime)
      )
    }
  }

  /** The state as the canvas shows it; see WorkflowExecutionService.createStateEvent. */
  private def liveState(metadata: ExecutionMetadataStore): String =
    if (metadata.isRecovering && metadata.state != WorkflowAggregatedState.COMPLETED) "Recovering"
    else aggregatedStateToString(metadata.state)

  /** The reverse of Utils.maptoStatusCode, which files both UNINITIALIZED and READY under 0. */
  private def recordedState(status: Short): String =
    status.toInt match {
      case 0 => aggregatedStateToString(WorkflowAggregatedState.READY)
      case 1 => aggregatedStateToString(WorkflowAggregatedState.RUNNING)
      case 2 => aggregatedStateToString(WorkflowAggregatedState.PAUSED)
      case 3 => aggregatedStateToString(WorkflowAggregatedState.COMPLETED)
      case 4 => aggregatedStateToString(WorkflowAggregatedState.FAILED)
      case 5 => aggregatedStateToString(WorkflowAggregatedState.KILLED)
      case _ => aggregatedStateToString(WorkflowAggregatedState.UNKNOWN)
    }

  private def operatorSnapshots(
      stats: ExecutionStatsStore,
      console: ExecutionConsoleStore
  ): Map[String, OperatorExecutionSnapshot] = {
    val consoleErrors: Map[String, List[String]] = console.operatorConsole.map {
      case (operatorId, operatorConsole) =>
        operatorId -> operatorConsole.consoleMessages
          .filter(_.msgType == ConsoleMessageType.ERROR)
          .takeRight(MaxConsoleErrorsPerOperator)
          .map(message => truncate(errorText(message)))
          .toList
    }
    // An operator can fail before it reports any statistics, so one that only logged an error is
    // listed too.
    val operatorIds = stats.operatorInfo.keySet ++ consoleErrors.filter(_._2.nonEmpty).keySet
    operatorIds.map { operatorId =>
      val errors = consoleErrors.getOrElse(operatorId, List.empty)
      operatorId -> (stats.operatorInfo.get(operatorId) match {
        case Some(metrics) =>
          OperatorExecutionSnapshot(
            state = aggregatedStateToString(metrics.operatorState),
            inputTuples = metrics.operatorStatistics.inputMetrics.map(_.tupleMetrics.count).sum,
            outputTuples = metrics.operatorStatistics.outputMetrics.map(_.tupleMetrics.count).sum,
            consoleErrors = errors
          )
        case None =>
          OperatorExecutionSnapshot(
            state = aggregatedStateToString(WorkflowAggregatedState.UNKNOWN),
            inputTuples = 0L,
            outputTuples = 0L,
            consoleErrors = errors
          )
      })
    }.toMap
  }

  /**
    * Python writes the whole error to `message`; Scala writes it to `title`, with the stack trace
    * in `message`. The longer of the two loses the least.
    */
  private def errorText(message: ConsoleMessage): String =
    if (message.message.length > message.title.length) message.message else message.title

  private def truncate(text: String): String =
    if (text.length <= MaxErrorChars) text
    else {
      val half = (MaxErrorChars - truncationNotice.length) / 2
      text.substring(0, half) + truncationNotice + text.substring(text.length - half)
    }
}
