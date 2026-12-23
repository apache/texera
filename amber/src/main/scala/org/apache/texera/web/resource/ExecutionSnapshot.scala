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
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.ConsoleMessageType
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.common.Utils.{aggregatedStateToString, statusCodeToState}
import org.apache.texera.amber.engine.common.executionruntimestate.{
  ExecutionConsoleStore,
  ExecutionStatsStore
}
import org.apache.texera.amber.error.ErrorUtils
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{USER, WORKFLOW_EXECUTIONS, WORKFLOW_VERSION}
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.service.{
  ConsoleMessageProcessor,
  WorkflowExecutionService,
  WorkflowService
}

/** The user an execution was started by. */
case class ExecutionStarter(uid: Int, name: String)

case class OperatorExecutionSnapshot(
    state: String,
    inputTuples: Long,
    outputTuples: Long,
    // The operator's console messages of type ERROR, oldest first.
    consoleErrors: List[String]
)

/** A fatal error of the execution. `operatorId` is empty when the engine could not place the error. */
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
      // The computing unit the execution was started on.
      computingUnitId: Option[Int],
      startedBy: ExecutionStarter,
      startTime: Long,
      lastUpdateTime: Option[Long]
  )

  /**
    * The current or last execution of workflow `wid` on computing unit `cuid`, or None when it has
    * never been executed there. Reading starts no execution and keeps no workflow state alive: a
    * workflow nobody has open is looked up, not created.
    */
  def read(wid: Int, cuid: Int): Option[ExecutionSnapshot] =
    heldExecution(wid, cuid)
      .map {
        case (execution, row) =>
          val stores = execution.executionStateStore
          val metadata = stores.metadataStore.getState
          ExecutionSnapshot(
            executionId = row.executionId,
            executionName = row.executionName,
            state = WorkflowExecutionService.stateName(metadata),
            inMemory = true,
            startedBy = row.startedBy,
            startTime = row.startTime,
            lastUpdateTime = row.lastUpdateTime,
            operators = operatorSnapshots(stores.statsStore.getState, stores.consoleStore.getState),
            errors = metadata.fatalErrors
              .map(error =>
                ExecutionErrorSnapshot(
                  error.`type`.name,
                  truncate(error.message),
                  if (error.operatorId == ErrorUtils.UnknownOperatorId) "" else error.operatorId
                )
              )
              .toList
          )
      }
      .orElse(
        WorkflowExecutionsResource
          .getLatestExecutionID(wid, cuid)
          .flatMap(eid => fetchRow(wid, eid.longValue()))
          .map(row =>
            ExecutionSnapshot(
              executionId = row.executionId,
              executionName = row.executionName,
              state = aggregatedStateToString(statusCodeToState(row.status)),
              inMemory = false,
              startedBy = row.startedBy,
              startTime = row.startTime,
              lastUpdateTime = row.lastUpdateTime,
              operators = Map.empty,
              errors = List.empty
            )
          )
      )

  /**
    * The execution held in memory for the workflow, with its row, when it was started on this
    * computing unit. A single-node deployment serves every computing unit from one process, and a
    * workflow's state is kept under its id alone, by whichever unit opened it first. So what is
    * held may have been started on another unit, and the unit an execution belongs to is the one
    * its row records, not the one its `WorkflowService` was created for.
    */
  private def heldExecution(wid: Int, cuid: Int): Option[(WorkflowExecutionService, ExecutionRow)] =
    for {
      service <- WorkflowService.get(WorkflowIdentity(wid.toLong))
      execution <- Option(service.executionService.getValue)
      row <- fetchRow(wid, execution.executionStateStore.metadataStore.getState.executionId.id)
      if row.computingUnitId.contains(cuid)
    } yield (execution, row)

  private def fetchRow(wid: Int, executionId: Long): Option[ExecutionRow] = {
    val record = SqlServer
      .getInstance()
      .createDSLContext()
      .select(
        WORKFLOW_EXECUTIONS.EID,
        WORKFLOW_EXECUTIONS.NAME,
        WORKFLOW_EXECUTIONS.STATUS,
        WORKFLOW_EXECUTIONS.CUID,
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
        computingUnitId = Option(r.get(WORKFLOW_EXECUTIONS.CUID)).map(_.intValue()),
        startedBy = ExecutionStarter(
          r.get(WORKFLOW_EXECUTIONS.UID).intValue(),
          Option(r.get(USER.NAME)).getOrElse("")
        ),
        startTime = r.get(WORKFLOW_EXECUTIONS.STARTING_TIME).getTime,
        lastUpdateTime = Option(r.get(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME)).map(_.getTime)
      )
    }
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
          .map(message =>
            truncate(ConsoleMessageProcessor.errorText(message.title, message.message))
          )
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

  private def truncate(text: String): String =
    if (text.length <= MaxErrorChars) text
    else {
      val half = (MaxErrorChars - truncationNotice.length) / 2
      text.substring(0, half) + truncationNotice + text.substring(text.length - half)
    }
}
