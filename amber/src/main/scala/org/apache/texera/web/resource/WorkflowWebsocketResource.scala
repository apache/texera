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

import com.google.protobuf.timestamp.Timestamp
import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.clustering.ClusterListener
import org.apache.texera.amber.core.virtualidentity.WorkflowIdentity
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.COMPILATION_ERROR
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.error.ErrorUtils.getStackTraceWithAllCauses
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.util.HeaderField
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.model.websocket.event.{WorkflowErrorEvent, WorkflowStateEvent}
import org.apache.texera.web.model.websocket.request._
import org.apache.texera.web.model.websocket.response._
import org.apache.texera.web.service.WorkflowService
import org.apache.texera.web.{ServletAwareConfigurator, SessionState}

import java.time.Instant
import javax.websocket._
import javax.websocket.server.ServerEndpoint
import scala.jdk.CollectionConverters.MapHasAsScala

@ServerEndpoint(
  value = "/wsapi/workflow-websocket",
  configurator = classOf[ServletAwareConfigurator]
)
class WorkflowWebsocketResource extends LazyLogging {

  @OnOpen
  def myOnOpen(session: Session, config: EndpointConfig): Unit = {
    val sessionState = new SessionState(session)
    SessionState.setState(session.getId, sessionState)
    val wid = session.getRequestParameterMap.get("wid").get(0).toLong
    val cuid = session.getRequestParameterMap.get("cuid").get(0).toInt
    val cuAccessEnum: PrivilegeEnum = PrivilegeEnum.valueOf(
      session.getUserProperties
        .get(HeaderField.UserComputingUnitAccess)
        .asInstanceOf[String]
    )

    sessionState.setUserComputingUnitAccess(cuAccessEnum)
    logger.info(
      s"Websocket connection opened for workflow $wid with computing unit $cuid and access $cuAccessEnum"
    )
    // hack to refresh frontend run button state
    sessionState.send(WorkflowStateEvent("Uninitialized"))
    val workflowState =
      WorkflowService.getOrCreate(WorkflowIdentity(wid), cuid)
    sessionState.subscribe(workflowState)
    // After the previous run's replayed state, which a run waiting in the queue supersedes.
    workflowState.tellPlaceInLine(sessionState.send)
    sessionState.send(ClusterStatusUpdateEvent(ClusterListener.numWorkerNodesInCluster))
  }

  @OnClose
  def myOnClose(session: Session, cr: CloseReason): Unit = {
    SessionState.removeState(session.getId)
  }

  @OnMessage
  def myOnMsg(session: Session, message: String): Unit = {
    val userOpt = session.getUserProperties.asScala
      .get(classOf[User].getName)
      .map(_.asInstanceOf[User])
    val uidOpt = userOpt.map(_.getUid)

    val sessionState = SessionState.getState(session.getId)
    val workflowStateOpt = sessionState.getCurrentWorkflowState
    // After any start of the workflow under way on another thread, so a command reaches the run it
    // starts rather than the run before. Lazy, so a kill first tries to take a run out of line: one
    // that leaves the line meanwhile is under way, and its execution is waited for here.
    lazy val executionStateOpt = workflowStateOpt.flatMap(_.executionAfterStart())
    try {
      // Inside the try on purpose: a frame the mapper cannot bind is an error like any other, and
      // has to travel back to the client through the same reporting path as a handler failure.
      val request = objectMapper.readValue(message, classOf[TexeraWebSocketRequest])
      request match {
        case _: HeartBeatRequest =>
          sessionState.send(HeartBeatResponse())
        case paginationRequest: ResultPaginationRequest =>
          workflowStateOpt.foreach(state =>
            sessionState.send(state.resultService.handleResultPagination(paginationRequest))
          )
        case modifyLogicRequest: ModifyLogicRequest =>
          if (workflowStateOpt.isDefined) {
            // Reconfiguration needs the execution, not merely the workflow. `executionService` is a
            // BehaviorSubject with no initial value, so reading it through a workflow-shaped guard
            // yields null and NPEs one dereference later.
            val executionService = executionStateOpt.getOrElse(
              throw new IllegalStateException("workflow execution is not initialized")
            )
            val modifyLogicResponse =
              executionService.executionReconfigurationService.modifyOperatorLogic(
                modifyLogicRequest
              )
            sessionState.send(modifyLogicResponse)
          }
        case workflowExecuteRequest: WorkflowExecuteRequest =>
          if (sessionState.getUserComputingUnitAccess != PrivilegeEnum.WRITE) {
            throw new IllegalStateException("User does not have write access to the computing unit")
          }
          workflowStateOpt match {
            case Some(workflow) =>
              sessionState.send(WorkflowStateEvent("Initializing"))
              // What becomes of the run before it has an execution, the workflow tells every
              // session; a request it refuses throws into the catch below.
              synchronized {
                workflow.submitExecution(workflowExecuteRequest, userOpt, session.getRequestURI)
              }
            case None => throw new IllegalStateException("workflow is not initialized")
          }
        case _: WorkflowKillRequest if workflowStateOpt.exists(_.cancelQueuedExecution()) =>
        // The run was still waiting in the queue, so there is no execution to kill; the workflow
        // tells every session that the run is killed.
        case _: WorkflowKillRequest
            if workflowStateOpt.isDefined && executionStateOpt.forall(_.hasEnded) =>
        // Nothing waits or runs, as on a second Stop: forwarding would mark a run that has ended as
        // killed, or fail for want of an execution.
        case other =>
          // `executionStateOpt`, not `workflowStateOpt.map(_.executionService.getValue)`: the latter
          // wraps a null execution into Some(null), which walks past the None arm below and NPEs.
          executionStateOpt match {
            case Some(value) => value.wsInput.onNext(other, uidOpt)
            case None        => throw new IllegalStateException("workflow execution is not initialized")
          }
      }
    } catch {
      case err: Exception =>
        logger.error("error occurred in websocket", err)
        val errEvt = WorkflowFatalError(
          COMPILATION_ERROR,
          Timestamp(Instant.now),
          err.toString,
          getStackTraceWithAllCauses(err),
          "unknown operator"
        )
        // Not into the execution before a run that waits in line or is starting: a frame that never
        // needed it, such as a page read or another session's refused request, may fail meanwhile,
        // and every session would show that run as failed. Not into one that a failed start tore
        // down, whose store forwards nothing.
        val reportTo = for {
          workflow <- workflowStateOpt
          execution <- workflow.currentExecution
          if !workflow.hasRunWaiting && !execution.isTornDown
        } yield execution
        if (reportTo.isDefined) {
          reportTo.get.executionStateStore.metadataStore.updateState { metadataStore =>
            metadataStore
              .withFatalErrors(metadataStore.fatalErrors.filter(e => e.`type` != COMPILATION_ERROR))
              .addFatalErrors(errEvt)
          }
        }
        // Also when a start tore the execution down meanwhile, whose store may then have forwarded
        // nothing; sent twice at worst.
        if (reportTo.forall(_.isTornDown)) {
          sessionState.send(
            WorkflowErrorEvent(
              Seq(errEvt)
            )
          )
        }
        throw err
    }

  }
}
