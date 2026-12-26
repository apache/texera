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
    // Sent after the replayed state of the previous run, which a queued run supersedes.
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
    // Waits for any start in progress on another thread, so a command reaches the new run, not the
    // old one. Lazy, so a kill first tries to remove a queued run; if the run was dequeued
    // meanwhile, this waits for its execution.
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
              // The workflow broadcasts Queued or Initializing to every session; an invalid request
              // throws into the catch below.
              synchronized {
                workflow.submitExecution(workflowExecuteRequest, userOpt, session.getRequestURI)
              }
            case None => throw new IllegalStateException("workflow is not initialized")
          }
        case _: WorkflowKillRequest if workflowStateOpt.exists(_.cancelQueuedExecution()) =>
        // Removed a queued run, which has no execution to kill; the workflow broadcasts Killed.
        case _: WorkflowKillRequest
            if workflowStateOpt.isDefined && executionStateOpt.forall(_.hasEnded) =>
        // Nothing is queued or running (e.g. a second Stop). Forwarding would mark a finished run
        // as killed, or fail with no execution.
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
        // Don't write the error into the current execution while a run is queued or starting: an
        // unrelated request (a page read, another session's invalid request) would make every
        // session show the new run as failed. Don't write into a torn-down execution either: its
        // store sends nothing.
        val reportTo = for {
          workflow <- workflowStateOpt
          execution <- workflow.currentExecution
          if !workflow.hasRunWaiting && !execution.isTornDown
        } yield execution
        if (reportTo.isDefined) {
          reportTo.get.executionStateStore.metadataStore.updateState { metadataStore =>
            // Replaces the error of an earlier failed request, which names no operator either. The
            // errors of a run that does not compile name theirs, and stay.
            metadataStore
              .withFatalErrors(
                metadataStore.fatalErrors.filterNot(e =>
                  e.`type` == COMPILATION_ERROR && e.operatorId == errEvt.operatorId
                )
              )
              .addFatalErrors(errEvt)
          }
        }
        // Also send directly if a start tore the execution down meanwhile, since its store may
        // have sent nothing. At worst the client gets the error twice.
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
