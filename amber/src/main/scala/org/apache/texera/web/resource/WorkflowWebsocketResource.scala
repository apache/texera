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
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.KILLED
import org.apache.texera.amber.engine.common.Utils.aggregatedStateToString
import org.apache.texera.amber.error.ErrorUtils.getStackTraceWithAllCauses
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.util.HeaderField
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.model.websocket.event.{WorkflowErrorEvent, WorkflowStateEvent}
import org.apache.texera.web.model.websocket.request._
import org.apache.texera.web.model.websocket.response._
import org.apache.texera.web.service.{WorkflowExecutionService, WorkflowService}
import org.apache.texera.web.{ServletAwareConfigurator, SessionState}

import java.time.Instant
import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicLong
import javax.websocket._
import javax.websocket.server.ServerEndpoint
import scala.jdk.CollectionConverters.MapHasAsScala

@ServerEndpoint(
  value = "/wsapi/workflow-websocket",
  configurator = classOf[ServletAwareConfigurator]
)
class WorkflowWebsocketResource extends LazyLogging {

  // Runs this session has sent; the container makes one endpoint instance per session.
  private val submissions = new AtomicLong()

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
    val executionStateOpt = workflowStateOpt.flatMap(x => Option(x.executionService.getValue))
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
              val submission = submissions.incrementAndGet()
              synchronized {
                workflow
                  .submitExecution(workflowExecuteRequest, userOpt, session.getRequestURI)
                  .whenComplete { (_: Unit, error: Throwable) =>
                    error match {
                      case null                     =>
                      case _: CancellationException =>
                        // Killed, or replaced by another session's run, before it started. Unless
                        // this session has since sent a newer run, its Initializing ends here.
                        if (submissions.get == submission) {
                          sessionState.send(WorkflowStateEvent(aggregatedStateToString(KILLED)))
                        }
                      case _ =>
                        // Only a run that waited fails here: one admitted at once throws its
                        // failure to start out of `submitExecution`, into the catch below. Straight
                        // to the socket, since the start already tore the previous execution down.
                        reportError(sessionState, None, error)
                    }
                  }
              }
            case None => throw new IllegalStateException("workflow is not initialized")
          }
        case _: WorkflowKillRequest if workflowStateOpt.exists(_.cancelQueuedExecution()) =>
        // The run was still waiting in the queue, so there is no execution to kill; the session
        // that sent it is told through the run's own callback above.
        case other =>
          // A run that left the queue may still be starting on another thread. Wait for it, as a
          // frame once waited for a start on its own socket, so the command reaches that run.
          workflowStateOpt.foreach(_.awaitStartUnderWay())
          // `Option(getValue)`, not `map(_.executionService.getValue)`: the latter wraps a null
          // execution into Some(null), which walks past the None arm below and NPEs.
          workflowStateOpt.flatMap(workflow => Option(workflow.executionService.getValue)) match {
            case Some(value) => value.wsInput.onNext(other, uidOpt)
            case None        => throw new IllegalStateException("workflow execution is not initialized")
          }
      }
    } catch {
      case err: Exception =>
        reportError(sessionState, executionStateOpt, err)
        throw err
    }

  }

  /**
    * Shows `err` to the client: in the execution's metadata store when there is one, which
    * forwards it, and straight on the socket otherwise.
    */
  private def reportError(
      sessionState: SessionState,
      executionStateOpt: Option[WorkflowExecutionService],
      err: Throwable
  ): Unit = {
    logger.error("error occurred in websocket", err)
    val errEvt = WorkflowFatalError(
      COMPILATION_ERROR,
      Timestamp(Instant.now),
      err.toString,
      getStackTraceWithAllCauses(err),
      "unknown operator"
    )
    executionStateOpt match {
      case Some(execution) =>
        execution.executionStateStore.metadataStore.updateState { metadataStore =>
          metadataStore
            .withFatalErrors(metadataStore.fatalErrors.filter(e => e.`type` != COMPILATION_ERROR))
            .addFatalErrors(errEvt)
        }
      case None =>
        sessionState.send(WorkflowErrorEvent(Seq(errEvt)))
    }
  }
}
