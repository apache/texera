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

import com.google.protobuf.timestamp.Timestamp
import com.typesafe.scalalogging.LazyLogging
import io.opentelemetry.api.trace.StatusCode
import io.reactivex.rxjava3.disposables.{CompositeDisposable, Disposable}
import io.reactivex.rxjava3.subjects.BehaviorSubject
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  DocumentNotFoundException,
  ExecutionResultUris,
  WarehouseReadGuard
}
import org.apache.texera.common.config.ApplicationConfig
import org.apache.texera.observability.{SpanAttrs, TexeraTracer}
import org.apache.texera.amber.core.WorkflowRuntimeException
import org.apache.texera.amber.core.storage.result.iceberg.OnIceberg
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.ExecutionPlan
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.EXECUTION_FAILURE
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.FAILED
import org.apache.texera.amber.error.ErrorUtils.{
  getOperatorFromActorIdOpt,
  getStackTraceWithAllCauses
}
import org.apache.texera.service.util.LargeBinaryManager
import org.apache.texera.web.model.websocket.event.TexeraWebSocketEvent
import org.apache.texera.web.observability.WorkflowMetricsRecorder
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.service.WorkflowService.mkWorkflowStateId
import org.apache.texera.web.storage.ExecutionStateStore.updateWorkflowState
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.apache.texera.web.{SubscriptionManager, WorkflowLifecycleManager}

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import scala.annotation.tailrec
import scala.jdk.CollectionConverters.IterableHasAsScala
import scala.util.control.NonFatal

object WorkflowService {

  /** An execution is not started, because a later one of the workflow has been started already. */
  final class AlreadyReplaced(later: ExecutionIdentity)
      extends RuntimeException(
        s"Execution ${later.id} of this workflow was started in the meantime."
      )

  private val workflowServiceMapping = new ConcurrentHashMap[String, WorkflowService]()

  val cleanUpDeadlineInSeconds: Int = ApplicationConfig.executionStateCleanUpInSecs

  def getAllWorkflowServices: Iterable[WorkflowService] = workflowServiceMapping.values().asScala

  /**
    * Has the service of a workflow do something. The service is not cleaned up meanwhile, as if
    * somebody had the workflow open.
    */
  @tailrec
  def withService[A](workflowId: WorkflowIdentity, computingUnitId: Int)(
      use: WorkflowService => A
  ): A = {
    val service = getOrCreate(workflowId, computingUnitId)
    service.lifeCycleManager.increaseUserCount()
    if (workflowServiceMapping.get(mkWorkflowStateId(workflowId)) eq service) {
      try use(service)
      finally service.disconnect()
    } else {
      // It was cleaned up just before.
      withService(workflowId, computingUnitId)(use)
    }
  }

  /**
    * An execution that a computing unit has: the last one of its workflow, until it is cleaned up.
    * Locally, this process serves all units.
    */
  def findExecution(
      executionId: ExecutionIdentity,
      computingUnitId: Int
  ): Option[WorkflowExecutionService] =
    getAllWorkflowServices
      .flatMap(service => Option(service.executionService.getValue))
      .find { execution =>
        val context = execution.workflowContext
        context.executionId == executionId && context.cuid.contains(computingUnitId)
      }

  def mkWorkflowStateId(workflowId: WorkflowIdentity): String = {
    workflowId.toString
  }

  def getOrCreate(
      workflowId: WorkflowIdentity,
      computingUnitId: Int,
      cleanupTimeout: Int = cleanUpDeadlineInSeconds
  ): WorkflowService = {
    workflowServiceMapping.compute(
      mkWorkflowStateId(workflowId),
      (_, v) => {
        if (v == null) {
          new WorkflowService(workflowId, computingUnitId, cleanupTimeout)
        } else {
          v
        }
      }
    )
  }
}

class WorkflowService(
    val workflowId: WorkflowIdentity,
    val computingUnitId: Int,
    cleanUpTimeout: Int
) extends SubscriptionManager
    with LazyLogging {

  // state across execution:
  val stateStore = new WorkflowStateStore()
  var executionService: BehaviorSubject[WorkflowExecutionService] = BehaviorSubject.create()

  val resultService: ExecutionResultService =
    new ExecutionResultService(workflowId, computingUnitId, stateStore)
  val lifeCycleManager: WorkflowLifecycleManager = new WorkflowLifecycleManager(
    s"workflowId=$workflowId",
    cleanUpTimeout,
    () => {
      // clear the storage resources associated with the latest execution
      WorkflowExecutionService
        .getLatestExecutionId(workflowId, computingUnitId)
        .foreach(eid => {
          clearExecutionResources(eid)
        })
      WorkflowService.workflowServiceMapping.remove(mkWorkflowStateId(workflowId))
      unsubscribeAll()
    }
  )

  def connect(onNext: TexeraWebSocketEvent => Unit): Disposable = {
    lifeCycleManager.increaseUserCount()
    val subscriptions = stateStore.getAllStores
      .map(_.getWebsocketEventObservable)
      .map(evtPub =>
        evtPub.subscribe { evts: Iterable[TexeraWebSocketEvent] => evts.foreach(onNext) }
      )
      .toSeq
    new CompositeDisposable(subscriptions: _*)
  }

  def connectToExecution(onNext: TexeraWebSocketEvent => Unit): Disposable = {
    val localDisposable = new CompositeDisposable()
    val disposable = executionService.subscribe { execService: WorkflowExecutionService =>
      localDisposable.clear() // Clears previous subscriptions safely
      val subscriptions = execService.executionStateStore.getAllStores
        .map(_.getWebsocketEventObservable)
        .map(evtPub =>
          evtPub.subscribe { events: Iterable[TexeraWebSocketEvent] => events.foreach(onNext) }
        )
        .toSeq
      localDisposable.addAll(subscriptions: _*)
    }
    // Note: this new CompositeDisposable is necessary. DO NOT OPTIMIZE.
    new CompositeDisposable(localDisposable, disposable)
  }

  def disconnect(): Unit = {
    lifeCycleManager.decreaseUserCount(
      Option(executionService.getValue).map(_.executionStateStore.metadataStore.getState.state)
    )
  }

  /**
    * Starts an execution of this workflow. It takes the place of the one that this service holds, whose
    * results are deleted.
    *
    * An execution that cannot be set up takes the place too, so that everybody who has the workflow
    * open sees why it failed. It is also thrown.
    *
    * An execution has its id before its workflow is compiled, so an earlier one can arrive after a later
    * one. It is refused then (AlreadyReplaced), and the later one stays.
    *
    * @param emailNotifier tells the user about the status of the execution; None if they do not want it
    */
  def startExecution(
      execution: ExecutionPlan,
      emailNotifier: Option[EmailNotifier] = None
  ): Unit =
    synchronized {
      val executionId = execution.context.executionId
      val cuid = execution.context.cuid.getOrElse(computingUnitId)
      val span = TexeraTracer.tracer
        .spanBuilder("WorkflowService.startExecution")
        .setAttribute(SpanAttrs.WorkflowId, Long.box(workflowId.id))
        .setAttribute(SpanAttrs.ExecutionId, Long.box(executionId.id))
        .setAttribute(SpanAttrs.ComputingUnitId, Long.box(cuid.toLong))
        .setAttribute(
          SpanAttrs.OperatorCount,
          Long.box(execution.plan.operators.map(_.id.logicalOpId).size.toLong)
        )
        .startSpan()
      val scope = span.makeCurrent()
      try {
        val previous = Option(executionService.getValue)
        previous.map(_.workflowContext.executionId).filter(_.id > executionId.id).foreach { later =>
          throw new WorkflowService.AlreadyReplaced(later)
        }
        previous.foreach(_.unsubscribeAll())

        // clean up results from previous run
        WorkflowExecutionService
          .getLatestExecutionId(workflowId, cuid)
          .foreach(clearExecutionResources) // TODO: change this behavior after enabling cache.

        // A run has started: record the start counter and stamp its start time.
        WorkflowMetricsRecorder.onStart(executionId)

        val executionStateStore = new ExecutionStateStore()
        // assign execution id to find the execution from DB in case the setup fails.
        executionStateStore.metadataStore.updateState(_.withExecutionId(executionId))
        val errorHandler = recordFailureIn(executionStateStore)
        // WorkflowExecutionService construction does no external work and cannot
        // throw; it registers its error/state diff handler up front. Once published
        // via `executionService.onNext`, any failure in `executeWorkflow()` is
        // recorded by `errorHandler` into the metadata store, whose handler emits a
        // WorkflowErrorEvent that `connectToExecution` forwards.
        val service =
          newExecutionService(execution, executionStateStore, errorHandler, emailNotifier)
        lifeCycleManager.registerCleanUpOnStateChange(executionStateStore)
        executionService.onNext(service)
        try service.executeWorkflow()
        catch {
          case t: Throwable =>
            errorHandler(t)
            throw t
        }
      } catch {
        case t: Throwable =>
          span.recordException(t)
          span.setStatus(StatusCode.ERROR)
          throw t
      } finally {
        scope.close()
        span.end()
      }
    }

  // Seam for unit testing without an engine to start.
  protected def newExecutionService(
      execution: ExecutionPlan,
      stateStore: ExecutionStateStore,
      errorHandler: Throwable => Unit,
      emailNotifier: Option[EmailNotifier]
  ): WorkflowExecutionService =
    new WorkflowExecutionService(execution, resultService, stateStore, errorHandler, emailNotifier)

  /**
    * Ends an execution as failed, with the error, in the store that the websocket sessions are sent its
    * state from. This is also called after the execution was set up, when the engine reports an error.
    */
  private def recordFailureIn(executionStateStore: ExecutionStateStore): Throwable => Unit = { t =>
    val fromActorOpt = t match {
      case ex: WorkflowRuntimeException => ex.relatedWorkerId
      case _                            => None
    }
    val (operatorId, workerId) = getOperatorFromActorIdOpt(fromActorOpt)
    logger.error("error during execution", t)
    executionStateStore.statsStore.updateState(stats =>
      stats.withEndTimeStamp(System.currentTimeMillis())
    )
    executionStateStore.metadataStore.updateState { metadataStore =>
      updateWorkflowState(FAILED, metadataStore).addFatalErrors(
        WorkflowFatalError(
          EXECUTION_FAILURE,
          Timestamp(Instant.now),
          t.toString,
          getStackTraceWithAllCauses(t),
          operatorId,
          workerId
        )
      )
    }
  }

  override def unsubscribeAll(): Unit = {
    super.unsubscribeAll()
    Option(executionService.getValue).foreach(_.unsubscribeAll())
    resultService.unsubscribeAll()
  }

  /**
    * Cleans up all resources associated with a workflow execution.
    *
    * This method performs resource cleanup in the following sequence:
    *  1. Retrieves all document URIs associated with the execution
    *  2. Clears URI references from the execution registry
    *  3. Safely clears all result and console message documents
    *  4. Expires Iceberg snapshots for runtime statistics
    *  5. Deletes this execution's large binaries from the object store
    *
    * @param eid The execution identity to clean up resources for
    */
  private def clearExecutionResources(eid: ExecutionIdentity): Unit = {
    // Retrieve URIs for all resources associated with this execution
    val resultUris = ExecutionResultUris.getResultUrisByExecutionId(eid)
    val consoleMessagesUris = WorkflowExecutionsResource.getConsoleMessagesUriByExecutionId(eid)

    // Remove references from registry first
    WorkflowExecutionsResource.deleteConsoleMessageAndExecutionResultUris(eid)

    // Clean up all result and console message documents. While per-user warehouses are
    // disabled, cleanup must not reach into them (#6930) — those URIs are skipped.
    (resultUris ++ consoleMessagesUris).foreach { uri =>
      if (WarehouseReadGuard.skipWhileDisabled(uri)) {
        logger.info(s"skipping cleanup of $uri: per-user warehouses are disabled")
      } else WorkflowExecutionsResource.clearDocument(uri)
    }

    // Expire any Iceberg snapshots for runtime statistics
    WorkflowExecutionsResource.getRuntimeStatsUriByExecutionId(eid).foreach { uri =>
      if (WarehouseReadGuard.skipWhileDisabled(uri)) {
        logger.info(s"skipping snapshot expiry of $uri: per-user warehouses are disabled")
      } else
        try {
          DocumentFactory.openDocument(uri)._1 match {
            case iceberg: OnIceberg => iceberg.expireSnapshots()
            case other =>
              logger.error(
                s"Cannot expire snapshots: document from URI [$uri] is of type ${other.getClass.getName}. " +
                  s"Expected an instance of ${classOf[OnIceberg].getName}."
              )
          }
        } catch {
          case _: DocumentNotFoundException =>
          case NonFatal(e)                  => logger.warn(s"Could not expire the snapshots of $uri", e)
        }
    }
    // Delete this execution's large binaries
    LargeBinaryManager.deleteByExecution(eid.id)
  }
}
