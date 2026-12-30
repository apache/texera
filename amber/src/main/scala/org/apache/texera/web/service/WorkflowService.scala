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
  ExecutionResultUris,
  WarehouseReadGuard
}
import org.apache.texera.common.config.{ApplicationConfig, StorageConfig}
import org.apache.texera.observability.{SpanAttrs, TexeraTracer}
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.USER_WAREHOUSE
import org.apache.texera.amber.core.WorkflowRuntimeException
import org.apache.texera.amber.core.storage.result.iceberg.OnIceberg
import org.apache.texera.amber.core.virtualidentity.{
  EmbeddedControlMessageIdentity,
  ExecutionIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.EXECUTION_FAILURE
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.coordinator.CoordinatorConfig
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  FAILED
}
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.{
  FaultToleranceConfig,
  StateRestoreConfig
}
import org.apache.texera.amber.error.ErrorUtils.{
  getOperatorFromActorIdOpt,
  getStackTraceWithAllCauses
}
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.service.util.LargeBinaryManager
import org.apache.texera.web.model.websocket.event.TexeraWebSocketEvent
import org.apache.texera.web.model.websocket.request.WorkflowExecuteRequest
import org.apache.texera.web.resource.dashboard.user.workflow.{
  WorkflowExecutionsResource,
  WorkflowRevisionResolver
}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.compiler.model.LogicalPlanPojo
import org.apache.texera.common.compiler.MacroExpansion
import org.apache.texera.web.service.WorkflowService.mkWorkflowStateId
import org.apache.texera.web.storage.ExecutionStateStore.updateWorkflowState
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.apache.texera.web.{SubscriptionManager, WorkflowLifecycleManager}
import play.api.libs.json.Json

import java.net.URI
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.IterableHasAsScala

/** The graph captures the caller's settings. The selection captures which native operators ran. */
private[web] object WorkflowRunPlan {
  private case class Selection(operators: List[String], view: List[String], reuse: List[String])

  def resolve(plan: LogicalPlanPojo, uid: => Integer): LogicalPlanPojo =
    plan.copy(macroContent = plan.macroContent.map { content =>
      MacroExpansion.validateRoot(content)
      WorkflowRevisionResolver.resolveForRun(content, uid)
    })

  def snapshot(content: JsonNode, plan: LogicalPlanPojo): JsonNode = {
    val native = plan.normalized
    if (native.expandedMacros.isEmpty) return content
    val selection = Selection(
      native.operators.map(_.operatorIdentifier.id),
      native.opsToViewResult,
      native.opsToReuseResult
    )
    objectMapper
      .createObjectNode()
      .setAll[ObjectNode](content.asInstanceOf[ObjectNode])
      .set[JsonNode]("runSelection", objectMapper.valueToTree[JsonNode](selection))
  }

  def replay(current: LogicalPlanPojo, recorded: Option[JsonNode]): LogicalPlanPojo =
    recorded.map(restore).getOrElse {
      require(current.macroContent.isEmpty, "No saved macro graph for this execution")
      current
    }

  private def restore(content: JsonNode): LogicalPlanPojo = {
    val graph = LogicalPlanPojo(Nil, Nil, Nil, Nil, macroContent = Some(content)).normalized
    Option(content.get("runSelection")).fold(graph) { node =>
      val selection = objectMapper.treeToValue(node, classOf[Selection])
      val byID = graph.operators.map(op => op.operatorIdentifier.id -> op).toMap
      val active = selection.operators.toSet
      graph.copy(
        operators = selection.operators.map(byID),
        links = graph.links.filter(l => active(l.fromOpId.id) && active(l.toOpId.id)),
        opsToViewResult = selection.view,
        opsToReuseResult = selection.reuse
      )
    }
  }
}

object WorkflowService {
  private val workflowServiceMapping = new ConcurrentHashMap[String, WorkflowService]()

  /**
    * Maps an execution's chosen warehouse (its user_warehouse row id) to its Lakekeeper
    * warehouse name, checking that the requesting user owns it.
    *
    * With warehouses enabled a pick is **required**, the same way a computing unit is:
    * falling back to the shared default would make "a run writes into the user's own
    * warehouse" a UI convention rather than a system property, and would silently route
    * any caller that forgot to pick into shared storage (#7751).
    *
    * With warehouses disabled, an explicit pick is refused loudly rather than silently
    * routed into the shared warehouse, and no pick keeps the shared default (#6930).
    */
  def resolveLakekeeperWarehouseName(
      warehouseId: Option[Int],
      uid: Integer,
      enabled: Boolean = StorageConfig.warehouseEnabled
  ): Option[String] = {
    if (!enabled) {
      warehouseId.foreach(_ =>
        throw new IllegalArgumentException(
          "per-user warehouses are disabled in this deployment"
        )
      )
      return None
    }
    if (warehouseId.isEmpty) {
      throw new IllegalArgumentException(
        "a warehouse must be selected for this execution"
      )
    }
    warehouseId.map(id => {
      val lakekeeperWarehouseName = SqlServer
        .getInstance()
        .createDSLContext()
        .select(USER_WAREHOUSE.LAKEKEEPER_WAREHOUSE_NAME)
        .from(USER_WAREHOUSE)
        .where(USER_WAREHOUSE.WHID.eq(id).and(USER_WAREHOUSE.UID.eq(uid)))
        .fetchOne(USER_WAREHOUSE.LAKEKEEPER_WAREHOUSE_NAME)
      if (lakekeeperWarehouseName == null) {
        throw new IllegalArgumentException(s"no warehouse with id $id owned by this user")
      }
      lakekeeperWarehouseName
    })
  }
  val cleanUpDeadlineInSeconds: Int = ApplicationConfig.executionStateCleanUpInSecs

  def getAllWorkflowServices: Iterable[WorkflowService] = workflowServiceMapping.values().asScala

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
      if (executionService.getValue != null) {
        // shutdown client
        executionService.getValue.client.shutdown()
      }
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

  private[this] def createWorkflowContext(): WorkflowContext = {
    new WorkflowContext(workflowId = workflowId, cuid = Some(computingUnitId))
  }

  def initExecutionService(
      req: WorkflowExecuteRequest,
      userOpt: Option[User],
      sessionUri: URI,
      macroSnapshot: Option[JsonNode] = None
  ): Unit = {
    val span = TexeraTracer.tracer
      .spanBuilder("WorkflowService.initExecutionService")
      .setAttribute(SpanAttrs.WorkflowId, Long.box(workflowId.id))
      .startSpan()
    val scope = span.makeCurrent()
    try {

      val (uidOpt, userEmailOpt) = userOpt.map(user => (user.getUid, user.getEmail)).unzip

      // Validate before touching the execution already in flight: a request that is
      // going to be refused must not take the running one's subscriptions with it.
      // uid is NOT NULL in the DB; fail early here rather than letting the insert fail downstream.
      val uid = uidOpt.getOrElse(
        throw new IllegalArgumentException(
          "Cannot start execution: a user id (uid) is required but none was provided."
        )
      )
      val warehouseName = WorkflowService.resolveLakekeeperWarehouseName(req.warehouseId, uid)
      // A replay belongs to the saved execution, even if the editor has no macros now.
      val (plan, resolved) = req.replayFromExecution match {
        case Some(replay) =>
          val recorded = WorkflowExecutionsResource.recordedMacroContent(
            Math.toIntExact(workflowId.id),
            Math.toIntExact(replay.eid),
            uid
          )
          WorkflowRunPlan.replay(req.logicalPlan, recorded) -> recorded
        case None if macroSnapshot.isDefined =>
          // Sync execution already selected a native subgraph.
          req.logicalPlan -> macroSnapshot
        case None =>
          val fresh = WorkflowRunPlan.resolve(req.logicalPlan, uid)
          fresh -> fresh.macroContent
      }
      val executable = req.copy(logicalPlan = plan)
      val snapshot = resolved.map(WorkflowRunPlan.snapshot(_, plan))

      if (executionService.hasValue) {
        executionService.getValue.unsubscribeAll()
      }

      val workflowContext: WorkflowContext = createWorkflowContext()
      workflowContext.warehouse = warehouseName
      var coordinatorConf = CoordinatorConfig.default

      // clean up results from previous run
      val previousExecutionId =
        WorkflowExecutionService.getLatestExecutionId(workflowId, req.computingUnitId)
      previousExecutionId.foreach(eid => {
        clearExecutionResources(eid)
      }) // TODO: change this behavior after enabling cache.

      workflowContext.executionId = ExecutionsMetadataPersistService.insertNewExecution(
        workflowContext.workflowId,
        uid,
        req.executionName,
        convertToJson(req.engineVersion),
        req.computingUnitId,
        req.warehouseId,
        snapshot
      )
      span.setAttribute(SpanAttrs.ExecutionId, Long.box(workflowContext.executionId.id))
      // A run has started: record the start counter and stamp its start time.
      org.apache.texera.web.observability.WorkflowMetricsRecorder
        .onStart(workflowContext.executionId)

      if (ApplicationConfig.faultToleranceLogRootFolder.isDefined) {
        val writeLocation = ApplicationConfig.faultToleranceLogRootFolder.get.resolve(
          s"${workflowContext.workflowId}/${workflowContext.executionId}/"
        )
        ExecutionsMetadataPersistService.tryUpdateExistingExecution(workflowContext.executionId) {
          execution => execution.setLogLocation(writeLocation.toString)
        }
        coordinatorConf = coordinatorConf.copy(faultToleranceConfOpt =
          Some(FaultToleranceConfig(writeTo = writeLocation))
        )
      }
      if (req.replayFromExecution.isDefined) {
        val replayInfo = req.replayFromExecution.get
        ExecutionsMetadataPersistService
          .tryGetExistingExecution(ExecutionIdentity(replayInfo.eid))
          .foreach { execution =>
            val readLocation = new URI(execution.getLogLocation)
            coordinatorConf = coordinatorConf.copy(stateRestoreConfOpt =
              Some(
                StateRestoreConfig(
                  readFrom = readLocation,
                  replayDestination = EmbeddedControlMessageIdentity(replayInfo.interaction)
                )
              )
            )
          }
      }

      val executionStateStore = new ExecutionStateStore()
      // assign execution id to find the execution from DB in case the constructor fails.
      executionStateStore.metadataStore.updateState(state =>
        state.withExecutionId(workflowContext.executionId)
      )
      val errorHandler: Throwable => Unit = { t =>
        {
          val fromActorOpt = t match {
            case ex: WorkflowRuntimeException =>
              ex.relatedWorkerId
            case _ =>
              None
          }
          val (operatorId, workerId) = getOperatorFromActorIdOpt(fromActorOpt)
          logger.error("error during execution", t)
          // Do NOT touch `span` here: this handler is passed into
          // WorkflowExecutionService and invoked asynchronously (runtime,
          // websocket, startWorkflow callbacks) after initExecutionService has
          // returned and the setup span has already ended, so recording onto it
          // would be a silent no-op. The failure is surfaced via the metadata
          // store below; setup-span errors are recorded in the catch block.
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
      }
      // WorkflowExecutionService construction does no external work and cannot
      // throw; it registers its error/state diff handler up front. Once published
      // via `executionService.onNext`, any failure in `executeWorkflow()` is
      // recorded by `errorHandler` into the metadata store, whose handler emits a
      // WorkflowErrorEvent that `connectToExecution` forwards.
      try {
        val execution = new WorkflowExecutionService(
          coordinatorConf,
          workflowContext,
          resultService,
          executable,
          executionStateStore,
          errorHandler,
          uid,
          userEmailOpt,
          sessionUri
        )
        lifeCycleManager.registerCleanUpOnStateChange(executionStateStore)
        executionService.onNext(execution)
        // A synchronous setup failure (e.g. compilation) is surfaced to the UI by
        // the run's errorHandler and signalled back here; record it on the still-open
        // setup span so error-trace searches find it. None means the run started, after
        // which runtime failures arrive asynchronously through errorHandler and belong
        // to later execution work, not this setup span.
        execution.executeWorkflow().foreach { setupErr =>
          span.recordException(setupErr)
          span.setStatus(StatusCode.ERROR)
        }
      } catch {
        case e: Throwable =>
          // Setup threw before the run's errorHandler could record it; mark the
          // open setup span and surface the failure to the UI.
          span.recordException(e)
          span.setStatus(StatusCode.ERROR)
          errorHandler(e)
      }

    } catch {
      case t: Throwable =>
        // Synchronous setup failure (before the run's own errorHandler is wired).
        span.recordException(t)
        span.setStatus(StatusCode.ERROR)
        throw t
    } finally {
      scope.close()
      span.end()
    }
  }

  def convertToJson(frontendVersion: String): String = {
    val environmentVersionMap = Map(
      "engine_version" -> Json.toJson(frontendVersion)
    )
    Json.stringify(Json.toJson(environmentVersionMap))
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
      } else
        try DocumentFactory.openDocument(uri)._1.clear()
        catch {
          case error: Throwable =>
            logger.debug(s"Error processing document at $uri: ${error.getMessage}")
        }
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
          case error: Throwable =>
            logger.debug(s"Error processing document at $uri: ${error.getMessage}")
        }
    }
    // Delete this execution's large binaries
    LargeBinaryManager.deleteByExecution(eid.id)
  }
}
