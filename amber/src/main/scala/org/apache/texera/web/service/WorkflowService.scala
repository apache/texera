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
import io.opentelemetry.context.Context
import io.reactivex.rxjava3.core.Observable
import io.reactivex.rxjava3.disposables.{CompositeDisposable, Disposable}
import io.reactivex.rxjava3.subjects.{BehaviorSubject, PublishSubject}
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  DocumentNotFoundException,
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
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.{
  COMPILATION_ERROR,
  EXECUTION_FAILURE
}
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.coordinator.CoordinatorConfig
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  FAILED,
  KILLED,
  READY
}
import org.apache.texera.amber.engine.common.Utils.aggregatedStateToString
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
import org.apache.texera.web.model.websocket.event.{
  TexeraWebSocketEvent,
  WorkflowErrorEvent,
  WorkflowQueuedEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.model.websocket.request.WorkflowExecuteRequest
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.service.WorkflowService.mkWorkflowStateId
import org.apache.texera.web.storage.ExecutionStateStore.updateWorkflowState
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.apache.texera.web.{SubscriptionManager, WorkflowLifecycleManager}
import play.api.libs.json.Json

import java.net.URI
import java.time.Instant
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, Executors}
import scala.jdk.CollectionConverters.IterableHasAsScala
import scala.util.control.NonFatal

object WorkflowService {

  private[web] val workflowServiceMapping = new ConcurrentHashMap[String, WorkflowService]()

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

  /** Every execution in this computing unit starts through this queue (#10065). */
  val executionQueue: ExecutionQueue[WorkflowIdentity] = new ExecutionQueue(
    ApplicationConfig.maxConcurrentExecutions,
    // Not a single thread: one slow start, such as clearing a large previous result, must not hold
    // up the starts of runs that take other slots freed at the same time.
    Executors.newCachedThreadPool { task =>
      val thread = new Thread(task, "execution-queue")
      thread.setDaemon(true)
      thread
    }
  )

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
    cleanUpTimeout: Int,
    executionQueue: ExecutionQueue[WorkflowIdentity] = WorkflowService.executionQueue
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
    },
    hasRunWaiting = () => hasRunWaiting
  )

  // Emitted only by `publish`, under `placeInLineLock`, so threads take turns, and an event has been
  // handed to every session subscribed when it was emitted once `onNext` returns. The lock is
  // re-entrant, so a subscriber must not cause a publish on the thread that calls it.
  private val runStartSubject = PublishSubject.create[TexeraWebSocketEvent]()

  /**
    * What becomes of a run before it has an execution whose state stores would tell them, for every
    * session on this workflow: that it waits in the queue, is killed there, starts, or fails to.
    */
  private[web] val runStartEvents: Observable[TexeraWebSocketEvent] = runStartSubject

  // Held while this workflow's place in line is read and sent, from taking a run of it out of line
  // until its kill is sent, and while a start or its failure is sent. So none of these reaches a
  // session after something decided later, a newer place, kill, start or failure, which it would
  // undo. The execution's own states and the websocket resource's replies go out without it.
  private val placeInLineLock = new Object
  addSubscription(executionQueue.placesMoved.subscribe { _: Unit => publishPlaceInLine() })

  /** Sends `send` this workflow's place in the queue, if it has a run waiting there. */
  def tellPlaceInLine(send: TexeraWebSocketEvent => Unit): Unit =
    placeInLineLock.synchronized {
      executionQueue.placeInLine(workflowId).foreach(place => send(WorkflowQueuedEvent(place)))
    }

  private def publishPlaceInLine(): Unit = tellPlaceInLine(publish)

  private def publish(event: TexeraWebSocketEvent): Unit =
    placeInLineLock.synchronized(runStartSubject.onNext(event))

  def connect(onNext: TexeraWebSocketEvent => Unit): Disposable = {
    lifeCycleManager.increaseUserCount()
    val subscriptions = stateStore.getAllStores
      .map(_.getWebsocketEventObservable)
      .map(evtPub =>
        evtPub.subscribe { evts: Iterable[TexeraWebSocketEvent] => evts.foreach(onNext) }
      )
      .toSeq
    new CompositeDisposable(
      subscriptions :+ runStartEvents.subscribe { evt: TexeraWebSocketEvent => onNext(evt) }: _*
    )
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

  /**
    * Starts a run of this workflow once the computing unit's execution queue admits it (#10065).
    * The returned future is as [[ExecutionQueue.submit]] describes, and what becomes of the run
    * before it has an execution goes to every session on this workflow. A request that is going to
    * be refused is refused here, by throwing, before it joins the queue.
    */
  def submitExecution(
      req: WorkflowExecuteRequest,
      userOpt: Option[User],
      sessionUri: URI
  ): CompletableFuture[Unit] = {
    // Checked before the queue: refused after taking over the slot of this workflow's running run,
    // the request would free that slot while the run in it goes on. uid is NOT NULL in the DB.
    val user = userOpt.getOrElse(
      throw new IllegalArgumentException(
        "Cannot start execution: a user id (uid) is required but none was provided."
      )
    )
    WorkflowService.resolveLakekeeperWarehouseName(req.warehouseId, user.getUid)
    // A run that waited starts on another thread; keep it in the caller's trace.
    val callerContext = Context.current()
    val started = executionQueue.submit(workflowId) { release =>
      // Tells every session the run left the line, which nothing else does before the execution's
      // first state, after the slow part of the start. Under the lock, so after any place in line
      // read before the run left it, which would show the run as waiting again.
      publish(WorkflowStateEvent(aggregatedStateToString(READY)))
      val scope = callerContext.makeCurrent()
      try initExecutionService(req, userOpt, sessionUri, release)
      catch {
        // Told while this run still holds its start, so that a newer run of this workflow cannot
        // start first; and not into the previous run's state stores, which the start tore down.
        case error: Throwable =>
          logger.error("a run failed to start", error)
          val fatalError = WorkflowFatalError(
            COMPILATION_ERROR,
            Timestamp(Instant.now),
            error.toString,
            getStackTraceWithAllCauses(error),
            "unknown operator"
          )
          publish(WorkflowErrorEvent(Seq(fatalError)))
          throw error
      } finally scope.close()
    }
    publishPlaceInLine()
    started
  }

  /**
    * Whether a run of this workflow waits in line or is starting: either way it starts in this
    * workflow's state, after the current execution.
    */
  def hasRunWaiting: Boolean =
    // In that order, since a run leaves the line and starts in one step under the queue's lock.
    executionQueue.isInLine(workflowId) || executionQueue.startUnderWay(workflowId).isDefined

  /**
    * Takes this workflow's waiting run out of the queue, or, given `run`, only the run whose
    * `submitExecution` returned `run`. False when there is no such run waiting.
    */
  def cancelQueuedExecution(run: Option[CompletableFuture[Unit]] = None): Boolean =
    // The kill is told before the line hears of the move, which a newer run's place may follow.
    // The line tells every workflow under this lock, which cannot deadlock: see placesMovedSubject.
    placeInLineLock.synchronized {
      executionQueue.cancel(
        workflowId,
        run,
        onRemoved = () => publish(WorkflowStateEvent(aggregatedStateToString(KILLED)))
      )
    }

  /**
    * This workflow's execution, once a run of it that left the queue has started, or failed to.
    * Such a run starts on another thread, and a command meant for it would otherwise reach the run
    * before it.
    */
  def executionAfterStart(): Option[WorkflowExecutionService] = {
    executionQueue.startUnderWay(workflowId).foreach(_.handle((_: Unit, _: Throwable) => ()).join())
    currentExecution
  }

  /**
    * This workflow's execution now, without waiting for a start under way. `Option`, since
    * `executionService` is a BehaviorSubject with no initial value.
    */
  def currentExecution: Option[WorkflowExecutionService] = Option(executionService.getValue)

  /**
    * Starts a run of a request that [[submitExecution]] checked, once the queue admits it.
    * `releaseSlot` frees the run's slot, which happens when the run finishes or is torn down.
    */
  protected def initExecutionService(
      req: WorkflowExecuteRequest,
      userOpt: Option[User],
      sessionUri: URI,
      releaseSlot: () => Unit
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
        req.warehouseId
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
          req,
          executionStateStore,
          errorHandler,
          uid,
          userEmailOpt,
          sessionUri,
          releaseSlot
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
