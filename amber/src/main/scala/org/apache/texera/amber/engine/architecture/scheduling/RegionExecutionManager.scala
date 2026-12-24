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

package org.apache.texera.amber.engine.architecture.scheduling

import com.twitter.util.{Duration, Future, Local, Promise, Return, Throw, Time, Timer, TimerTask}
import org.apache.pekko.pattern.gracefulStop
import org.apache.texera.amber.core.WorkflowRuntimeException
import org.apache.texera.amber.core.state.State
import org.apache.texera.amber.core.storage.{DocumentFactory, RepositoryMountManager, VFSURIFactory}
import org.apache.texera.amber.core.virtualidentity.{ActorVirtualIdentity, OperatorIdentity}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PhysicalLink, PhysicalOp}
import org.apache.texera.amber.engine.architecture.common.{
  PekkoActorRefMappingService,
  PekkoActorService,
  ExecutorDeployment
}
import org.apache.texera.amber.engine.architecture.coordinator.Coordinator
import org.apache.texera.amber.engine.architecture.coordinator.execution.{
  OperatorExecution,
  RegionExecution,
  WorkflowExecution
}
import org.apache.texera.amber.engine.architecture.coordinator.{
  CoordinatorConfig,
  ExecutionStatsUpdate,
  OperatorPortResultUriAvailable,
  RuntimeStatisticsPersist,
  WorkerAssignmentUpdate
}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands._
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.EmptyReturn
import org.apache.texera.amber.engine.architecture.scheduling.config.{
  InputPortConfig,
  OperatorConfig,
  OutputPortConfig,
  ResourceConfig
}
import org.apache.texera.amber.engine.architecture.sendsemantics.partitionings.Partitioning
import org.apache.texera.amber.engine.common.{AmberLogging, Utils}
import org.apache.texera.amber.engine.common.rpc.AsyncRPCClient
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.web.SessionState
import org.apache.texera.web.model.websocket.event.RegionStateEvent

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.{Future => ScalaFuture}
import scala.concurrent.duration.{Duration => ScalaDuration, FiniteDuration}
import scala.util.{Failure, Success}

object RegionExecutionManager {

  // Terminating a region is deterministic: `EndWorker` plus `gracefulStop` either succeed, or the
  // engine has a bug that retrying cannot fix. Retries therefore only ride out a transient
  // failure. With `Utils.retry`'s doubling backoff and a 6s timeout per attempt
  // (5s gracefulStop + 1s drain allowance), 4 attempts take ~25.4s
  // in the worst case (4 × 6s + 1.4s backoff), compared with the former
  // 150 attempts at a flat 200ms, which held a whole region's teardown for ~30s before failure.
  private[scheduling] val DefaultMaxTerminationAttempts: Int = 4

  private[scheduling] val DefaultKillRetryBaseBackoffMs: Long = 200L

  private[scheduling] val DefaultGracefulStopTimeoutMs: Long = 5000L
  private[scheduling] val DefaultTerminationDrainAllowanceMs: Long = 1000L

  private[scheduling] val DefaultTerminationTimeoutMs: Long =
    DefaultGracefulStopTimeoutMs + DefaultTerminationDrainAllowanceMs
}

/**
  * The executor of a region.
  *
  * We currently use a two-phase execution scheme to handle input-port dependency relationships. This is based on these
  * assumptions:
  *
  *  - We only allow input port dependencies where the input ports of a region can be grouped as two layers, with one
  *    layer of “dependee” ports and another layer of “depender” ports. We do not allow the case where an input port
  *    can both be a dependee and a depender.
  *  - We only allow depender ports to send data to output ports. Depenee input ports cannot send data to output ports.
  *  - All the physical operators must have output ports so that we can use the existence of output ports to decide
  *    whether to `FinalizeExecutor()` for a worker. (See `OutputManager.finalizeOutput()`)
  *
  * Under these assumptions, we can `syncStatusAndTransitionRegionExecutionPhase` for a region in this sequence:
  *
  * 0. `Unexecuted`
  *
  * 1. `ExecutingDependeePortsPhase`: All the dependee input ports are executed first until they complete.
  *    The corresponding workers of those input ports are also started in this phase. No output ports are allowed. If no
  *    dependee ports exist in a region, this first phase will be skipped.
  *
  * 2. `ExecutingNonDependeePortsPhase`: All other ports (non-dependee input ports, output ports) and
  *    their workers are executed. Region completion is indicated by the completion of all the ports when in this phase.
  *
  * 3. `Completed`
  */
class RegionExecutionManager(
    region: Region,
    isRestart: Boolean,
    workflowExecution: WorkflowExecution,
    asyncRPCClient: AsyncRPCClient,
    coordinatorConfig: CoordinatorConfig,
    actorService: PekkoActorService,
    actorRefService: PekkoActorRefMappingService,
    // Region-termination retry budget, handed to `Utils.retry`: `maxTerminationAttempts`
    // attempts, waiting `killRetryBaseBackoffMs` before the first retry and doubling after each.
    maxTerminationAttempts: Int = RegionExecutionManager.DefaultMaxTerminationAttempts,
    killRetryBaseBackoffMs: Long = RegionExecutionManager.DefaultKillRetryBaseBackoffMs,
    // Optional custom timer for tests (e.g. `RecordingInlineTimer`); defaults to Pekko's shared
    // scheduler via `actorService` so each region does not spawn its own timer thread.
    killRetryTimer: Option[Timer] = None,
    terminationTimeoutMs: Long = RegionExecutionManager.DefaultTerminationTimeoutMs,
    gracefulStopTimeoutMs: Long = RegionExecutionManager.DefaultGracefulStopTimeoutMs,
    // Loop bookkeeping addresses (Loop Start logical op id -> its input
    // port's BASE materialization URI), shipped to every worker in
    // InitializeExecutorRequest. See WorkflowExecutionManager.loopStartPortUris.
    loopStartPortUris: Map[String, String] = Map.empty,
    // Mounts the repositories a region's operators name; a parameter so a test can observe it.
    ensureMounted: Set[String] => Unit = RepositoryMountManager.ensureAllMounted,
    // Loop Start and End ids whose workers run this region execution as a loop
    // continuation. See WorkflowExecutionManager.markLoopContinuation.
    continuationBoundaries: Set[OperatorIdentity] = Set.empty
) extends AmberLogging {

  initRegionExecution()

  private sealed trait RegionExecutionPhase
  private case object Unexecuted extends RegionExecutionPhase
  private case object ExecutingDependeePortsPhase extends RegionExecutionPhase
  private case object ExecutingNonDependeePortsPhase extends RegionExecutionPhase
  private case object Completed extends RegionExecutionPhase

  private val currentPhaseRef: AtomicReference[RegionExecutionPhase] = new AtomicReference(
    Unexecuted
  )
  private val terminationFutureRef: AtomicReference[Future[Unit]] = new AtomicReference(null)
  // Both launch phases pass through launchPhaseExecutionInternal; the second must await the
  // first's mount rather than repeat it or race past it, hence a shared future, not a flag.
  private val mountFutureRef: AtomicReference[Future[Unit]] = new AtomicReference(null)

  // Schedules delayed tasks on Pekko's shared scheduler (or a test-supplied timer) and dispatches
  // each callback onto the coordinator actor mailbox so termination retries and timeouts neither
  // spawn a per-region timer thread nor touch coordinator state off-thread.
  private val coordinatorTimer: Timer = new Timer {
    private def toFiniteDelay(when: Time): FiniteDuration = {
      val delayNanos = (when - Time.now).inNanoseconds
      FiniteDuration(math.max(0L, delayNanos), TimeUnit.NANOSECONDS)
    }

    private def dispatchOnCoordinator(
        schedule: (() => Unit) => () => Unit
    )(f: => Unit): TimerTask = {
      val cancelled = new AtomicBoolean(false)
      val savedLocals = Local.save()
      val cancelUnderlying = schedule(() =>
        if (!cancelled.get()) {
          actorService.self ! Coordinator.RunOnCoordinatorThread(() =>
            if (!cancelled.get()) {
              Local.let(savedLocals)(f)
            }
          )
        }
      )
      new TimerTask {
        override def cancel(): Unit = {
          cancelled.set(true)
          cancelUnderlying()
        }
      }
    }

    override def scheduleOnce(when: Time)(f: => Unit): TimerTask =
      killRetryTimer match {
        case Some(timer) =>
          dispatchOnCoordinator { task =>
            val underlying = timer.schedule(when)(task())
            () => underlying.cancel()
          }(f)
        case None =>
          dispatchOnCoordinator { task =>
            val cancellable = actorService.scheduleOnce(toFiniteDelay(when), task)
            () => cancellable.cancel()
          }(f)
      }

    override def schedulePeriodically(when: Time, period: Duration)(f: => Unit): TimerTask =
      throw new UnsupportedOperationException("coordinatorTimer does not support periodic tasks")

    override def stop(): Unit = ()
  }

  private def asTwitterOnCoordinatorThread[T](sf: ScalaFuture[T]): Future[T] = {
    val promise = Promise[T]()
    val savedLocals = Local.save()
    sf.onComplete { result =>
      actorService.self ! Coordinator.RunOnCoordinatorThread(() =>
        Local.let(savedLocals) {
          result match {
            case Success(value)     => promise.setValue(value)
            case Failure(exception) => promise.setException(exception)
          }
        }
      )
    }(actorService.ec)
    promise
  }

  /**
    * Sync the status of `RegionExecution` and transition this manager's phase to `Completed` only when the
    * manager is currently in `ExecutingNonDependeePortsPhase`, all the ports of this region are completed, and
    * all workers in this region are terminated.
    *
    * Additionally, this method will also terminate all the workers of this region:
    *
    * 1.  An `EndWorker` control message is first sent to all the workers. We wait for all workers to reply that they
    * have finished processing all control messages; a worker that has not fails the request, and
    * `terminateWorkersWithRetry` re-sends `EndWorker` after `killRetryDelay`.
    *
    * Because a worker rejects `EndWorker` while work is still queued for it, termination must not be triggered from
    * inside the handler of a request sent by one of these workers — the `EndWorker` would be emitted before that
    * handler's own reply and overtake it on their shared FIFO control channel. Such handlers therefore send themselves
    * a `CoordinatorInitiateAdvanceRegionExecutions` instead of advancing inline, which defers the advance that reaches
    * here to a later coordinator round (see `PortCompletedHandler`). That orders the replies already produced; for one
    * the coordinator has not produced yet, `EndHandler` does not count a queued reply as work.
    *
    * 2. Only after all workers have processed all control messages do we send a `gracefulStop` (pekko message) to each
    * worker. JVM workers will be terminated by `gracefulStop`. Python proxy workes will also be terminated by
    * `gracefulStop`, whose termination logic will also kill the PVMs.
    */
  private def tryCompleteRegionExecution(): Future[Unit] = {
    // Only `ExecutingNonDependeePortsPhase` can transition to `Completed`
    if (currentPhaseRef.get != ExecutingNonDependeePortsPhase) {
      return Future.Unit
    }

    // Sync the status with RegionExecution
    val regionExecution = workflowExecution.getRegionExecution(region.id)
    if (!regionExecution.isCompleted) {
      return Future.Unit
    }

    val existingTerminationFuture = terminationFutureRef.get
    if (existingTerminationFuture != null) {
      existingTerminationFuture
    } else {
      val terminationFuture = terminateWorkersWithRetry(regionExecution).flatMap { _ =>
        // Set this manager's status to be completed so that subsequent regions can be started by
        // WorkflowExecutionManager.
        setPhase(Completed)
        Future.Unit
      }
      if (terminationFutureRef.compareAndSet(null, terminationFuture)) {
        terminationFuture
      } else {
        terminationFutureRef.get
      }
    }
  }

  private def terminateWorkers(regionExecution: RegionExecution) = {
    implicit val timer: Timer = coordinatorTimer
    val killTimeout = Duration.fromMilliseconds(terminationTimeoutMs)
    // 1. Send EndWorkers to every worker.
    val endWorkerRequests =
      regionExecution.getAllOperatorExecutions.flatMap {
        case (_, opExec) =>
          opExec.getWorkerIds.map { workerId =>
            asyncRPCClient.workerInterface
              .endWorker(EmptyRequest(), asyncRPCClient.mkContext(workerId))
          }
      }.toSeq

    val terminationAttempt =
      Future
        .collect(endWorkerRequests)
        .unit
        .flatMap { _ =>
          // 2. Only send GracefulStops after all EndWorkers have succeeded.
          val gracefulStopRequests =
            regionExecution.getAllOperatorExecutions.flatMap {
              case (_, opExec) =>
                opExec.getWorkerIds.map { workerId =>
                  val actorRef = actorRefService.getActorRef(workerId)
                  asTwitterOnCoordinatorThread(
                    gracefulStop(
                      actorRef,
                      ScalaDuration(
                        gracefulStopTimeoutMs,
                        TimeUnit.MILLISECONDS
                      )
                    )
                  )
                }
            }.toSeq

          Future.collect(gracefulStopRequests).unit
        }
        .within(killTimeout)

    // 3. Clean up only after graceful termination succeeds. Because `gracefulStop` settles via
    // `RunOnCoordinatorThread` (and an empty region completes synchronously on the caller's
    // coordinator turn), this runs directly on the coordinator thread without a second mailbox hop.
    terminationAttempt.transform {
      case Return(_) =>
        logger.debug(s"Region ${region.id.id} successfully terminated.")
        regionExecution.getAllOperatorExecutions.foreach {
          case (_, opExec) =>
            opExec.getWorkerIds.foreach { workerId =>
              // Runs on the coordinator thread so worker-state writes stay serialized with reads.
              // Removing the actorRef stops other actors from reaching the stopped worker, and
              // removing control channels prevents restarted regions (which reuse actorId) from
              // reusing old sequence numbers and having new workers drop commands as duplicates.
              opExec.getWorkerExecution(workerId).forceTerminate()
              asyncRPCClient.inputGateway.removeControlChannel(workerId)
              asyncRPCClient.outputGateway.removeControlChannel(workerId)
              actorRefService.removeActorRef(workerId)
            }
        }
        Future.Unit
      case Throw(err) =>
        logger.warn(s"Error when terminating region ${region.id}.")
        Future.exception(err) // propagate failure
    }
  }

  private def terminateWorkersWithRetry(regionExecution: RegionExecution): Future[Unit] = {
    Utils
      .retry(
        attempts = maxTerminationAttempts,
        baseBackoffTimeInMS = killRetryBaseBackoffMs,
        timer = coordinatorTimer,
        onRetry = (err, attempt, backoffTimeInMS) =>
          logger.warn(
            s"Failed to terminate region ${region.id.id} on attempt $attempt of " +
              s"$maxTerminationAttempts. Retrying in $backoffTimeInMS ms.",
            err
          )
      ) {
        terminateWorkers(regionExecution)
      }
      .rescue {
        // Every attempt failed. Name the workers that are still alive so the user can act on it.
        case err =>
          val workerIds = regionExecution.getAllOperatorExecutions.flatMap {
            case (_, opExec) => opExec.getWorkerIds
          }.toSeq
          val attemptsLabel =
            if (maxTerminationAttempts <= 1) "1 attempt" else s"$maxTerminationAttempts attempts"
          logger.error(
            s"Region ${region.id.id} could not be terminated after $attemptsLabel; giving up. " +
              s"Workers still not terminated: ${workerIds.mkString(", ")}.",
            err
          )
          Future.exception(
            new IllegalStateException(
              s"Region ${region.id.id} could not be terminated after $attemptsLabel " +
                s"(workers still not terminated: ${workerIds.mkString(", ")}).",
              err
            )
          )
      }
  }

  def isCompleted: Boolean = currentPhaseRef.get == Completed

  /**
    * Returns the region termination future if termination has been initiated.
    * This is only set by `tryCompleteRegionExecution()`.
    */
  def getTerminationFutureOpt: Option[Future[Unit]] = Option(terminationFutureRef.get)

  /**
    * This will sync and transition the region execution phase from one to another depending on its current phase:
    *
    * `Unexecuted` -> `ExecutingDependeePortsPhase` -> `ExecutingNonDependeePortsPhase` -> `Completed`
    */
  def syncStatusAndTransitionRegionExecutionPhase(): Future[Unit] =
    currentPhaseRef.get match {
      case Unexecuted =>
        executeDependeePortPhase()
      case ExecutingDependeePortsPhase =>
        val regionExecution = workflowExecution.getRegionExecution(region.id)
        if (
          region.getOperators.forall { op =>
            val operatorExecution = regionExecution.getOperatorExecution(op.id)
            op.dependeeInputs.forall { dependeePortId =>
              operatorExecution.isInputPortCompleted(dependeePortId)
            }
          }
        ) {
          // All dependee ports are completed. Can proceed with the next phase.
          executeNonDependeePortPhase()
        } else {
          // Some dependee ports are still executing. Continue with this phase.
          Future.Unit
        }
      case ExecutingNonDependeePortsPhase =>
        tryCompleteRegionExecution()
      case Completed =>
        // Already completed, no further action needed.
        Future.Unit
    }

  private def executeDependeePortPhase(): Future[Unit] = {
    setPhase(ExecutingDependeePortsPhase)
    if (!region.getOperators.exists(_.dependeeInputs.nonEmpty)) {
      // Skip to the next phase when there are no dependee input ports
      return syncStatusAndTransitionRegionExecutionPhase()
    }
    val ops = region.getOperators.filter(_.dependeeInputs.nonEmpty)

    launchPhaseExecutionInternal(
      ops,
      () => assignPorts(region, isDependeePhase = true),
      () => Future.value(Seq.empty),
      () => sendStarts(region, isDependeePhase = true)
    )
  }

  private def executeNonDependeePortPhase(): Future[Unit] = {
    setPhase(ExecutingNonDependeePortsPhase)
    // Allocate output port storage objects
    region.resourceConfig.get.portConfigs
      .collect {
        case (id, cfg: OutputPortConfig) => id -> cfg
      }
      .foreach {
        case (pid, cfg) =>
          createOutputPortStorageObjects(Map(pid -> cfg))
      }

    val ops = region.getOperators.filter(_.dependeeInputs.isEmpty)

    launchPhaseExecutionInternal(
      ops,
      () => assignPorts(region, isDependeePhase = false),
      () => connectChannels(region.getLinks),
      () => sendStarts(region, isDependeePhase = false)
    )
  }

  /**
    * Mount every repository this region's operators name before any of them receives its code,
    * which already refers to the mount paths. It happens here rather than in a worker because
    * workers are created before either phase launches. Operators carry no mount code: they only
    * name what they need, through `PhysicalOp.mountLocators`.
    */
  private def mountRegionRepositories(): Future[Unit] = {
    val mount = Promise[Unit]()
    if (mountFutureRef.compareAndSet(null, mount)) {
      mount.become(Future {
        val locators = region.getOperators.flatMap(_.mountLocators)
        if (locators.nonEmpty) ensureMounted(locators)
      })
    }
    mountFutureRef.get
  }

  /**
    * Unified logic for launching either of the two phases asynchronously.
    */
  private def launchPhaseExecutionInternal(
      operatorsToRun: Set[PhysicalOp],
      assignPortsLogic: () => Future[Seq[EmptyReturn]],
      connectChannelsLogic: () => Future[Seq[EmptyReturn]],
      startWorkersLogic: () => Future[Seq[Unit]]
  ): Future[Unit] = {

    val resourceConfig = region.resourceConfig.get
    val regionExecution = workflowExecution.getRegionExecution(region.id)

    val stats = workflowExecution.getAllRegionExecutionsStats
    asyncRPCClient.sendToClient(ExecutionStatsUpdate(stats))
    asyncRPCClient.sendToClient(RuntimeStatisticsPersist(stats))
    asyncRPCClient.sendToClient(
      WorkerAssignmentUpdate(
        operatorsToRun
          .map(_.id)
          .map { pid =>
            pid.logicalOpId.id -> regionExecution
              .getOperatorExecution(pid)
              .getWorkerIds
              .map(_.name)
              .toList
          }
          .toMap
      )
    )
    Future(())
      .flatMap(_ => mountRegionRepositories())
      .flatMap(_ => initExecutors(operatorsToRun, resourceConfig))
      .flatMap(_ => assignPortsLogic())
      .flatMap(_ => connectChannelsLogic())
      .flatMap(_ => openOperators(operatorsToRun))
      .flatMap(_ => startWorkersLogic())
      .unit
  }

  /**
    * Initialize the execution states of all the operators in the region, and also create workers for each operator.
    */
  private def initRegionExecution(): Unit = {
    val resourceConfig = region.resourceConfig.get
    val regionExecution = workflowExecution.getRegionExecution(region.id)

    region.getOperators.foreach { physicalOp =>
      val existOpExecution =
        workflowExecution.getAllRegionExecutions.exists(_.hasOperatorExecution(physicalOp.id))

      val operatorExecution = regionExecution.initOperatorExecution(
        physicalOp.id,
        if (existOpExecution)
          Some(workflowExecution.getLatestOperatorExecution(physicalOp.id))
        else
          None
      )

      if (!existOpExecution) {
        buildOperator(
          actorService,
          physicalOp,
          resourceConfig.operatorConfigs(physicalOp.id),
          operatorExecution
        )
      }
    }
  }

  private def buildOperator(
      actorService: PekkoActorService,
      physicalOp: PhysicalOp,
      operatorConfig: OperatorConfig,
      operatorExecution: OperatorExecution
  ): Unit = {
    ExecutorDeployment.createWorkers(
      physicalOp,
      actorService,
      operatorExecution,
      operatorConfig,
      coordinatorConfig.stateRestoreConfOpt,
      coordinatorConfig.faultToleranceConfOpt
    )
  }

  /**
    * Tags a failed worker RPC with the worker it targeted, so the `FatalError` surfaced for a
    * region that cannot be launched can point at the failing operator/worker.
    */
  private def attributeFailureTo[T](workerId: ActorVirtualIdentity)(rpc: Future[T]): Future[T] =
    rpc.rescue {
      case err: WorkflowRuntimeException if err.relatedWorkerId.isDefined => Future.exception(err)
      case err =>
        Future.exception(new WorkflowRuntimeException(err.getMessage, err, Some(workerId)))
    }

  private def initExecutors(
      operators: Set[PhysicalOp],
      resourceConfig: ResourceConfig
  ): Future[Seq[EmptyReturn]] = {
    Future
      .collect(
        operators
          .flatMap(physicalOp => {
            val workerConfigs = resourceConfig.operatorConfigs(physicalOp.id).workerConfigs
            val opExecInitInfo = physicalOp.executableOpExecInitInfo
            workerConfigs.map(_.workerId).map { workerId =>
              attributeFailureTo(workerId)(
                asyncRPCClient.workerInterface.initializeExecutor(
                  InitializeExecutorRequest(
                    workerConfigs.length,
                    opExecInitInfo,
                    physicalOp.isSourceOperator,
                    loopStartPortUris,
                    isLoopContinuation = continuationBoundaries.contains(physicalOp.id.logicalOpId)
                  ),
                  asyncRPCClient.mkContext(workerId)
                )
              )
            }
          })
          .toSeq
      )
  }

  private def assignPorts(
      region: Region,
      isDependeePhase: Boolean
  ): Future[Seq[EmptyReturn]] = {
    val resourceConfig = region.resourceConfig.get
    Future.collect(
      region.getOperators
        .flatMap { physicalOp: PhysicalOp =>
          // assign input ports
          val inputPortMapping = physicalOp.inputPorts
            .filter {
              case (portId, _) =>
                // keep only the ports that belong to the requested phase
                isDependeePhase == physicalOp.dependeeInputs.contains(portId)
            }
            .flatMap {
              case (inputPortId, (_, _, Right(schema))) =>
                val globalInputPortId = GlobalPortIdentity(physicalOp.id, inputPortId, input = true)
                val (storageURIs, partitionings) =
                  resourceConfig.portConfigs.get(globalInputPortId) match {
                    case Some(cfg: InputPortConfig) =>
                      (cfg.storagePairs.map(_._1.toString), cfg.storagePairs.map(_._2))
                    case _ => (List.empty[String], List.empty[Partitioning])
                  }
                Some(globalInputPortId -> (storageURIs, partitionings, schema))
              case _ => None
            }

          // Currently an output port uses the same AssignPortRequest as an Input port.
          // However, an output port does not need a list of URIs or partitionings.
          // TODO: Separate AssignPortRequest for Input and Output Ports

          // assign output ports (only for non-dependee phase)
          val outputPortMapping =
            if (isDependeePhase) {
              Iterable.empty
            } else {
              physicalOp.outputPorts
                .filter {
                  case (outputPortId, _) =>
                    val globalInputPortId = GlobalPortIdentity(physicalOp.id, outputPortId)
                    region.getPorts.contains(globalInputPortId)
                }
                .flatMap {
                  case (outputPortId, (_, _, Right(schema))) =>
                    val storageURI = resourceConfig.portConfigs
                      .collectFirst {
                        case (gid, cfg: OutputPortConfig)
                            if gid == GlobalPortIdentity(
                              opId = physicalOp.id,
                              portId = outputPortId
                            ) =>
                          cfg.storageURIBase.toString
                      }
                      .getOrElse("")
                    Some(
                      GlobalPortIdentity(physicalOp.id, outputPortId) -> (List(
                        storageURI
                      ), List.empty, schema)
                    )
                  case _ => None
                }
            }

          inputPortMapping ++ outputPortMapping
        }
        // Issue AssignPort control messages to each worker.
        .flatMap {
          case (globalPortId, (storageUris, partitionings, schema)) =>
            resourceConfig.operatorConfigs(globalPortId.opId).workerConfigs.map(_.workerId).map {
              workerId =>
                attributeFailureTo(workerId)(
                  asyncRPCClient.workerInterface.assignPort(
                    AssignPortRequest(
                      globalPortId.portId,
                      globalPortId.input,
                      schema.toRawSchema,
                      storageUris,
                      partitionings
                    ),
                    asyncRPCClient.mkContext(workerId)
                  )
                )
            }
        }
        .toSeq
    )
  }

  private def connectChannels(links: Set[PhysicalLink]): Future[Seq[EmptyReturn]] = {
    Future.collect(
      links.map { link: PhysicalLink =>
        asyncRPCClient.coordinatorInterface.linkWorkers(
          LinkWorkersRequest(link),
          asyncRPCClient.mkContext(COORDINATOR)
        )
      }.toSeq
    )
  }

  private def openOperators(operators: Set[PhysicalOp]): Future[Seq[EmptyReturn]] = {
    Future
      .collect(
        operators
          .map(_.id)
          .flatMap(opId =>
            workflowExecution.getRegionExecution(region.id).getOperatorExecution(opId).getWorkerIds
          )
          .map { workerId =>
            attributeFailureTo(workerId)(
              asyncRPCClient.workerInterface
                .openExecutor(EmptyRequest(), asyncRPCClient.mkContext(workerId))
            )
          }
          .toSeq
      )
  }

  private def sendStarts(
      region: Region,
      isDependeePhase: Boolean
  ): Future[Seq[Unit]] = {
    val stats = workflowExecution.getAllRegionExecutionsStats
    asyncRPCClient.sendToClient(ExecutionStatsUpdate(stats))
    asyncRPCClient.sendToClient(RuntimeStatisticsPersist(stats))
    val allStarterOperators = region.getStarterOperators
    val starterOpsForThisPhase =
      if (isDependeePhase) allStarterOperators.filter(_.dependeeInputs.nonEmpty)
      else allStarterOperators
    Future.collect(
      starterOpsForThisPhase
        .map(_.id)
        .flatMap { opId =>
          workflowExecution
            .getRegionExecution(region.id)
            .getOperatorExecution(opId)
            .getWorkerIds
            .map { workerId =>
              attributeFailureTo(workerId)(
                asyncRPCClient.workerInterface
                  .startWorker(EmptyRequest(), asyncRPCClient.mkContext(workerId))
              ).map(resp =>
                // Update worker state, ordered by the worker's logical state version
                // (not arrival time) so this RUNNING snapshot cannot clobber a later
                // COMPLETED if the response arrives after the worker has finished.
                workflowExecution
                  .getRegionExecution(region.id)
                  .getOperatorExecution(opId)
                  .getWorkerExecution(workerId)
                  .updateState(resp.stateVersion, resp.state)
              )
            }
        }
        .toSeq
    )
  }

  private def createOutputPortStorageObjects(
      portConfigs: Map[GlobalPortIdentity, OutputPortConfig]
  ): Unit = {
    portConfigs.foreach {
      case (outputPortId, portConfig) =>
        val portBaseURI = portConfig.storageURIBase
        val resultURI = VFSURIFactory.resultURI(portBaseURI)
        val stateURI = VFSURIFactory.stateURI(portBaseURI)
        val schema =
          region.getOperator(outputPortId.opId).outputPorts(outputPortId.portId)._3 match {
            case Right(resolvedSchema) => resolvedSchema
            case Left(cause)           =>
              // The output port schema failed to resolve (e.g. a dataset the workflow reads is not
              // shared with the running user, making its file and inferred schema unavailable).
              // Surface the underlying cause instead of a generic "Schema is missing" (issue #3546).
              val reason = Option(cause.getMessage).getOrElse(cause.toString)
              logger.error(s"Output schema unavailable for port $outputPortId", cause)
              throw new IllegalStateException(
                s"Failed to resolve the output schema: $reason",
                cause
              )
          }
        // An output port whose storage accumulates across region re-executions
        // (e.g. a LoopEnd port, whose output builds up over the iterations of
        // its own loop) sets `reuseStorage`. When set, the port's existing
        // document is kept and reopened on each re-run; when unset, a fresh one
        // is created. Read per output port -- storage behavior is port-specific.
        // (The inner LoopEnd of a nested loop additionally drops its output
        // once per outer iteration on the Python worker side in
        // MainLoop._process_state_frame, which is orthogonal to this.)
        val outputPort = region.getOperator(outputPortId.opId).outputPorts(outputPortId.portId)._1
        val reuseStorage = outputPort.reuseStorage
        Seq((resultURI, schema), (stateURI, State.schema)).foreach {
          case (uri, sch) =>
            DocumentFactory.createOrReuseDocument(uri, sch, reuseStorage)
        }
        if (!isRestart) {
          asyncRPCClient.sendToClient(
            OperatorPortResultUriAvailable(outputPortId, resultURI, outputPort.mode)
          )
        }
    }
  }

  private def setPhase(phase: RegionExecutionPhase): Unit = {
    currentPhaseRef.set(phase)
    SessionState.getAllSessionStates.foreach { state =>
      state.send(RegionStateEvent(region.id.id, phase.toString))
    }
  }

  override def actorId: ActorVirtualIdentity = COORDINATOR
}
