/**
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

import { Inject, Injectable, DOCUMENT } from "@angular/core";
import {
  BehaviorSubject,
  combineLatest,
  distinctUntilChanged,
  interval,
  map,
  merge,
  mergeMap,
  Observable,
  ReplaySubject,
  startWith,
  Subject,
  Subscription,
} from "rxjs";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { WorkflowGraphReadonly } from "../workflow-graph/model/workflow-graph";
import {
  ExecutionState,
  ExecutionStateInfo,
  LogicalOperator,
  LogicalPlan,
} from "../../types/execute-workflow.interface";
import { WorkflowWebsocketService } from "../workflow-websocket/workflow-websocket.service";
import {
  OperatorCurrentTuples,
  RegionStateEvent,
  RegionUpdateEvent,
  ReplayExecutionInfo,
  TexeraWebsocketEvent,
  WorkflowFatalError,
} from "../../types/workflow-websocket.interface";
import { isEqual } from "lodash-es";
import { PAGINATION_INFO_STORAGE_KEY, ResultPaginationInfo } from "../../types/result-table.interface";
import { sessionGetObject, sessionSetObject } from "../../../common/util/storage";
import { Version as version } from "src/environments/version";
import { NotificationService } from "src/app/common/service/notification/notification.service";
import { exhaustiveGuard } from "../../../common/util/switch";
import { WorkflowStatusService } from "../workflow-status/workflow-status.service";
import { intersection } from "../../../common/util/set";
import { WorkflowContent, WorkflowSettings } from "../../../common/type/workflow";
import { OperatorPredicate } from "../../types/workflow-common.interface";

import { ComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { unavailableComputingUnitReason } from "../../../common/util/computing-unit.util";
import { WarehouseService } from "../../../common/service/warehouse/warehouse.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { isMacro, MacroDefinition, macroType, mergeMacroDefinitions } from "../../../common/util/workflow-macro";
import { toLogicalGraph } from "@texera/workflow-macros";
import { MacroTerminal } from "../macro/macro-terminals";

// TODO: change this declaration
export const FORM_DEBOUNCE_TIME_MS = 150;

/**
 * ExecuteWorkflowService sends the current workflow data to the backend
 *  for execution, then receives backend's response and broadcast it to other components.
 *
 * ExecuteWorkflowService transforms the frontend workflow graph
 *  into backend API compatible workflow graph before sending the request.
 *
 * Components should call executeWorkflow() function to execute the current workflow
 *
 * Components and Services should subscribe to getExecuteStartedStream()
 *  in order to capture the event of workflow graph starts executing.
 *
 * Components and Services subscribe to getExecuteEndedStream()
 *  for the event of the execution result (or errro) returned by the backend.
 *
 * @author Zuozhi Wang
 * @author Henry Chen
 */
@Injectable({
  providedIn: "root",
})
export class ExecuteWorkflowService {
  private currentState: ExecutionStateInfo = {
    state: ExecutionState.Uninitialized,
  };
  private executionStateStream = new Subject<{
    previous: ExecutionStateInfo;
    current: ExecutionStateInfo;
  }>();

  private regionUpdateStream = new ReplaySubject<RegionUpdateEvent>(1);
  private regionStateStream = new Subject<RegionStateEvent>();
  private regionStates = new Map<number, RegionStateEvent>();

  // TODO: move this to another service, or redesign how this
  //   information is stored on the frontend.
  private assignedWorkerIds: Map<string, readonly string[]> = new Map();
  /**
   * The clock for the current run, as an anchor rather than a snapshot: the backend sends
   * `ExecutionDurationUpdateEvent` exactly twice per run -- once just after `startTimeStamp` is
   * written, carrying a few milliseconds, and once when `endTimeStamp` is -- so the reported number
   * stands still for the whole run and only the local tick advances it. Anchored, any view can work
   * out how long the run has been going whenever it mounts.
   */
  private durationAnchor: { reported: number; at: number; isRunning: boolean } = {
    reported: 0,
    at: 0,
    isRunning: false,
  };
  /** Ticks while a run is going; replays the current value to a view that mounts mid-run. */
  private readonly executionDuration = new BehaviorSubject<number>(0);
  private durationTicker?: Subscription;
  private pendingReplay?: symbol;

  constructor(
    private workflowActionService: WorkflowActionService,
    private workflowWebsocketService: WorkflowWebsocketService,
    private workflowStatusService: WorkflowStatusService,
    private notificationService: NotificationService,
    @Inject(DOCUMENT) private document: Document,
    private computingUnitStatusService: ComputingUnitStatusService,
    private warehouseService: WarehouseService,
    private config: GuiConfigService
  ) {
    workflowWebsocketService.websocketEvent().subscribe(event => {
      switch (event.type) {
        case "RegionUpdateEvent":
          this.regionStates.clear();
          this.regionUpdateStream.next(event);
          break;
        case "RegionStateEvent":
          this.regionStates.set(event.id, event);
          this.regionStateStream.next(event);
          break;
        case "WorkerAssignmentUpdateEvent":
          this.assignedWorkerIds.set(event.operatorId, event.workerIds);
          break;
        case "ExecutionDurationUpdateEvent":
          this.anchorDuration(event.duration, event.isRunning);
          break;
        default:
          // workflow status related event
          this.handleReconfigurationEvent(event);
          const newState = this.handleExecutionEvent(event);
          if (newState !== undefined) {
            this.updateExecutionState(newState);
          }
      }
    });

    // Ends an in-flight run once its unit is gone or Failed and the socket is down; console and results are kept.
    combineLatest([
      computingUnitStatusService.getSelectedComputingUnit(),
      workflowWebsocketService.getConnectionStatusStream(),
    ]).subscribe(([unit, connected]) => {
      const unitLost = unit === null || unit.status === "Failed";
      if (!connected && unitLost && this.isExecutionInFlight(this.currentState.state)) {
        this.resetExecutionAndWorkers();
      }
    });
  }

  public handleReconfigurationEvent(event: TexeraWebsocketEvent) {
    switch (event.type) {
      case "ModifyLogicResponse":
        if (!event.isValid) {
          this.notificationService.error(event.errorMessage);
        } else {
          this.notificationService.info("reconfiguration registered");
        }
        return;
      case "ModifyLogicCompletedEvent":
        this.notificationService.info("reconfiguration on operator(s) " + event.opIds + " complete");
    }
  }

  public handleExecutionEvent(event: TexeraWebsocketEvent): ExecutionStateInfo | undefined {
    switch (event.type) {
      case "WorkflowStateEvent":
        let newState = ExecutionState[event.state];
        switch (newState) {
          case ExecutionState.Paused:
            if (this.currentState.state === ExecutionState.Paused) {
              return this.currentState;
            } else {
              return { state: ExecutionState.Paused, currentTuples: {} };
            }
          case ExecutionState.Failed:
            // for failed state, backend will send an additional message after this status event.
            return undefined;
          default:
            return { state: newState };
        }
      case "RecoveryStartedEvent":
        return { state: ExecutionState.Recovering };
      case "OperatorCurrentTuplesUpdateEvent":
        let pausedCurrentTuples: Readonly<Record<string, OperatorCurrentTuples>>;
        if (this.currentState.state === ExecutionState.Paused) {
          pausedCurrentTuples = this.currentState.currentTuples;
        } else {
          pausedCurrentTuples = {};
        }
        const currentTupleUpdate: Record<string, OperatorCurrentTuples> = {};
        currentTupleUpdate[event.operatorID] = event;
        const newCurrentTuples: Record<string, OperatorCurrentTuples> = {
          ...currentTupleUpdate,
          ...pausedCurrentTuples,
        };
        return {
          state: ExecutionState.Paused,
          currentTuples: newCurrentTuples,
        };
      case "WorkflowErrorEvent":
        return {
          state: ExecutionState.Failed,
          errorMessages: event.fatalErrors.map(err => ({ ...err, message: err.message.replace("\\n", "<br>") })),
        };
      default:
        return undefined;
    }
  }

  public getExecutionState(): ExecutionStateInfo {
    return this.currentState;
  }

  /** How long the current run has been going, worked out from the anchor. */
  public getExecutionDuration(): number {
    const { reported, at, isRunning } = this.durationAnchor;
    return isRunning ? reported + (Date.now() - at) : reported;
  }

  /**
   * The run clock, ticking while a run is going. Both views read it from here rather than each
   * running their own timer off the backend event: that timer sat downstream of the event, so a
   * view that mounted after the run started never received one and never began counting.
   */
  public getExecutionDurationStream(): Observable<number> {
    return this.executionDuration.asObservable();
  }

  private anchorDuration(reported: number, isRunning: boolean): void {
    this.durationAnchor = { reported, at: Date.now(), isRunning };
    this.durationTicker?.unsubscribe();
    this.durationTicker = isRunning
      ? interval(1000).subscribe(() => this.executionDuration.next(this.getExecutionDuration()))
      : undefined;
    this.executionDuration.next(this.getExecutionDuration());
  }

  /**
   * Apply the graph lock the current execution state implies, for a view that arrived on a workflow
   * whose run was already in flight.
   *
   * The lock is otherwise only reapplied when the state changes (see `updateExecutionState`), so a
   * view that unlocked the graph on arrival left a workflow that was still running editable until
   * its run happened to end. The rule itself stays in the one place that owns it.
   *
   * Deliberately silent. `executionStateStream` carries transitions, not a current value, and
   * re-announcing the state as `previous -> current` of the same state would be a transition that
   * never happened: the result panel would read it as a run just finishing, and the canvas editor
   * throws outright on any event whose `previous` is `Recovering` and whose `current` is not one of
   * the states recovery can end in. A view that needs the current state reads `getExecutionState()`
   * -- as the menu does when it is constructed, and as the Form View does before it settles in.
   */
  public reapplyExecutionLock(): void {
    this.updateWorkflowActionLock(this.currentState);
  }

  private runtimeProjection(): (operatorId: string) => string | undefined {
    const paths = this.workflowActionService.getMacroExpansion?.()?.paths;
    const ids = this.workflowActionService.runtimeOperatorIDs?.();
    const localIDs = ids && Object.fromEntries(Object.entries(ids).map(([local, runtime]) => [runtime, local]));
    return id => {
      const local = localIDs ? localIDs[id] : id;
      return local === undefined ? undefined : paths?.[local]?.[0] ?? local;
    };
  }

  public getErrorMessages(): ReadonlyArray<WorkflowFatalError> {
    if (this.currentState?.state !== ExecutionState.Failed) return [];
    // A failure can arrive before the run snapshot, or while inspecting a different occurrence.
    const project = this.runtimeProjection();
    return this.currentState.errorMessages.flatMap(err => {
      const operatorId = project(err.operatorId);
      return operatorId === undefined ? [] : [{ ...err, operatorId }];
    });
  }

  /**
   * Returns whether the request was sent, so a caller that reports on it does not have to
   * repeat the refusal conditions. False means this method turned the run down locally --
   * no computing unit, no warehouse -- and showed its own toast. True only means the request
   * left the browser: the deployment can still reject it, which arrives on the execution
   * state stream. Callers that only fire and forget can keep ignoring the result.
   */
  public executeWorkflowWithEmailNotification(
    executionName: string,
    emailNotificationEnabled: boolean,
    targetOperatorId?: string
  ): boolean | Promise<boolean> {
    return this.startExecution(executionName, emailNotificationEnabled, targetOperatorId);
  }

  public executeWorkflow(executionName: string, targetOperatorId?: string): boolean | Promise<boolean> {
    return this.executeWorkflowWithEmailNotification(executionName, false, targetOperatorId);
  }

  public executeWorkflowWithReplay(replayExecutionInfo: ReplayExecutionInfo): boolean | Promise<boolean> {
    const name = `Replay run of ${replayExecutionInfo.eid} to ${replayExecutionInfo.interaction}`;
    return this.startExecution(name, false, undefined, replayExecutionInfo);
  }

  private trackReplay(): symbol {
    // Retrying the same interaction must invalidate the earlier async work too.
    this.pendingReplay = Symbol();
    return this.pendingReplay;
  }

  /** A replay still compiling or waiting for form debounce has no remote run to kill. */
  public cancelPendingReplay(): boolean {
    if (!this.pendingReplay) return false;
    this.pendingReplay = undefined;
    return true;
  }

  private startExecution(
    name: string,
    notify: boolean,
    target?: string,
    replay?: ReplayExecutionInfo
  ): boolean | Promise<boolean> {
    const plan = this.executionPlan(target);
    if (!plan) return false;
    const execute = () => {
      if (this.refuseToRunOnUnavailableUnit() || this.refuseToRunWithoutWarehouse()) return false;
      this.resetExecutionState();
      this.workflowStatusService.resetStatus();
      this.sendExecutionRequest(name, plan, this.workflowActionService.getWorkflowSettings(), notify, replay);
      return true;
    };
    if (!plan.macroContent) return execute();
    const pending = replay && this.trackReplay();
    const content = this.workflowActionService.getWorkflowContent();
    const doc = this.workflowActionService.editorDocument;
    return this.workflowActionService.macroExpansion
      .expand(content)
      .then(() => {
        if (pending && pending !== this.pendingReplay) return false;
        if (
          this.workflowActionService.editorDocument !== doc ||
          !isEqual(this.workflowActionService.getWorkflowContent(), content)
        )
          throw new Error("The workflow changed while preparing execution. Try again.");
        return execute();
      })
      .catch(error => {
        if (pending && pending !== this.pendingReplay) return false;
        this.notificationService.error(error instanceof Error ? error.message : String(error));
        return false;
      });
  }

  /**
   * Refuses to run on a unit that cannot accept work: shows a toast and returns true. The run
   * buttons already disable themselves, but run-up-to and Time Travel replay call this service
   * directly.
   *
   * Checked before resetExecutionState(), so a refused click keeps the results on screen, and
   * before the warehouse check, since a warehouse cannot fix a dead unit.
   */
  private refuseToRunOnUnavailableUnit(): boolean {
    const reason = unavailableComputingUnitReason(
      this.computingUnitStatusService.getSelectedComputingUnitValue()?.status
    );
    if (reason === undefined) {
      return false;
    }
    this.notificationService.error(
      reason === "terminating"
        ? "The selected computing unit is shutting down. Wait for it to finish, then select or create another one."
        : "The selected computing unit is unavailable. Select a running unit or create a new one."
    );
    return true;
  }

  private executionPlan(targetOperatorId?: string): LogicalPlan | undefined {
    const boundary = this.workflowActionService.getMacroInterface?.();
    if (boundary?.inputs.length) {
      this.notificationService.error("Add this macro to a workflow, then run that workflow.");
      return;
    }
    try {
      return ExecuteWorkflowService.getLogicalPlanRequest(
        this.workflowActionService.getTexeraGraph(),
        targetOperatorId,
        this.workflowActionService.getMacroDependencies?.() ?? [],
        boundary
      );
    } catch (error) {
      if (!this.workflowActionService.getTexeraGraph().getAllOperators().some(isMacro)) throw error;
      this.notificationService.error(error instanceof Error ? error.message : String(error));
      return;
    }
  }

  /**
   * While the deployment requires a warehouse (#7817) and none is picked,
   * refuses with a toast and returns true. Checked at every public entry
   * point before it resets the previous execution's state — a refused click
   * must not wipe the results already on screen (#7751 adds the backend-side
   * rejection).
   */
  private refuseToRunWithoutWarehouse(): boolean {
    if (!this.config.env.warehouseEnabled || this.warehouseService.getSelectedWarehouseIdValue() !== undefined) {
      return false;
    }
    this.notificationService.error("Create or select a warehouse before running.");
    return true;
  }

  public sendExecutionRequest(
    executionName: string,
    logicalPlan: LogicalPlan,
    workflowSettings: WorkflowSettings,
    emailNotificationEnabled: boolean,
    replayExecutionInfo: ReplayExecutionInfo | undefined = undefined
  ): void {
    // Get the current computing unit ID from the status service
    const selectedUnit = this.computingUnitStatusService.getSelectedComputingUnitValue();
    const computingUnitId = selectedUnit?.computingUnit.cuid;

    // The warehouse this execution writes to (#7817); undefined serializes away,
    // which the backend today reads as the shared default storage (#7751
    // tightens that to a rejection while the feature is enabled).
    const warehouseId = this.warehouseService.getSelectedWarehouseIdValue();

    // Log a warning if no computing unit is selected
    if (computingUnitId === undefined) {
      console.warn("No computing unit selected for workflow execution");
    }

    const workflowExecuteRequest = {
      executionName: executionName,
      engineVersion: version.buildNumber,
      logicalPlan: logicalPlan,
      replayFromExecution: replayExecutionInfo,
      workflowSettings: workflowSettings,
      emailNotificationEnabled: emailNotificationEnabled,
      computingUnitId: computingUnitId, // Include the computing unit ID
      warehouseId: warehouseId,
    };
    // wait for the form debounce to complete, then send
    const pending = replayExecutionInfo && this.trackReplay();
    window.setTimeout(() => {
      if (pending) {
        if (this.pendingReplay !== pending) return;
        this.pendingReplay = undefined;
      }
      this.workflowWebsocketService.send("WorkflowExecuteRequest", workflowExecuteRequest);
    }, FORM_DEBOUNCE_TIME_MS);

    // add flag for new execution of workflow
    // so when next time the result panel is displayed, it will use new data
    // instead of those stored in the session storage
    const resultPaginationInfo = sessionGetObject<ResultPaginationInfo>(PAGINATION_INFO_STORAGE_KEY);
    if (resultPaginationInfo) {
      sessionSetObject(PAGINATION_INFO_STORAGE_KEY, {
        ...resultPaginationInfo,
        newWorkflowExecuted: true,
      });
    }
  }

  public pauseWorkflow(): void {
    if (this.currentState === undefined || this.currentState.state !== ExecutionState.Running) {
      throw new Error("cannot pause workflow, the current execution state is " + this.currentState?.state);
    }
    this.workflowWebsocketService.send("WorkflowPauseRequest", {});
  }

  public killWorkflow(): void {
    if (
      this.currentState.state === ExecutionState.Uninitialized ||
      this.currentState.state === ExecutionState.Completed
    ) {
      throw new Error("cannot kill workflow, the current execution state is " + this.currentState.state);
    }
    this.workflowWebsocketService.send("WorkflowKillRequest", {});
  }

  public takeGlobalCheckpoint(): void {
    if (
      this.currentState.state === ExecutionState.Uninitialized ||
      this.currentState.state === ExecutionState.Completed
    ) {
      throw new Error("cannot take checkpoint, the current execution state is " + this.currentState.state);
    }
    this.workflowWebsocketService.send("WorkflowCheckpointRequest", {});
  }

  public resumeWorkflow(): void {
    if (this.currentState.state !== ExecutionState.Paused) {
      throw new Error("cannot resume workflow, the current execution state is " + this.currentState.state);
    }
    this.workflowWebsocketService.send("WorkflowResumeRequest", {});
  }

  public skipTuples(workers: ReadonlyArray<string>): void {
    if (this.currentState.state !== ExecutionState.Paused) {
      throw new Error("cannot skip tuples, the current execution state is " + this.currentState.state);
    }
    this.workflowWebsocketService.send("SkipTupleRequest", { workers });
  }

  public retryExecution(workers: ReadonlyArray<string>): void {
    if (this.currentState.state !== ExecutionState.Paused) {
      throw new Error("cannot retry the current tuple, the current execution state is " + this.currentState.state);
    }
    this.workflowWebsocketService.send("RetryRequest", { workers });
  }

  /** A paused edit can change parameters, but must target the same child revisions as the run. */
  private checkMacroRevisions(content: WorkflowContent, operator: OperatorPredicate): void {
    const run = this.workflowStatusService.getRuntimeContent();
    const byType = (graph?: WorkflowContent) =>
      new Map(mergeMacroDefinitions(graph?.macroDependencies ?? []).map(d => [macroType(d), d.content]));
    const preview = byType(content);
    const recorded = byType(run);
    const checked = new Set<string>();
    const verify = (call: OperatorPredicate, parent?: WorkflowContent): void => {
      const type = call.operatorType;
      const executed = parent?.operators.find(op => op.operatorID === call.operatorID);
      if (run ? executed?.operatorType !== type : call.followLatest) {
        throw new Error(
          "The editor cannot verify this workflow revision against the paused run. Reopen the run to inspect it."
        );
      }
      if (checked.has(type)) return;
      checked.add(type);
      preview
        .get(type)
        ?.operators.filter(isMacro)
        .forEach(child => verify(child, recorded.get(type)));
    };
    verify(operator, run);
  }

  public async modifyOperatorLogic(operatorID: string): Promise<void> {
    if (this.currentState.state !== ExecutionState.Paused) {
      throw new Error("cannot modify logic, the current execution state is " + this.currentState.state);
    }
    const op = this.workflowActionService.getTexeraGraph().getOperator(operatorID);
    const epoch = this.workflowStatusService.runtimeEpoch;
    const content = isMacro(op) ? this.workflowActionService.getWorkflowContent() : undefined;
    const expanded = content && (await this.workflowActionService.macroExpansion.expand(content));
    if (this.currentState.state !== ExecutionState.Paused || epoch !== this.workflowStatusService.runtimeEpoch)
      throw new Error("Execution is no longer paused");
    if (content) this.checkMacroRevisions(content, op);
    const operators = expanded
      ? expanded.content.operators.filter(o => expanded.paths[o.operatorID][0] === operatorID)
      : [op];
    for (const leaf of operators) {
      const operator: LogicalOperator = {
        ...leaf.operatorProperties,
        operatorID: leaf.operatorID,
        operatorType: leaf.operatorType,
      };
      this.workflowWebsocketService.send("ModifyLogicRequest", { operator });
    }
  }

  public getExecutionStateStream(): Observable<{
    previous: ExecutionStateInfo;
    current: ExecutionStateInfo;
  }> {
    return this.executionStateStream.asObservable();
  }

  public getRegionUpdateStream(): Observable<RegionUpdateEvent & { terminals?: Record<number, MacroTerminal[]> }> {
    return combineLatest([
      this.regionUpdateStream,
      this.workflowStatusService.getStatisticsUpdateStream().pipe(startWith(undefined)),
    ]).pipe(
      map(([event]) => {
        const project = this.runtimeProjection();
        const boundaries = this.workflowActionService.runtimeBoundaryLinks?.() ?? [];
        return {
          ...event,
          ...(boundaries.length
            ? {
                terminals: Object.fromEntries(
                  event.regions.map(([id, ops]) => [
                    id,
                    boundaries
                      .filter(b =>
                        b.links.some(
                          link => ops.includes(link.source.operatorID) && ops.includes(link.target.operatorID)
                        )
                      )
                      .map(b => b.terminal),
                  ])
                ),
              }
            : {}),
          regions: event.regions.map(([id, ops]): [number, string[]] => [
            id,
            [...new Set(ops.map(project).filter(op => op !== undefined))],
          ]),
        };
      }),
      map(event => ({ event, document: this.workflowActionService.editorDocument })),
      distinctUntilChanged(
        (previous, current) => previous.document === current.document && isEqual(previous.event, current.event)
      ),
      map(({ event }) => event)
    );
  }

  public getRegionStateStream(): Observable<RegionStateEvent> {
    // Reapply the latest phases after topology subscribers redraw the visible canvas.
    return merge(
      this.regionStateStream,
      this.getRegionUpdateStream().pipe(
        mergeMap(event =>
          event.regions.flatMap(([id]) => (this.regionStates.has(id) ? [this.regionStates.get(id)!] : []))
        )
      )
    );
  }

  private resetRegions(): void {
    this.regionStates.clear();
    this.regionUpdateStream.next({ regions: [] });
  }

  public resetExecutionState(): void {
    this.resetRegions();
    this.currentState = {
      state: ExecutionState.Uninitialized,
    };
    // Otherwise the next workflow's menu opens showing the previous run's time.
    this.anchorDuration(0, false);
  }

  /**
   * Reset execution status and worker assignments. Unlike resetExecutionState(),
   * this also clears worker assignments and broadcasts the reset on
   * executionStateStream so subscribers drop the previous unit's status.
   */
  public resetExecutionAndWorkers(): void {
    this.resetRegions();
    this.workflowStatusService.clearStatus();
    this.updateExecutionState({ state: ExecutionState.Uninitialized });
    this.assignedWorkerIds.clear();
    // Leaving the workspace takes this path, not resetExecutionState, so the clock has to be
    // stopped here as well: otherwise the next workflow opens showing the last run's time, and
    // if that run was still going, showing it still counting up.
    this.anchorDuration(0, false);
  }

  /**
   * Whether a run is in flight, which is what locks the graph. Public and defaulted to the current
   * state for a caller that must refuse a structural edit mid-run and has nowhere else honest to
   * ask: a view whose own lock no longer means "a run is on" (the Form View clamps it off outside
   * edit mode) cannot read it off that flag.
   */
  public isExecutionInFlight(state: ExecutionState = this.currentState.state): boolean {
    switch (state) {
      case ExecutionState.Initializing:
      case ExecutionState.Running:
      case ExecutionState.Pausing:
      case ExecutionState.Paused:
      case ExecutionState.Resuming:
      case ExecutionState.Recovering:
        return true;
      case ExecutionState.Uninitialized:
      case ExecutionState.Completed:
      case ExecutionState.Terminated:
      case ExecutionState.Failed:
      case ExecutionState.Killed:
        return false;
      default:
        return exhaustiveGuard(state);
    }
  }

  private updateExecutionState(stateInfo: ExecutionStateInfo): void {
    if (isEqual(this.currentState, stateInfo)) {
      return;
    }
    this.updateWorkflowActionLock(stateInfo);
    const previousState = this.currentState;
    // update current state
    this.currentState = stateInfo;
    // emit event
    this.executionStateStream.next({
      previous: previousState,
      current: this.currentState,
    });
  }

  /**
   * enables or disables workflow action service based on execution state
   */
  private updateWorkflowActionLock(stateInfo: ExecutionStateInfo): void {
    if (this.isExecutionInFlight(stateInfo.state)) {
      this.workflowActionService.disableWorkflowModification();
    } else {
      this.workflowActionService.enableWorkflowModification();
    }
  }

  /**
   * Transform a workflowGraph object to the HTTP request body according to the backend API.
   *
   * All the operators in the workflowGraph will be transformed to LogicalOperator objects,
   *  where each operator has an operatorID and operatorType along with
   *  the properties of the operator.
   *
   * All the links in the workflowGraph will be transformed to LogicalLink objects,
   *  where each link will store its source id as its origin and target id as its destination.
   *
   * @param workflowGraph
   * @param targetOperatorId
   */
  public static getLogicalPlanRequest(
    workflowGraph: WorkflowGraphReadonly,
    targetOperatorId?: string,
    dependencies: MacroDefinition[] = [],
    boundary?: { id: string }
  ): LogicalPlan {
    let subDAG = workflowGraph.getSubDAG(targetOperatorId);
    let resultIDs = [...workflowGraph.getOperatorsToViewResult()];
    let reuseIDs = [...workflowGraph.getOperatorsMarkedForReuseResult()];
    if (boundary || workflowGraph.getAllOperators().some(isMacro)) {
      return {
        operators: [],
        links: [],
        opsToViewResult: resultIDs,
        opsToReuseResult: reuseIDs,
        macroContent: {
          operators: workflowGraph.getAllOperators(),
          links: workflowGraph.getAllLinks(),
          macroDependencies: dependencies,
          ...(boundary ? { macroInterface: { id: boundary.id } } : {}),
        },
        executeOperatorIds: subDAG.operators.map(op => op.operatorID),
      };
    }

    const operatorIds = new Set(subDAG.operators.map(op => op.operatorID));

    const opsToViewResult: string[] = Array.from(intersection(operatorIds, new Set(resultIDs)));

    const opsToReuseResult: string[] = Array.from(intersection(operatorIds, new Set(reuseIDs)));

    return { ...toLogicalGraph(subDAG), opsToViewResult, opsToReuseResult };
  }

  public getWorkerIds(operatorId: string): ReadonlyArray<string> {
    if (this.workflowActionService.getTempWorkflow()) return [];
    const ids = this.workflowActionService.runtimeOperatorIDs?.();
    if (ids && !Object.keys(ids).length) return [];
    const expanded = this.workflowActionService.getMacroExpansion?.();
    if (
      expanded &&
      this.workflowActionService.getTexeraGraph().hasOperator(operatorId) &&
      isMacro(this.workflowActionService.getTexeraGraph().getOperator(operatorId))
    ) {
      return Object.entries(expanded.paths)
        .filter(([, path]) => path[0] === operatorId)
        .flatMap(([id]) => this.assignedWorkerIds.get(ids?.[id] ?? id) ?? []);
    }
    return this.assignedWorkerIds.get(ids?.[operatorId] ?? operatorId) || [];
  }
}
