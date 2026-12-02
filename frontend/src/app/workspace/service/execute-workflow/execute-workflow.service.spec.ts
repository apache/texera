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

import "zone.js/testing";

import { DOCUMENT } from "@angular/core";
import {
  ExecutionState,
  ExecutionStateInfo,
  LogicalPlan,
  ReplayExecutionInfo,
} from "../../types/execute-workflow.interface";
import { fakeAsync, flush, inject, TestBed, tick } from "@angular/core/testing";

import { ExecuteWorkflowService, FORM_DEBOUNCE_TIME_MS } from "./execute-workflow.service";

import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { UndoRedoService } from "../undo-redo/undo-redo.service";
import { OperatorMetadataService } from "../operator-metadata/operator-metadata.service";
import { StubOperatorMetadataService } from "../operator-metadata/stub-operator-metadata.service";
import { JointUIService } from "../joint-ui/joint-ui.service";
import { BehaviorSubject, of, Subject } from "rxjs";
import { WorkflowWebsocketService } from "../workflow-websocket/workflow-websocket.service";
import { WorkflowStatusService } from "../workflow-status/workflow-status.service";
import { NotificationService } from "../../../common/service/notification/notification.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";

import { mockLogicalPlan_scan_result, mockWorkflowPlan_scan_result } from "./mock-workflow-plan";
import { HttpClientTestingModule, HttpTestingController, TestRequest } from "@angular/common/http/testing";
import { WorkflowUtilService } from "../workflow-graph/util/workflow-util.service";

import { ComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { DashboardWorkflowComputingUnit } from "../../../common/type/workflow-computing-unit";
import { WarehouseService } from "../../../common/service/warehouse/warehouse.service";
import { AuthService } from "src/app/common/service/user/auth.service";
import { StubAuthService } from "src/app/common/service/user/stub-auth.service";
import { UserService } from "src/app/common/service/user/user.service";
import { StubUserService } from "src/app/common/service/user/stub-user.service";
import { MockComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/mock-computing-unit-status.service";
import { commonTestProviders } from "../../../common/testing/test-utils";
import {
  RegionStateEvent,
  RegionUpdateEvent,
  TexeraWebsocketEvent,
  WorkflowFatalError,
} from "../../types/workflow-websocket.interface";
import { mockScanPredicate } from "../workflow-graph/model/mock-workflow-data";
import { Workflow } from "../../../common/type/workflow";
import { PAGINATION_INFO_STORAGE_KEY, ResultPaginationInfo } from "../../types/result-table.interface";
import { sessionGetObject, sessionSetObject } from "../../../common/util/storage";

describe("ExecuteWorkflowService", () => {
  let service: ExecuteWorkflowService;
  let mockDocument: Document;
  let selectedUnit$: BehaviorSubject<DashboardWorkflowComputingUnit | null>;
  let connected$: BehaviorSubject<boolean>;

  beforeEach(() => {
    mockDocument = {
      location: {
        origin: "https://texera.example.com",
      },
    } as Document;

    TestBed.configureTestingModule({
      imports: [HttpClientTestingModule],
      providers: [
        ExecuteWorkflowService,
        WorkflowActionService,
        WorkflowUtilService,
        { provide: ComputingUnitStatusService, useClass: MockComputingUnitStatusService },
        UndoRedoService,
        JointUIService,
        {
          provide: OperatorMetadataService,
          useClass: StubOperatorMetadataService,
        },
        { provide: DOCUMENT, useValue: mockDocument },
        { provide: AuthService, useClass: StubAuthService },
        { provide: UserService, useClass: StubUserService },
        ...commonTestProviders,
      ],
    });

    // Install the selected-unit and connection streams before the service is constructed. The socket
    // starts out up, so no run is reset until a test drops it.
    selectedUnit$ = new BehaviorSubject<DashboardWorkflowComputingUnit | null>(null);
    vi.spyOn(TestBed.inject(ComputingUnitStatusService), "getSelectedComputingUnit").mockReturnValue(
      selectedUnit$.asObservable()
    );
    connected$ = new BehaviorSubject<boolean>(true);
    vi.spyOn(TestBed.inject(WorkflowWebsocketService), "getConnectionStatusStream").mockReturnValue(
      connected$.asObservable()
    );
    service = TestBed.inject(ExecuteWorkflowService);
  });

  afterEach(() => {
    // requesting an execution reads/writes sessionStorage; keep tests isolated
    sessionStorage.clear();
  });

  // Push an event through the stream the real WorkflowWebsocketService exposes, so the
  // constructor subscription in ExecuteWorkflowService runs exactly as it would in production.
  // websocketEvent() publicly returns the underlying Subject; casting to Subject for the test
  // avoids reaching into the service's private fields.
  const emitWsEvent = (event: TexeraWebsocketEvent): void => {
    (TestBed.inject(WorkflowWebsocketService).websocketEvent() as Subject<TexeraWebsocketEvent>).next(event);
  };

  const selectUnit = (cuid: number, status: DashboardWorkflowComputingUnit["status"] = "Running"): void => {
    vi.spyOn(service["computingUnitStatusService"], "getSelectedComputingUnitValue").mockReturnValue({
      computingUnit: { cuid },
      status,
    } as unknown as DashboardWorkflowComputingUnit);
  };

  const openWorkflow = (wid: number | undefined): void => {
    vi.spyOn(service["workflowActionService"], "getWorkflowMetadata").mockReturnValue({ wid } as Workflow);
  };

  /** Waits for the form debounce; then the requests to create an execution that were sent and not answered. */
  const creationRequests = (): TestRequest[] => {
    tick(FORM_DEBOUNCE_TIME_MS);
    return TestBed.inject(HttpTestingController).match(
      request => request.method === "POST" && request.url.endsWith("/executions")
    );
  };

  it("should be created", inject([ExecuteWorkflowService], (injectedService: ExecuteWorkflowService) => {
    expect(injectedService).toBeTruthy();
  }));

  // A view handed a session mid-run subscribes after the last state change, and the stream carries
  // no current value, so it heard nothing about the run: it showed Run for a workflow that was
  // running. The lock is reapplied only when the state changes too, so a canvas that unlocked the
  // graph on arrival left a running workflow editable until the run happened to end.
  // The backend sends ExecutionDurationUpdateEvent exactly twice in a run: once just after
  // startTimeStamp is written, carrying a few milliseconds, and once when endTimeStamp is. So the
  // reported number stands still for the whole run, and a view that mounted in between and hung a
  // timer off that event never received one and never started counting. The clock is anchored and
  // ticked here instead, and replayed to whoever subscribes.
  describe("the run clock", () => {
    const emitDuration = (duration: number, isRunning: boolean) =>
      emitWsEvent({ type: "ExecutionDurationUpdateEvent", duration, isRunning } as TexeraWebsocketEvent);

    it("counts on from the reported value while the run is going, rather than repeating it", () => {
      vi.useFakeTimers();
      try {
        // What the backend actually sends at the start of a run: a handful of milliseconds.
        emitDuration(3, true);
        vi.advanceTimersByTime(60_000);

        // A view mounting a minute in asks and is told a minute, not 3ms.
        expect(service.getExecutionDuration()).toBeGreaterThanOrEqual(60_000);
      } finally {
        vi.useRealTimers();
      }
    });

    it("hands a view that subscribes mid-run the clock straight away, then ticks it", () => {
      vi.useFakeTimers();
      try {
        emitDuration(0, true);
        vi.advanceTimersByTime(30_000);

        const seen: number[] = [];
        service.getExecutionDurationStream().subscribe(d => seen.push(d));
        expect(seen[0]).toBeGreaterThanOrEqual(30_000);

        vi.advanceTimersByTime(1000);
        expect(seen[seen.length - 1]).toBeGreaterThanOrEqual(31_000);
      } finally {
        vi.useRealTimers();
      }
    });

    it("stops counting once the run ends, and reports what the run took", () => {
      vi.useFakeTimers();
      try {
        emitDuration(0, true);
        vi.advanceTimersByTime(10_000);
        // The second and last event: the real total.
        emitDuration(12_345, false);
        vi.advanceTimersByTime(10_000);

        expect(service.getExecutionDuration()).toBe(12_345);
      } finally {
        vi.useRealTimers();
      }
    });

    // Otherwise the next workflow's menu opens showing the previous run's time.
    it("goes back to zero when the execution state is reset", () => {
      emitDuration(9999, false);

      service.resetExecutionState();

      expect(service.getExecutionDuration()).toBe(0);
    });

    // Leaving the workspace takes this path, not resetExecutionState, and a run still going when
    // it is taken would otherwise carry on counting into the next workflow.
    it("stops a running clock when the execution and workers are reset", () => {
      vi.useFakeTimers();
      try {
        emitDuration(0, true);
        vi.advanceTimersByTime(20_000);

        service.resetExecutionAndWorkers();
        const atReset = service.getExecutionDuration();
        vi.advanceTimersByTime(20_000);

        expect(atReset).toBe(0);
        expect(service.getExecutionDuration()).toBe(0);
      } finally {
        vi.useRealTimers();
      }
    });
  });

  // A view handed a session mid-run needs the lock the run implies; the lock is otherwise only
  // reapplied when the state changes, so a canvas that unlocked on arrival left a running workflow
  // editable until its run happened to end.
  describe("reapplyExecutionLock", () => {
    it("reapplies the lock the current state implies, rather than unlocking outright", () => {
      const actionService = service["workflowActionService"];
      const enable = vi.spyOn(actionService, "enableWorkflowModification");
      const disable = vi.spyOn(actionService, "disableWorkflowModification");

      // Uninitialized: nothing is running, so the graph may be edited.
      service.reapplyExecutionLock();
      expect(enable).toHaveBeenCalled();
      expect(disable).not.toHaveBeenCalled();

      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
      enable.mockClear();
      disable.mockClear();

      // Running: the graph stays locked, which is the case the canvas's hand-over got wrong.
      service.reapplyExecutionLock();
      expect(disable).toHaveBeenCalled();
      expect(enable).not.toHaveBeenCalled();
    });

    // The stream carries transitions. Repeating the current state as `previous -> current` of the
    // same state is a transition that never happened: the result panel reads one as a run just
    // finishing, and the canvas editor throws on any event whose `previous` is Recovering and whose
    // `current` is not a state recovery can end in -- which a Recovering -> Recovering repeat is.
    it("says nothing on the state stream, so no transition is invented", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Recovering });
      const seen: ExecutionStateInfo[] = [];
      service.getExecutionStateStream().subscribe(({ current }) => seen.push(current));

      service.reapplyExecutionLock();

      expect(seen).toEqual([]);
    });
  });

  describe("losing the selected computing unit mid-run", () => {
    const unit = (cuid: number, status: DashboardWorkflowComputingUnit["status"] = "Running") =>
      ({ computingUnit: { cuid }, status }) as unknown as DashboardWorkflowComputingUnit;

    // The usual order: the socket errors at once, the unit list catches up on its next poll.
    it("keeps the run when the socket drops on a healthy unit, then ends it once the selection empties", () => {
      const enable = vi.spyOn(service["workflowActionService"], "enableWorkflowModification");
      const seen: ExecutionState[] = [];
      service.getExecutionStateStream().subscribe(({ current }) => seen.push(current.state));
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
      emitWsEvent({ type: "WorkerAssignmentUpdateEvent", operatorId: "op1", workerIds: ["w1", "w2"] });
      selectedUnit$.next(unit(7));
      enable.mockClear();

      connected$.next(false);
      expect(service.getExecutionState().state).toBe(ExecutionState.Running);

      selectedUnit$.next(null);
      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
      expect(service.getWorkerIds("op1")).toEqual([]);
      expect(enable).toHaveBeenCalled();
      expect(seen).toEqual([ExecutionState.Running, ExecutionState.Uninitialized]);
    });

    // Another tab disconnecting a local unit empties this tab's selection while this tab's socket
    // to the engine, and so Kill, still work.
    it("keeps the run when the selection empties with the socket still up, then ends it once the socket drops", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
      selectedUnit$.next(unit(7));

      selectedUnit$.next(null);
      expect(service.getExecutionState().state).toBe(ExecutionState.Running);

      connected$.next(false);
      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
    });

    // An evicted or crash-looping unit stays selected and reports Failed instead of leaving the list.
    it("ends the run when the selected unit reports Failed with the socket down", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
      selectedUnit$.next(unit(7));
      connected$.next(false);

      selectedUnit$.next(unit(7, "Failed"));

      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
    });

    it("keeps the run when the selected unit reports Failed with the socket still up", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
      selectedUnit$.next(unit(7));

      selectedUnit$.next(unit(7, "Failed"));

      expect(service.getExecutionState().state).toBe(ExecutionState.Running);
    });

    it("ends a later run as well when its unit is lost too", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
      selectedUnit$.next(unit(7));
      connected$.next(false);
      selectedUnit$.next(null);
      selectedUnit$.next(unit(8));
      connected$.next(true);
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });

      connected$.next(false);
      selectedUnit$.next(null);

      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
    });

    it.each([
      ExecutionState.Initializing,
      ExecutionState.Running,
      ExecutionState.Pausing,
      ExecutionState.Paused,
      ExecutionState.Resuming,
      ExecutionState.Recovering,
    ])("ends a run that is %s when its unit is lost", state => {
      (service as any).currentState = { state };
      selectedUnit$.next(unit(7));
      connected$.next(false);

      selectedUnit$.next(null);

      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
    });

    it.each([
      ExecutionState.Uninitialized,
      ExecutionState.Completed,
      ExecutionState.Terminated,
      ExecutionState.Failed,
      ExecutionState.Killed,
    ])("leaves a run that is %s untouched when its unit is lost", state => {
      const before = { state };
      (service as any).currentState = before;
      selectedUnit$.next(unit(7));
      connected$.next(false);

      selectedUnit$.next(null);

      expect(service.getExecutionState()).toBe(before);
    });

    it.each([
      ["switching straight from one unit to another", unit(7), unit(8)],
      ["a unit is first selected", null, unit(7)],
      ["the selected unit is still Running", unit(7), unit(7)],
      ["the selected unit reports Pending", unit(7), unit(7, "Pending")],
      ["the selected unit reports Unknown", unit(7), unit(7, "Unknown")],
      ["the selected unit reports Terminating", unit(7), unit(7, "Terminating")],
    ])("keeps the run with the socket down when %s", (_case, selected, next) => {
      connected$.next(false);
      selectedUnit$.next(selected);
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });

      selectedUnit$.next(next);

      expect(service.getExecutionState().state).toBe(ExecutionState.Running);
    });
  });

  // A caller that must refuse a structural edit mid-run asks here rather than re-listing the states,
  // and a view whose own lock no longer means "a run is on" -- the Form View clamps it off outside
  // edit mode -- has nowhere else honest to ask.
  describe("isExecutionInFlight", () => {
    it("answers for each state exactly as the graph lock does", () => {
      const actionService = service["workflowActionService"];
      const disable = vi.spyOn(actionService, "disableWorkflowModification");

      expect(service.isExecutionInFlight()).toBe(false); // Uninitialized

      for (const state of [
        ExecutionState.Initializing,
        ExecutionState.Running,
        ExecutionState.Pausing,
        ExecutionState.Paused,
        ExecutionState.Resuming,
        ExecutionState.Recovering,
      ]) {
        disable.mockClear();
        emitWsEvent({ type: "WorkflowStateEvent", state });
        expect(service.isExecutionInFlight(), state).toBe(true);
        expect(disable, state).toHaveBeenCalled();
      }

      for (const state of [ExecutionState.Completed, ExecutionState.Failed, ExecutionState.Killed]) {
        emitWsEvent({ type: "WorkflowStateEvent", state });
        expect(service.isExecutionInFlight(), state).toBe(false);
      }
    });
  });

  it("resetExecutionAndWorkers() clears the execution state and worker assignments", () => {
    (service as any).currentState = { state: ExecutionState.Running };
    (service as any).assignedWorkerIds.set("op1", ["w1", "w2"]);

    const emittedStates: ExecutionState[] = [];
    service.getExecutionStateStream().subscribe(event => emittedStates.push(event.current.state));

    service.resetExecutionAndWorkers();

    expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
    expect(service.getWorkerIds("op1")).toEqual([]);
    // must broadcast on the stream so subscribers (menu, result panel) drop stale status
    expect(emittedStates).toContain(ExecutionState.Uninitialized);
  });

  it("should generate a logical plan request based on the workflow graph that is passed to the function", () => {
    const newLogicalPlan: LogicalPlan = ExecuteWorkflowService.getLogicalPlanRequest(mockWorkflowPlan_scan_result);
    expect(newLogicalPlan).toEqual(mockLogicalPlan_scan_result);
  });

  it("it should raise an error when pauseWorkflow() is called without an execution state", () => {
    (service as any).currentState = { state: ExecutionState.Uninitialized };
    expect(function () {
      service.pauseWorkflow();
    }).toThrowError(
      new RegExp("cannot pause workflow, the current execution state is " + (service as any).currentState.state)
    );
  });

  it("it should raise an error when resumeWorkflow() is called without an execution state", () => {
    (service as any).currentState = { state: ExecutionState.Uninitialized };
    expect(function () {
      service.resumeWorkflow();
    }).toThrowError(
      new RegExp("cannot resume workflow, the current execution state is " + (service as any).currentState.state)
    );
  });

  // ---- constructor: websocket-event routing --------------------------------------------------

  it("routes region and worker-assignment websocket events to their dedicated streams", () => {
    const regionUpdates: RegionUpdateEvent[] = [];
    const regionStates: RegionStateEvent[] = [];
    service.getRegionUpdateStream().subscribe(event => regionUpdates.push(event));
    service.getRegionStateStream().subscribe(event => regionStates.push(event));

    emitWsEvent({ type: "RegionUpdateEvent", regions: [] });
    emitWsEvent({ type: "RegionStateEvent", id: 7, state: "COMPLETED" });
    emitWsEvent({ type: "WorkerAssignmentUpdateEvent", operatorId: "opX", workerIds: ["w1", "w2"] });

    expect(regionUpdates).toEqual([{ type: "RegionUpdateEvent", regions: [] }]);
    expect(regionStates).toEqual([{ type: "RegionStateEvent", id: 7, state: "COMPLETED" }]);
    expect(service.getWorkerIds("opX")).toEqual(["w1", "w2"]);
  });

  it("routes execution-status websocket events into the execution-state stream", () => {
    const states: ExecutionState[] = [];
    service.getExecutionStateStream().subscribe(event => states.push(event.current.state));

    emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });

    expect(service.getExecutionState().state).toBe(ExecutionState.Running);
    expect(states).toEqual([ExecutionState.Running]);
  });

  it("does not re-emit when a websocket event maps to the unchanged execution state", () => {
    const states: ExecutionState[] = [];
    service.getExecutionStateStream().subscribe(event => states.push(event.current.state));

    emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
    emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });

    // second identical event is deduped by updateExecutionState's isEqual guard
    expect(states).toEqual([ExecutionState.Running]);
  });

  // ---- handleReconfigurationEvent ------------------------------------------------------------

  it("handleReconfigurationEvent announces a ModifyLogicCompletedEvent with the operator ids", () => {
    const infoSpy = vi.spyOn(service["notificationService"], "info").mockImplementation(() => undefined as any);
    service.handleReconfigurationEvent({ type: "ModifyLogicCompletedEvent", opIds: ["a", "b"] });
    expect(infoSpy).toHaveBeenCalledWith("reconfiguration on operator(s) a,b complete");
  });

  // ---- handleExecutionEvent ------------------------------------------------------------------

  it("handleExecutionEvent enters Paused with empty tuples from a non-paused state", () => {
    (service as any).currentState = { state: ExecutionState.Running };
    const result = service.handleExecutionEvent({ type: "WorkflowStateEvent", state: ExecutionState.Paused });
    expect(result).toEqual({ state: ExecutionState.Paused, currentTuples: {} });
  });

  it("handleExecutionEvent keeps the current state when already Paused", () => {
    const paused = { state: ExecutionState.Paused, currentTuples: { a: { operatorID: "a", tuples: [] } } };
    (service as any).currentState = paused;
    const result = service.handleExecutionEvent({ type: "WorkflowStateEvent", state: ExecutionState.Paused });
    expect(result).toBe(paused);
  });

  it("handleExecutionEvent defers the Failed state to the follow-up error event", () => {
    const result = service.handleExecutionEvent({ type: "WorkflowStateEvent", state: ExecutionState.Failed });
    expect(result).toBeUndefined();
  });

  it("handleExecutionEvent passes through other workflow states", () => {
    const result = service.handleExecutionEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
    expect(result).toEqual({ state: ExecutionState.Running });
  });

  it("handleExecutionEvent maps RecoveryStartedEvent to the Recovering state", () => {
    const result = service.handleExecutionEvent({ type: "RecoveryStartedEvent" });
    expect(result).toEqual({ state: ExecutionState.Recovering });
  });

  it("handleExecutionEvent merges current tuples on top of the existing paused tuples", () => {
    const existing = { opA: { operatorID: "opA", tuples: [] } };
    (service as any).currentState = { state: ExecutionState.Paused, currentTuples: existing };
    const event: TexeraWebsocketEvent = { type: "OperatorCurrentTuplesUpdateEvent", operatorID: "opB", tuples: [] };
    const result = service.handleExecutionEvent(event);
    expect(result).toEqual({
      state: ExecutionState.Paused,
      currentTuples: { opB: event, opA: existing.opA },
    });
  });

  it("handleExecutionEvent starts a fresh paused-tuples map when not already paused", () => {
    (service as any).currentState = { state: ExecutionState.Running };
    const event: TexeraWebsocketEvent = { type: "OperatorCurrentTuplesUpdateEvent", operatorID: "opB", tuples: [] };
    const result = service.handleExecutionEvent(event);
    expect(result).toEqual({ state: ExecutionState.Paused, currentTuples: { opB: event } });
  });

  it("handleExecutionEvent maps WorkflowErrorEvent to Failed and rewrites newline escapes", () => {
    const fatalError = {
      message: "line1\\nline2",
      details: "stack",
      operatorId: "op1",
      workerId: "w1",
      type: { name: "RuntimeError" },
      timestamp: { nanos: 1, seconds: 2 },
    };
    const result = service.handleExecutionEvent({ type: "WorkflowErrorEvent", fatalErrors: [fatalError] });
    expect(result).toEqual({
      state: ExecutionState.Failed,
      errorMessages: [{ ...fatalError, message: "line1<br>line2" }],
    });
  });

  it("handleExecutionEvent ignores unrelated events", () => {
    expect(service.handleExecutionEvent({ type: "HeartBeatResponse" })).toBeUndefined();
  });

  // ---- getErrorMessages ----------------------------------------------------------------------

  it("getErrorMessages returns the fatal errors while the execution is Failed", () => {
    const fatalError = {
      message: "boom",
      details: "stack",
      operatorId: "op1",
      workerId: "w1",
      type: { name: "RuntimeError" },
      timestamp: { nanos: 1, seconds: 2 },
    };
    (service as any).currentState = { state: ExecutionState.Failed, errorMessages: [fatalError] };
    expect(service.getErrorMessages()).toEqual([fatalError]);
  });

  // ---- execution entry points ----------------------------------------------------------------

  it("executeWorkflow delegates to executeWorkflowWithEmailNotification with email disabled", () => {
    const delegateSpy = vi.spyOn(service, "executeWorkflowWithEmailNotification").mockImplementation(() => true);
    service.executeWorkflow("run-1", "op-9");
    expect(delegateSpy).toHaveBeenCalledWith("run-1", false, "op-9");
  });

  // ---- requesting an execution ---------------------------------------------------------------

  describe("requesting an execution", () => {
    const replayInfo: ReplayExecutionInfo = { eid: 42, interaction: "step-3" };
    const operatorError = (operatorId: string): WorkflowFatalError => ({
      message: `${operatorId} has no input`,
      details: "stack",
      operatorId,
      workerId: "",
      type: { name: "COMPILATION_ERROR" },
      timestamp: { nanos: 1, seconds: 2 },
    });

    beforeEach(() => {
      openWorkflow(5);
      selectUnit(7);
    });

    it("sends the workflow, and how to execute it, to the Dashboard Service once the form has settled", fakeAsync(() => {
      const plan = { operators: [], links: [] } as LogicalPlan;
      const planSpy = vi.spyOn(ExecuteWorkflowService, "getLogicalPlanRequest").mockReturnValue(plan);
      const settings = service["workflowActionService"].getWorkflowSettings();

      expect(service.executeWorkflowWithEmailNotification("my run", true, "op-9")).toBe(true);

      TestBed.inject(HttpTestingController).expectNone(() => true);
      const [request, ...others] = creationRequests();
      expect(others).toEqual([]);
      expect(request.request.body).toEqual({
        wid: 5,
        computingUnitId: 7,
        logicalPlan: plan,
        engineVersion: expect.any(String),
        executionName: "my run",
        workflowSettings: settings,
        emailNotificationEnabled: true,
        warehouseId: undefined,
        replayFromExecution: undefined,
      });
      expect(planSpy).toHaveBeenCalledWith(service["workflowActionService"].getTexeraGraph(), "op-9");
    }));

    it("names the execution to replay", fakeAsync(() => {
      service.executeWorkflowWithReplay(replayInfo);

      expect(creationRequests()[0].request.body).toEqual(
        expect.objectContaining({
          executionName: "Replay run of 42 to step-3",
          emailNotificationEnabled: false,
          replayFromExecution: replayInfo,
        })
      );
    }));

    it("names the picked warehouse (#7817)", fakeAsync(() => {
      TestBed.inject(WarehouseService).selectWarehouse(9);

      service.executeWorkflow("exec");

      expect(creationRequests()[0].request.body.warehouseId).toBe(9);
    }));

    it("starts from a clean state, and shows that the execution is on its way", fakeAsync(() => {
      const statusResetSpy = vi.spyOn(TestBed.inject(WorkflowStatusService), "resetStatus");
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Completed, executionId: 1 });

      service.executeWorkflow("exec");
      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
      expect(statusResetSpy).toHaveBeenCalled();

      const [request] = creationRequests();
      expect(service.getExecutionState().state).toBe(ExecutionState.Initializing);

      // the computing unit has started it, and reports on it from now on
      request.flush({ eid: 2 });
      expect(service.getExecutionState().state).toBe(ExecutionState.Initializing);
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running, executionId: 2 });
      expect(service.getExecutionState().state).toBe(ExecutionState.Running);
    }));

    it("requests one execution when it is asked for two before the form has settled", fakeAsync(() => {
      service.executeWorkflow("first");
      service.executeWorkflow("second");

      expect(creationRequests().map(request => request.request.body.executionName)).toEqual(["second"]);
    }));

    it("flags stored pagination info as belonging to a new execution", fakeAsync(() => {
      sessionSetObject(PAGINATION_INFO_STORAGE_KEY, { newWorkflowExecuted: false });

      service.executeWorkflow("exec");
      creationRequests();

      expect(sessionGetObject<ResultPaginationInfo>(PAGINATION_INFO_STORAGE_KEY)?.newWorkflowExecuted).toBe(true);
    }));

    it("fails with the error of each operator of a workflow that has errors", fakeAsync(() => {
      service.executeWorkflow("exec");
      const errors = { filter: operatorError("filter"), join: operatorError("join") };
      creationRequests()[0].flush(
        { code: 400, message: "2 operators have an error.", operatorErrors: errors },
        { status: 400, statusText: "Bad Request" }
      );

      expect(service.getExecutionState()).toEqual({
        state: ExecutionState.Failed,
        errorMessages: [errors.filter, errors.join],
      });
    }));

    // it.each does not run in the zone that fakeAsync needs
    for (const [name, status, answer] of [
      ["a workflow that has an error as a whole", 400, { message: "The links form a cycle.", operatorErrors: {} }],
      ["a refusal", 403, { message: "You have no write access to computing unit 7." }],
      ["a unit that does not start it", 503, { message: "The computing unit could not be reached." }],
    ] as const) {
      it(`fails with the reason of the Dashboard Service, for ${name}`, fakeAsync(() => {
        service.executeWorkflow("exec");
        creationRequests()[0].flush(answer, { status, statusText: "Error" });

        expect(service.getExecutionState().state).toBe(ExecutionState.Failed);
        expect(service.getErrorMessages()).toEqual([
          expect.objectContaining({
            message: answer.message,
            type: { name: "EXECUTION_FAILURE" },
            operatorId: "unknown operator",
          }),
        ]);
      }));
    }

    it("fails with the status when the answer is not one of the Dashboard Service", fakeAsync(() => {
      service.executeWorkflow("exec");
      creationRequests()[0].flush("<html>too long</html>", { status: 504, statusText: "Gateway Timeout" });

      expect(service.getErrorMessages()[0].message).toContain("504 Gateway Timeout");
    }));

    it("keeps what the computing unit has reported since, and says why the request failed", fakeAsync(() => {
      // It reports on the execution that it could not start, or on one that somebody else started meanwhile.
      const errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);
      const error = operatorError("udf");
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Completed, executionId: 1 });
      service.executeWorkflow("exec");
      const [request] = creationRequests();
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Initializing, executionId: 2 });
      emitWsEvent({ type: "WorkflowErrorEvent", fatalErrors: [error] });
      request.flush({ message: "udf has no input" }, { status: 502, statusText: "Bad Gateway" });

      expect(service.getErrorMessages()).toEqual([error]);
      expect(errorSpy).toHaveBeenCalledWith("udf has no input");
    }));

    it("still fails when the computing unit only repeats the state of the execution before", fakeAsync(() => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Completed, executionId: 1 });
      service.executeWorkflow("exec");
      const [request] = creationRequests();
      // what a computing unit says when the socket is opened again
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Uninitialized });
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Completed, executionId: 1 });
      request.flush({ message: "no" }, { status: 503, statusText: "Service Unavailable" });

      expect(service.getExecutionState().state).toBe(ExecutionState.Failed);
    }));

    it("kills an execution that is on its way once it has started, not the one before it", fakeAsync(() => {
      const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
      service.executeWorkflow("exec");
      const [request] = creationRequests();

      service.killWorkflow();
      expect(wsSendSpy).not.toHaveBeenCalled();

      request.flush({ eid: 2 });
      expect(wsSendSpy).toHaveBeenCalledTimes(1);
      expect(wsSendSpy).toHaveBeenCalledWith("WorkflowKillRequest", {});
    }));

    it("kills nothing when the execution that was to be killed does not start", fakeAsync(() => {
      const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
      service.executeWorkflow("exec");
      const [request] = creationRequests();
      service.killWorkflow();
      request.flush({ message: "no" }, { status: 503, statusText: "Service Unavailable" });

      // nor does the next one inherit the wish
      service.executeWorkflow("exec");
      creationRequests()[0].flush({ eid: 2 });

      expect(wsSendSpy).not.toHaveBeenCalled();
    }));

    it("does not care for the answer any more once the workspace is left", fakeAsync(() => {
      service.executeWorkflow("exec");
      const [request] = creationRequests();

      service.resetExecutionAndWorkers();

      expect(request.cancelled).toBe(true);
      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
    }));

    // Run-up-to, the form view and Time Travel replay bypass the run buttons and call this service directly,
    // so the service itself must refuse, before it resets the results on screen.
    describe("refuses, and keeps the previous results on screen,", () => {
      const entryPoints: [string, () => void][] = [
        ["executeWorkflowWithEmailNotification", () => service.executeWorkflowWithEmailNotification("e", false)],
        ["executeWorkflowWithReplay", () => service.executeWorkflowWithReplay(replayInfo)],
      ];
      let resetSpy: ReturnType<typeof vi.spyOn>;
      let statusResetSpy: ReturnType<typeof vi.spyOn>;
      let errorSpy: ReturnType<typeof vi.spyOn>;

      beforeEach(() => {
        resetSpy = vi.spyOn(service, "resetExecutionState");
        statusResetSpy = vi.spyOn(TestBed.inject(WorkflowStatusService), "resetStatus");
        errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);
      });

      afterEach(() => {
        TestBed.inject(GuiConfigService).env.warehouseEnabled = false;
      });

      const expectRefusal = (message: string): void => {
        expect(creationRequests()).toEqual([]);
        expect(resetSpy).not.toHaveBeenCalled();
        expect(statusResetSpy).not.toHaveBeenCalled();
        expect(errorSpy).toHaveBeenCalledTimes(1);
        expect(errorSpy).toHaveBeenCalledWith(message);
      };

      describe.each(entryPoints)("%s", (_, run) => {
        it("a terminating unit", fakeAsync(() => {
          selectUnit(7, "Terminating");
          run();
          expectRefusal(
            "The selected computing unit is shutting down. Wait for it to finish, then select or create another one."
          );
        }));

        for (const status of ["Failed", "Unknown"] as const) {
          it(`a ${status} unit`, fakeAsync(() => {
            selectUnit(7, status);
            run();
            expectRefusal("The selected computing unit is unavailable. Select a running unit or create a new one.");
          }));
        }

        it("no unit", fakeAsync(() => {
          vi.spyOn(service["computingUnitStatusService"], "getSelectedComputingUnitValue").mockReturnValue(null);
          run();
          expectRefusal("Create or select a computing unit before running.");
        }));

        for (const wid of [undefined, 0]) {
          it(`a workflow that is not saved yet (wid ${wid})`, fakeAsync(() => {
            openWorkflow(wid);
            run();
            expectRefusal("Create or select a computing unit before running.");
          }));
        }

        it("no warehouse while the deployment requires one (#7817)", fakeAsync(() => {
          TestBed.inject(GuiConfigService).env.warehouseEnabled = true;
          TestBed.inject(WarehouseService).selectWarehouse(undefined);
          run();
          expectRefusal("Create or select a warehouse before running.");
        }));

        // A pending unit is still starting up, so it must not be refused.
        for (const status of ["Running", "Pending"] as const) {
          it(`but not a ${status} unit`, fakeAsync(() => {
            selectUnit(7, status);
            run();
            expect(creationRequests().length).toBe(1);
            expect(errorSpy).not.toHaveBeenCalled();
          }));
        }
      });

      it("the unit before the warehouse, since a warehouse cannot rescue a dead unit", fakeAsync(() => {
        TestBed.inject(GuiConfigService).env.warehouseEnabled = true;
        TestBed.inject(WarehouseService).selectWarehouse(undefined);
        selectUnit(7, "Failed");
        service.executeWorkflow("e");
        expectRefusal("The selected computing unit is unavailable. Select a running unit or create a new one.");
      }));
    });
  });

  // ---- control commands ----------------------------------------------------------------------

  it("pauseWorkflow sends a pause request while running", () => {
    (service as any).currentState = { state: ExecutionState.Running };
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    service.pauseWorkflow();
    expect(wsSendSpy).toHaveBeenCalledWith("WorkflowPauseRequest", {});
  });

  it("killWorkflow throws in a terminal state and sends a kill request otherwise", () => {
    (service as any).currentState = { state: ExecutionState.Uninitialized };
    expect(() => service.killWorkflow()).toThrowError(
      "cannot kill workflow, the current execution state is Uninitialized"
    );

    (service as any).currentState = { state: ExecutionState.Running };
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    service.killWorkflow();
    expect(wsSendSpy).toHaveBeenCalledWith("WorkflowKillRequest", {});
  });

  it("takeGlobalCheckpoint throws when completed and sends a checkpoint request otherwise", () => {
    (service as any).currentState = { state: ExecutionState.Completed };
    expect(() => service.takeGlobalCheckpoint()).toThrowError(
      "cannot take checkpoint, the current execution state is Completed"
    );

    (service as any).currentState = { state: ExecutionState.Running };
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    service.takeGlobalCheckpoint();
    expect(wsSendSpy).toHaveBeenCalledWith("WorkflowCheckpointRequest", {});
  });

  it("resumeWorkflow sends a resume request while paused", () => {
    (service as any).currentState = { state: ExecutionState.Paused };
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    service.resumeWorkflow();
    expect(wsSendSpy).toHaveBeenCalledWith("WorkflowResumeRequest", {});
  });

  it("skipTuples requires a paused state and forwards the workers", () => {
    (service as any).currentState = { state: ExecutionState.Running };
    expect(() => service.skipTuples(["w1"])).toThrowError("cannot skip tuples, the current execution state is Running");

    (service as any).currentState = { state: ExecutionState.Paused };
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    service.skipTuples(["w1", "w2"]);
    expect(wsSendSpy).toHaveBeenCalledWith("SkipTupleRequest", { workers: ["w1", "w2"] });
  });

  it("retryExecution requires a paused state and forwards the workers", () => {
    (service as any).currentState = { state: ExecutionState.Running };
    expect(() => service.retryExecution(["w1"])).toThrowError(
      "cannot retry the current tuple, the current execution state is Running"
    );

    (service as any).currentState = { state: ExecutionState.Paused };
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    service.retryExecution(["w9"]);
    expect(wsSendSpy).toHaveBeenCalledWith("RetryRequest", { workers: ["w9"] });
  });

  describe("modifyOperatorLogic", () => {
    const plan = { operators: [{ operatorID: "1", operatorType: "Limit", limit: 5 }], links: [] } as LogicalPlan;
    let infoSpy: ReturnType<typeof vi.spyOn>;
    let errorSpy: ReturnType<typeof vi.spyOn>;

    beforeEach(() => {
      vi.spyOn(ExecuteWorkflowService, "getLogicalPlanRequest").mockReturnValue(plan);
      infoSpy = vi.spyOn(TestBed.inject(NotificationService), "info").mockReturnValue(undefined as never);
      errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);
    });

    const changeRequest = (): TestRequest =>
      TestBed.inject(HttpTestingController).expectOne(request => request.url.endsWith("/executions/12/updates"));

    it("has the Dashboard Service change the operator of the execution that is paused", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Paused, executionId: 12 });

      service.modifyOperatorLogic("1");

      const request = changeRequest();
      expect(request.request.method).toBe("POST");
      expect(request.request.body).toEqual({ operatorId: "1", logicalPlan: plan });
      request.flush(null);
      expect(infoSpy).toHaveBeenCalledWith("reconfiguration registered");
    });

    it("says why the operator cannot be changed", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Paused, executionId: 12 });

      service.modifyOperatorLogic("1");
      changeRequest().flush(
        { code: 400, message: "Limit refers to loop variables." },
        { status: 400, statusText: "Bad Request" }
      );

      expect(errorSpy).toHaveBeenCalledWith("Limit refers to loop variables.");
      expect(infoSpy).not.toHaveBeenCalled();
    });

    // Resuming goes straight to the computing unit. It would get there before the change, which is compiled first.
    describe("that is on its way when the execution is resumed", () => {
      let wsSendSpy: ReturnType<typeof vi.spyOn>;

      beforeEach(() => {
        wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
        emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Paused, executionId: 12 });
        service.modifyOperatorLogic("1");
        service.resumeWorkflow();
        service.resumeWorkflow();
        expect(wsSendSpy).not.toHaveBeenCalled();
      });

      it("is made first", () => {
        changeRequest().flush(null);
        expect(wsSendSpy.mock.calls).toEqual([["WorkflowResumeRequest", {}]]);
      });

      it("does not keep the execution paused when it is refused", () => {
        changeRequest().flush({ message: "no" }, { status: 400, statusText: "Bad Request" });
        expect(wsSendSpy.mock.calls).toEqual([["WorkflowResumeRequest", {}]]);
      });

      it("resumes nothing that is not paused any more", () => {
        emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Killed, executionId: 12 });
        changeRequest().flush(null);
        expect(wsSendSpy).not.toHaveBeenCalled();
      });
    });

    it("requires a paused execution", () => {
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running, executionId: 12 });
      expect(() => service.modifyOperatorLogic("1")).toThrowError(
        "cannot modify logic, the current execution state is Running"
      );

      // the computing unit forgot about it, for example because it was started again
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Paused });
      expect(() => service.modifyOperatorLogic("1")).toThrowError(
        "cannot modify logic, the paused execution is not known"
      );
      TestBed.inject(HttpTestingController).expectNone(() => true);
    });
  });
});
