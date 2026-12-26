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
import { ExecutionState, ExecutionStateInfo, LogicalPlan } from "../../types/execute-workflow.interface";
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
import { HttpClientTestingModule } from "@angular/common/http/testing";
import { WorkflowUtilService } from "../workflow-graph/util/workflow-util.service";

import { WorkflowSettings } from "src/app/common/type/workflow";
import { ComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { DashboardWorkflowComputingUnit } from "../../../common/type/workflow-computing-unit";
import {
  makeDashboardComputingUnit,
  makeLocalComputingUnit,
} from "../../../common/testing/computing-unit-test-fixtures";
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
  ReplayExecutionInfo,
  TexeraWebsocketEvent,
} from "../../types/workflow-websocket.interface";
import { mockScanPredicate } from "../workflow-graph/model/mock-workflow-data";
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
    vi.spyOn(TestBed.inject(WorkflowWebsocketService), "isConnected", "get").mockImplementation(() => connected$.value);
    service = TestBed.inject(ExecuteWorkflowService);
  });

  afterEach(() => {
    // sendExecutionRequest reads/writes sessionStorage; keep tests isolated
    sessionStorage.clear();
  });

  // Push an event through the stream the real WorkflowWebsocketService exposes, so the
  // constructor subscription in ExecuteWorkflowService runs exactly as it would in production.
  // websocketEvent() publicly returns the underlying Subject; casting to Subject for the test
  // avoids reaching into the service's private fields.
  const emitWsEvent = (event: TexeraWebsocketEvent): void => {
    (TestBed.inject(WorkflowWebsocketService).websocketEvent() as Subject<TexeraWebsocketEvent>).next(event);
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

    // An evicted, crash-looping or stopped unit stays selected instead of leaving the list.
    // Only the stop needs a message: a failed unit shows its own.
    it.each([
      ["Failed", []],
      ["Stopped", [["The computing unit is stopped. See the execution history for how the last run ended."]]],
    ] as const)("ends the run when the unit reports %s with the socket down", (status, messages) => {
      const infoSpy = vi.spyOn(TestBed.inject(NotificationService), "info").mockReturnValue(undefined as never);
      emitWsEvent({ type: "WorkflowStateEvent", state: ExecutionState.Running });
      selectedUnit$.next(unit(7));
      connected$.next(false);

      selectedUnit$.next(unit(7, status));
      selectedUnit$.next(unit(7, status));

      expect(service.getExecutionState().state).toBe(ExecutionState.Uninitialized);
      expect(infoSpy.mock.calls).toEqual(messages);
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
      ExecutionState.Queued,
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

      emitWsEvent({ type: "WorkflowQueuedEvent", position: 1 });
      expect(service.isExecutionInFlight(), ExecutionState.Queued).toBe(true);
      expect(disable, ExecutionState.Queued).toHaveBeenCalled();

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

  it("should msg backend when executing workflow", fakeAsync(() => {
    const logicalPlan: LogicalPlan = ExecuteWorkflowService.getLogicalPlanRequest(mockWorkflowPlan_scan_result);
    const wsSendSpy = vi.spyOn((service as any).workflowWebsocketService, "send");
    const settings = service["workflowActionService"].getWorkflowSettings();
    service.sendExecutionRequest("", logicalPlan, settings, false, undefined);
    tick(FORM_DEBOUNCE_TIME_MS + 1);
    flush();
    expect(wsSendSpy).toHaveBeenCalledTimes(1);
  }));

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

  it("should execute workflow with email notification successfully", () => {
    const executionName = "Test Execution";
    const emailNotificationEnabled = true;
    const targetOperatorId = "test-operator-id";

    const logicalPlanSpy = vi.spyOn(ExecuteWorkflowService, "getLogicalPlanRequest").mockReturnValue({} as LogicalPlan);
    const settingsSpy = vi
      .spyOn(service["workflowActionService"], "getWorkflowSettings")
      .mockReturnValue({} as WorkflowSettings);
    const resetExecutionStateSpy = vi.spyOn(service, "resetExecutionState");
    const resetStatusSpy = vi.spyOn(service["workflowStatusService"], "resetStatus");
    const sendExecutionRequestSpy = vi.spyOn(service, "sendExecutionRequest");

    service.executeWorkflowWithEmailNotification(executionName, emailNotificationEnabled, targetOperatorId);

    expect(logicalPlanSpy).toHaveBeenCalledWith(service["workflowActionService"].getTexeraGraph(), targetOperatorId);
    expect(settingsSpy).toHaveBeenCalled();
    expect(resetExecutionStateSpy).toHaveBeenCalled();
    expect(resetStatusSpy).toHaveBeenCalled();
    expect(sendExecutionRequestSpy).toHaveBeenCalledWith(
      executionName,
      expect.any(Object),
      expect.any(Object),
      emailNotificationEnabled
    );
  });

  it("should handle failure when executing workflow with email notification", () => {
    const executionName = "Test Execution";
    const emailNotificationEnabled = true;
    const targetOperatorId = "test-operator-id";

    const logicalPlanSpy = vi.spyOn(ExecuteWorkflowService, "getLogicalPlanRequest").mockImplementation(() => {
      throw "Logical plan error";
    });
    const resetExecutionStateSpy = vi.spyOn(service, "resetExecutionState");
    const resetStatusSpy = vi.spyOn(service["workflowStatusService"], "resetStatus");
    const sendExecutionRequestSpy = vi.spyOn(service, "sendExecutionRequest");

    expect(() => {
      service.executeWorkflowWithEmailNotification(executionName, emailNotificationEnabled, targetOperatorId);
    }).toThrowError("Logical plan error");

    expect(logicalPlanSpy).toHaveBeenCalledWith(service["workflowActionService"].getTexeraGraph(), targetOperatorId);
    expect(resetExecutionStateSpy).not.toHaveBeenCalled();
    expect(resetStatusSpy).not.toHaveBeenCalled();
    expect(sendExecutionRequestSpy).not.toHaveBeenCalled();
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

  it("handleReconfigurationEvent shows an error notification for an invalid ModifyLogicResponse", () => {
    const errorSpy = vi.spyOn(service["notificationService"], "error").mockImplementation(() => undefined as any);
    service.handleReconfigurationEvent({
      type: "ModifyLogicResponse",
      opId: "1",
      isValid: false,
      errorMessage: "boom",
    });
    expect(errorSpy).toHaveBeenCalledWith("boom");
  });

  it("handleReconfigurationEvent confirms a valid ModifyLogicResponse", () => {
    const infoSpy = vi.spyOn(service["notificationService"], "info").mockImplementation(() => undefined as any);
    service.handleReconfigurationEvent({ type: "ModifyLogicResponse", opId: "1", isValid: true, errorMessage: "" });
    expect(infoSpy).toHaveBeenCalledWith("reconfiguration registered");
  });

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

  it("handleExecutionEvent enters Queued with the run's place in line", () => {
    expect(service.handleExecutionEvent({ type: "WorkflowQueuedEvent", position: 3 })).toEqual({
      state: ExecutionState.Queued,
      position: 3,
    });
  });

  it("handleExecutionEvent ignores a Queued state that comes without a place in line", () => {
    const result = service.handleExecutionEvent({ type: "WorkflowStateEvent", state: ExecutionState.Queued });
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

  it("executeWorkflowWithReplay builds a replay request and forwards the replay info", () => {
    const logicalPlanSpy = vi.spyOn(ExecuteWorkflowService, "getLogicalPlanRequest").mockReturnValue({} as LogicalPlan);
    const resetExecutionStateSpy = vi.spyOn(service, "resetExecutionState");
    const resetStatusSpy = vi.spyOn(service["workflowStatusService"], "resetStatus");
    const sendExecutionRequestSpy = vi.spyOn(service, "sendExecutionRequest").mockImplementation(() => {});
    const replayInfo: ReplayExecutionInfo = { eid: 42, interaction: "step-3" };

    service.executeWorkflowWithReplay(replayInfo);

    expect(logicalPlanSpy).toHaveBeenCalledWith(service["workflowActionService"].getTexeraGraph());
    expect(resetExecutionStateSpy).toHaveBeenCalled();
    expect(resetStatusSpy).toHaveBeenCalled();
    expect(sendExecutionRequestSpy).toHaveBeenCalledWith(
      "Replay run of 42 to step-3",
      expect.any(Object),
      expect.any(Object),
      false,
      replayInfo
    );
  });

  // ---- sendExecutionRequest branches ---------------------------------------------------------

  it("sendExecutionRequest includes the selected computing unit id in the request", fakeAsync(() => {
    vi.spyOn(service["computingUnitStatusService"], "getSelectedComputingUnitValue").mockReturnValue({
      computingUnit: { cuid: 99 },
    } as any);
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    const settings = service["workflowActionService"].getWorkflowSettings();

    service.sendExecutionRequest("exec", {} as LogicalPlan, settings, true, undefined);
    tick(FORM_DEBOUNCE_TIME_MS + 1);
    flush();

    expect(wsSendSpy).toHaveBeenCalledWith(
      "WorkflowExecuteRequest",
      expect.objectContaining({ computingUnitId: 99, emailNotificationEnabled: true, executionName: "exec" })
    );
  }));

  describe("running on a stopped computing unit", () => {
    const unit = (cuid: number, status: DashboardWorkflowComputingUnit["status"]) =>
      makeDashboardComputingUnit({ status, computingUnit: { cuid, type: "kubernetes" } });
    let connectionReset$: Subject<void>;
    let started$: Subject<Response>;
    let startUnit: ReturnType<typeof vi.spyOn>;
    let wsSendSpy: ReturnType<typeof vi.spyOn>;

    beforeEach(() => {
      connectionReset$ = new Subject();
      started$ = new Subject();
      const statusService = TestBed.inject(ComputingUnitStatusService);
      startUnit = vi.spyOn(statusService, "startComputingUnit").mockImplementation(cuid => {
        selectedUnit$.next(unit(cuid, "Pending"));
        return started$;
      });
      vi.spyOn(statusService, "getConnectionResetStream").mockReturnValue(connectionReset$);
      vi.spyOn(statusService, "getSelectedComputingUnitValue").mockImplementation(() => selectedUnit$.value);
      wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
      connected$.next(false);
      selectedUnit$.next(unit(7, "Stopped"));
    });

    const sentRuns = (): unknown[] => {
      tick(FORM_DEBOUNCE_TIME_MS + 1);
      return (wsSendSpy.mock.calls as [string, unknown][])
        .filter(([type]) => type === "WorkflowExecuteRequest")
        .map(([, request]) => request);
    };

    it("starts the unit, and sends the run once the unit accepts connections", fakeAsync(() => {
      expect(service.executeWorkflow("exec")).toBe(true);
      expect(startUnit).toHaveBeenCalledWith(7);

      started$.next({} as Response);
      selectedUnit$.next(unit(7, "Running"));
      expect(sentRuns()).toEqual([]);

      connected$.next(true);
      expect(sentRuns()).toEqual([expect.objectContaining({ executionName: "exec", computingUnitId: 7 })]);

      // A later reconnect must not send it again.
      connected$.next(false);
      connected$.next(true);
      expect(sentRuns()).toHaveLength(1);
    }));

    it("sends only the latest run when another one is submitted while the unit starts", fakeAsync(() => {
      service.executeWorkflow("first");
      started$.next({} as Response);
      service.executeWorkflow("second");
      started$.next({} as Response);

      connected$.next(true);

      expect(sentRuns()).toEqual([expect.objectContaining({ executionName: "second" })]);
    }));

    it("says why the unit did not start, and drops the run", fakeAsync(() => {
      const errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);
      service.executeWorkflow("exec");

      started$.error(new Error("no GPU left"));
      connected$.next(true);

      expect(errorSpy).toHaveBeenCalledWith("Failed to start computing unit: no GPU left");
      expect(sentRuns()).toEqual([]);
    }));

    // Run-up-to and Form View do not wait for the socket as the Run button does.
    for (const status of ["Pending", "Running"] as const) {
      it(`sends a run on a ${status} unit once it accepts connections, without starting it`, fakeAsync(() => {
        selectedUnit$.next(unit(7, status));
        service.executeWorkflow("exec");
        expect(sentRuns()).toEqual([]);

        connected$.next(true);

        expect(sentRuns()).toHaveLength(1);
        expect(startUnit).not.toHaveBeenCalled();
      }));
    }

    // It always reads as Running, so nothing would end the wait if its process is gone.
    it("does not wait for a local unit", fakeAsync(() => {
      selectedUnit$.next(makeLocalComputingUnit(7));
      service.executeWorkflow("exec");

      expect(sentRuns()).toHaveLength(1);
    }));

    // The plan was taken when the run was submitted, so a later edit would not be part of it.
    it("locks the graph while the run waits", fakeAsync(() => {
      const enable = vi.spyOn(service["workflowActionService"], "enableWorkflowModification");
      const disable = vi.spyOn(service["workflowActionService"], "disableWorkflowModification");
      service.executeWorkflow("exec");
      expect(disable).toHaveBeenCalled();

      enable.mockClear();
      service.reapplyExecutionLock();
      expect(enable).not.toHaveBeenCalled();
    }));

    const failed = [["Failed to start computing unit: it stopped or failed, so the workflow was not run"]];
    const losses: [string, () => void, string[][]][] = [
      ["the unit is stopped again", () => selectedUnit$.next(unit(7, "Stopped")), failed],
      ["the unit fails", () => selectedUnit$.next(unit(7, "Failed")), failed],
      ["the unit is terminated", () => selectedUnit$.next(unit(7, "Terminating")), failed],
      ["another unit or workflow is opened", () => connectionReset$.next(), []],
      // The next workflow's socket must not get this workflow's run.
      ["the user leaves", () => [null, unit(8, "Running")].forEach(next => selectedUnit$.next(next)), []],
      ["the user presses Kill", () => service.killWorkflow(), []],
    ];
    for (const [loss, happen, messages] of losses) {
      for (const answered of [true, false]) {
        it(`drops the run when ${loss} ${answered ? "after" : "before"} the start is answered`, fakeAsync(() => {
          const notifications = TestBed.inject(NotificationService);
          const errorSpy = vi.spyOn(notifications, "error").mockReturnValue(undefined as never);
          const infoSpy = vi.spyOn(notifications, "info").mockReturnValue(undefined as never);
          const enable = vi.spyOn(service["workflowActionService"], "enableWorkflowModification");
          service.executeWorkflow("exec");
          if (answered) {
            started$.next({} as Response);
          }
          expect(service.isExecutionInFlight()).toBe(true);
          enable.mockClear();

          happen();
          started$.next({} as Response);
          connected$.next(true);

          expect(service.isExecutionInFlight()).toBe(false);
          expect(enable).toHaveBeenCalled();
          expect(sentRuns()).toEqual([]);
          expect(errorSpy.mock.calls).toEqual(messages);
          expect(infoSpy).not.toHaveBeenCalled();
          expect(wsSendSpy).not.toHaveBeenCalledWith("WorkflowKillRequest", expect.anything());
        }));
      }
    }
  });

  it("a refused run leaves the previous execution's state untouched (#7817)", () => {
    TestBed.inject(GuiConfigService).env.warehouseEnabled = true;
    try {
      TestBed.inject(WarehouseService).selectWarehouse(undefined);
      const resetSpy = vi.spyOn(service, "resetExecutionState");
      const statusResetSpy = vi.spyOn(TestBed.inject(WorkflowStatusService), "resetStatus");
      vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);

      service.executeWorkflowWithEmailNotification("exec", false);

      expect(resetSpy).not.toHaveBeenCalled();
      expect(statusResetSpy).not.toHaveBeenCalled();
    } finally {
      TestBed.inject(GuiConfigService).env.warehouseEnabled = false;
    }
  });

  it("refuses to run without a warehouse while the deployment requires one (#7817)", fakeAsync(() => {
    // Paths that bypass the menu gate (form view, run-up-to, replay) all funnel
    // through sendExecutionRequest; the shared storage must not catch them.
    TestBed.inject(GuiConfigService).env.warehouseEnabled = true;
    try {
      TestBed.inject(WarehouseService).selectWarehouse(undefined);
      const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
      const errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);

      service.executeWorkflowWithEmailNotification("exec", false);
      tick(FORM_DEBOUNCE_TIME_MS + 1);
      flush();

      expect(wsSendSpy).not.toHaveBeenCalledWith("WorkflowExecuteRequest", expect.anything());
      expect(errorSpy).toHaveBeenCalledWith("Create or select a warehouse before running.");
    } finally {
      TestBed.inject(GuiConfigService).env.warehouseEnabled = false;
    }
  }));

  // ---- refusing to run on a unit that cannot accept work -------------------------------------

  describe("refusing to run on a computing unit that cannot accept work", () => {
    // Run-up-to and Time Travel replay bypass the run buttons and call this service directly,
    // so the service itself must refuse, before it resets the results on screen.
    const selectUnitWithStatus = (status: DashboardWorkflowComputingUnit["status"]): void => {
      vi.spyOn(service["computingUnitStatusService"], "getSelectedComputingUnitValue").mockReturnValue({
        computingUnit: { cuid: 7 },
        status,
      } as unknown as DashboardWorkflowComputingUnit);
    };

    const replayInfo: ReplayExecutionInfo = { eid: 42, interaction: "step-3" };

    const entryPoints: { name: string; run: () => void }[] = [
      {
        name: "executeWorkflowWithEmailNotification",
        run: () => service.executeWorkflowWithEmailNotification("e", false),
      },
      { name: "executeWorkflowWithReplay", run: () => service.executeWorkflowWithReplay(replayInfo) },
    ];

    for (const entryPoint of entryPoints) {
      it(`${entryPoint.name} refuses a terminating unit and keeps the previous results on screen`, fakeAsync(() => {
        selectUnitWithStatus("Terminating");
        const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
        const resetSpy = vi.spyOn(service, "resetExecutionState");
        const statusResetSpy = vi.spyOn(TestBed.inject(WorkflowStatusService), "resetStatus");
        const errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);

        entryPoint.run();
        tick(FORM_DEBOUNCE_TIME_MS + 1);
        flush();

        expect(wsSendSpy).not.toHaveBeenCalledWith("WorkflowExecuteRequest", expect.anything());
        expect(resetSpy).not.toHaveBeenCalled();
        expect(statusResetSpy).not.toHaveBeenCalled();
        expect(errorSpy).toHaveBeenCalledWith(
          "The selected computing unit is shutting down. Wait for it to finish, then select or create another one."
        );
      }));

      it.each(["Failed", "Unknown"] as const)(
        `${entryPoint.name} refuses a %s unit and keeps the previous results on screen`,
        status => {
          selectUnitWithStatus(status);
          const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
          const resetSpy = vi.spyOn(service, "resetExecutionState");
          const statusResetSpy = vi.spyOn(TestBed.inject(WorkflowStatusService), "resetStatus");
          const errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);

          entryPoint.run();

          expect(wsSendSpy).not.toHaveBeenCalledWith("WorkflowExecuteRequest", expect.anything());
          expect(resetSpy).not.toHaveBeenCalled();
          expect(statusResetSpy).not.toHaveBeenCalled();
          expect(errorSpy).toHaveBeenCalledWith(
            "The selected computing unit is unavailable. Select a running unit or create a new one."
          );
        }
      );

      it.each(["Running", "Pending"] as const)(`${entryPoint.name} still runs on a %s unit`, status => {
        // Pending is still starting up, so it must not be blocked.
        selectUnitWithStatus(status);
        const sendExecutionRequestSpy = vi.spyOn(service, "sendExecutionRequest").mockImplementation(() => {});
        const errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);

        entryPoint.run();

        expect(sendExecutionRequestSpy).toHaveBeenCalled();
        expect(errorSpy).not.toHaveBeenCalled();
      });
    }

    it("refuses on the unit before the warehouse, since a warehouse cannot rescue a dead unit", () => {
      TestBed.inject(GuiConfigService).env.warehouseEnabled = true;
      try {
        TestBed.inject(WarehouseService).selectWarehouse(undefined);
        selectUnitWithStatus("Failed");
        const errorSpy = vi.spyOn(TestBed.inject(NotificationService), "error").mockReturnValue(undefined as never);

        service.executeWorkflowWithEmailNotification("e", false);

        expect(errorSpy).toHaveBeenCalledTimes(1);
        expect(errorSpy).toHaveBeenCalledWith(
          "The selected computing unit is unavailable. Select a running unit or create a new one."
        );
      } finally {
        TestBed.inject(GuiConfigService).env.warehouseEnabled = false;
      }
    });

    it("runs normally when no unit is selected at all, leaving that to the existing warning", () => {
      // No unit selected is not a terminal state; sendExecutionRequest already warns about it.
      const sendExecutionRequestSpy = vi.spyOn(service, "sendExecutionRequest").mockImplementation(() => {});

      service.executeWorkflowWithEmailNotification("e", false);

      expect(sendExecutionRequestSpy).toHaveBeenCalled();
    });
  });

  it("sendExecutionRequest carries the picked warehouse id, and none when unset (#7817)", fakeAsync(() => {
    const warehouseService = TestBed.inject(WarehouseService);
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    const settings = service["workflowActionService"].getWorkflowSettings();

    warehouseService.selectWarehouse(7);
    service.sendExecutionRequest("exec", {} as LogicalPlan, settings, false, undefined);
    tick(FORM_DEBOUNCE_TIME_MS + 1);
    flush();
    expect(wsSendSpy).toHaveBeenLastCalledWith("WorkflowExecuteRequest", expect.objectContaining({ warehouseId: 7 }));

    warehouseService.selectWarehouse(undefined);
    service.sendExecutionRequest("exec", {} as LogicalPlan, settings, false, undefined);
    tick(FORM_DEBOUNCE_TIME_MS + 1);
    flush();
    expect(wsSendSpy).toHaveBeenLastCalledWith(
      "WorkflowExecuteRequest",
      expect.objectContaining({ warehouseId: undefined })
    );
  }));

  it("sendExecutionRequest flags stored pagination info as belonging to a new execution", fakeAsync(() => {
    sessionSetObject(PAGINATION_INFO_STORAGE_KEY, { newWorkflowExecuted: false });
    const settings = service["workflowActionService"].getWorkflowSettings();

    service.sendExecutionRequest("exec", {} as LogicalPlan, settings, false, undefined);
    tick(FORM_DEBOUNCE_TIME_MS + 1);
    flush();

    const stored = sessionGetObject<ResultPaginationInfo>(PAGINATION_INFO_STORAGE_KEY);
    expect(stored?.newWorkflowExecuted).toBe(true);
  }));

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

  it("modifyOperatorLogic requires a paused state and sends the operator logic", () => {
    (service as any).currentState = { state: ExecutionState.Running };
    expect(() => service.modifyOperatorLogic("1")).toThrowError(
      "cannot modify logic, the current execution state is Running"
    );

    (service as any).currentState = { state: ExecutionState.Paused };
    vi.spyOn(service["workflowActionService"].getTexeraGraph(), "getOperator").mockReturnValue(mockScanPredicate);
    const wsSendSpy = vi.spyOn(service["workflowWebsocketService"], "send");
    service.modifyOperatorLogic("1");
    expect(wsSendSpy).toHaveBeenCalledWith("ModifyLogicRequest", {
      operator: { operatorID: "1", operatorType: "ScanSource" },
    });
  });
});
