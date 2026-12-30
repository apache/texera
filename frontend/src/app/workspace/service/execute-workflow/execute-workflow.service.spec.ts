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
import { testPort, testMacro, expansionFixture, setMacroGraph } from "../../../common/testing/macro-graph";
import { testBinding, testLink } from "../../../common/testing/workflow-graph";

import { MacroExpansionService } from "../macro/macro-expansion.service";
import { MacroNavigationService } from "../macro/macro-navigation.service";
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
import { BehaviorSubject, of, ObservedValueOf, Subject } from "rxjs";
import { WorkflowWebsocketService } from "../workflow-websocket/workflow-websocket.service";
import { WorkflowStatusService } from "../workflow-status/workflow-status.service";
import { NotificationService } from "../../../common/service/notification/notification.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";

import { mockLogicalPlan_scan_result, mockWorkflowPlan_scan_result } from "./mock-workflow-plan";
import { HttpClientTestingModule } from "@angular/common/http/testing";

import { WorkflowSettings } from "src/app/common/type/workflow";
import { ComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { DashboardWorkflowComputingUnit } from "../../../common/type/workflow-computing-unit";
import { WarehouseService } from "../../../common/service/warehouse/warehouse.service";
import { AuthService } from "src/app/common/service/user/auth.service";
import { StubAuthService } from "src/app/common/service/user/stub-auth.service";
import { UserService } from "src/app/common/service/user/user.service";
import { StubUserService } from "src/app/common/service/user/stub-user.service";
import { MockComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/mock-computing-unit-status.service";
import {
  RegionStateEvent,
  RegionUpdateEvent,
  ReplayExecutionInfo,
  TexeraWebsocketEvent,
} from "../../types/workflow-websocket.interface";
import { mockScanPredicate, mockSentimentPredicate } from "../workflow-graph/model/mock-workflow-data";

import { WorkflowGraph } from "../workflow-graph/model/workflow-graph";
import { macroWorkspaceTestProviders } from "../macro/macro-workspace.spec-harness";
import { macroInstance } from "../../../common/util/workflow-macro";
import { PAGINATION_INFO_STORAGE_KEY, ResultPaginationInfo } from "../../types/result-table.interface";
import { sessionGetObject, sessionSetObject } from "../../../common/util/storage";

describe("ExecuteWorkflowService", () => {
  let service: ExecuteWorkflowService;
  let mockDocument: Document;
  let selectedUnit$: BehaviorSubject<DashboardWorkflowComputingUnit | null>;
  let connected$: BehaviorSubject<boolean>;

  beforeEach(() => {
    TestBed.configureTestingModule({
      imports: [HttpClientTestingModule],
      providers: [
        ...macroWorkspaceTestProviders,
        { provide: ComputingUnitStatusService, useClass: MockComputingUnitStatusService },
        { provide: DOCUMENT, useValue: { location: { origin: "https://texera.example.com" } } },
        { provide: AuthService, useClass: StubAuthService },
        { provide: UserService, useClass: StubUserService },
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
  const emitRegions = (regions: RegionUpdateEvent["regions"]) => emitWsEvent({ type: "RegionUpdateEvent", regions });
  const observeRegions = () => {
    const updates: ObservedValueOf<ReturnType<ExecuteWorkflowService["getRegionUpdateStream"]>>[] = [];
    service.getRegionUpdateStream().subscribe(event => updates.push(event));
    return updates;
  };
  const observeRegionStates = () => {
    const states: RegionStateEvent[] = [];
    service.getRegionStateStream().subscribe(event => states.push(event));
    return states;
  };
  const watchRun = () => ({
    send: vi.spyOn(TestBed.inject(WorkflowWebsocketService), "send"),
    reset: vi.spyOn(service, "resetExecutionState"),
    resetStatus: vi.spyOn(TestBed.inject(WorkflowStatusService), "resetStatus"),
    error: vi.spyOn(TestBed.inject(NotificationService), "error").mockImplementation(() => {}),
  });

  it("should be created", inject([ExecuteWorkflowService], (injectedService: ExecuteWorkflowService) => {
    expect(injectedService).toBeTruthy();
  }));

  it("sends pinned snapshots and canvas result IDs for backend expansion", () => {
    const d = testMacro("analysis", [mockSentimentPredicate], {
      inputs: [testPort("input-0", mockSentimentPredicate.operatorID)],
      outputs: [testPort("output-0", mockSentimentPredicate.operatorID)],
      version: 8,
      name: "Analysis",
    });
    const macro = { ...macroInstance(d, "m"), viewResult: true, markedForReuse: true };
    const graph = new WorkflowGraph(
      [mockScanPredicate, macro],
      [testLink(mockScanPredicate.operatorID, "m", "output-0", "input-0", "input")]
    );
    try {
      const plan = ExecuteWorkflowService.getLogicalPlanRequest(graph, "m", [d]);
      expect(plan.operators).toEqual([]);
      expect(plan.links).toEqual([]);
      expect(plan.macroContent).toEqual({
        operators: graph.getAllOperators(),
        links: graph.getAllLinks(),
        macroDependencies: [d],
      });
      expect(plan.executeOperatorIds).toEqual(expect.arrayContaining(["m", mockScanPredicate.operatorID]));
      expect(plan.opsToViewResult).toEqual(["m"]);
      expect(plan.opsToReuseResult).toEqual(["m"]);
      expect(ExecuteWorkflowService.getLogicalPlanRequest(graph).macroContent?.macroDependencies).toEqual([]);
      // Structural validation belongs to the backend, including for whole-workflow requests.
      const cycle = testLink("m", "m", "output-0", "input-0", "cycle");
      graph.addLink(cycle);
      expect(ExecuteWorkflowService.getLogicalPlanRequest(graph, undefined, [d]).macroContent!.links).toContainEqual(
        cycle
      );
    } finally {
      graph.sharedModel.destroy();
    }
  });

  it("preserves ordinary multi-port plans, authoritative operator IDs, and empty graphs", () => {
    const source = {
      ...mockScanPredicate,
      operatorID: "café",
      operatorProperties: { operatorID: "user value", value: "東京" },
      outputPorts: [{ portID: "left" }, { portID: "right" }],
    };
    const target = {
      ...mockSentimentPredicate,
      operatorID: "target",
      inputPorts: [{ portID: "first" }, { portID: "second" }],
    };
    const graph = new WorkflowGraph([source, target], [testLink("café", "target", "right", "second", "connection")]);
    const empty = new WorkflowGraph();
    try {
      const plan = ExecuteWorkflowService.getLogicalPlanRequest(graph, "target");
      expect(plan.operators.find(op => op.operatorID === "café")).toMatchObject({
        value: "東京",
        outputPorts: source.outputPorts,
      });
      expect(plan.links).toEqual([
        {
          fromOpId: "café",
          fromPortId: { id: 1, internal: false },
          toOpId: "target",
          toPortId: { id: 1, internal: false },
        },
      ]);
      expect(graph.getOperator("café")).toEqual(source);
      expect(ExecuteWorkflowService.getLogicalPlanRequest(empty)).toEqual({
        operators: [],
        links: [],
        opsToViewResult: [],
        opsToReuseResult: [],
      });
    } finally {
      graph.sharedModel.destroy();
      empty.sharedModel.destroy();
    }
  });

  it.each([false, true])(
    "checks required external inputs (%s) before preparing the root for execution",
    async external => {
      const actions = TestBed.inject(WorkflowActionService);
      actions.addOperator(mockScanPredicate, { x: 0, y: 0 });
      setMacroGraph(actions, {
        id: "macro",
        inputs: external ? [{ portID: "rows", targets: [] }] : [],
        outputs: [testPort("result", mockScanPredicate.operatorID, "output-0")],
      });
      const before = actions.getWorkflowContent();
      const run = watchRun();
      if (!external) {
        const expansion = vi
          .spyOn(TestBed.inject(MacroExpansionService), "expand")
          .mockRejectedValue(new Error("preflight reached"));
        await service.executeWorkflow("root");
        expect(expansion).toHaveBeenCalledWith(before);
        expect(run.error).toHaveBeenCalledWith("preflight reached");
        return;
      }
      service.executeWorkflow("macro");
      service.executeWorkflow("macro", mockScanPredicate.operatorID);
      service.executeWorkflowWithReplay({ eid: 42, interaction: "step-3" });
      expect(run.error).toHaveBeenCalledTimes(3);
      expect(run.error).toHaveBeenCalledWith("Add this macro to a workflow, then run that workflow.");
      expect(run.send).not.toHaveBeenCalled();
      expect(run.reset).not.toHaveBeenCalled();
      expect(run.resetStatus).not.toHaveBeenCalled();
      expect(actions.getWorkflowContent()).toEqual(before);
    }
  );

  it("only sends the latest replay if selections overlap during the debounce", fakeAsync(() => {
    const { send } = watchRun();
    service.executeWorkflowWithReplay({ eid: 2, interaction: "first" });
    service.executeWorkflowWithReplay({ eid: 3, interaction: "latest" });
    tick(FORM_DEBOUNCE_TIME_MS + 1);
    const requests = send.mock.calls.filter(([type]) => type === "WorkflowExecuteRequest");
    expect(requests).toHaveLength(1);
    expect(requests[0][1]).toMatchObject({ replayFromExecution: { eid: 3, interaction: "latest" } });
  }));

  it.each([false, true])("ignores superseded macro compilation (failed = %s)", async failed => {
    const actions = TestBed.inject(WorkflowActionService);
    actions.addOperator(mockScanPredicate, { x: 0, y: 0 });
    setMacroGraph(actions, {
      id: "macro",
      inputs: [],
      outputs: [testPort("result", mockScanPredicate.operatorID, "output-0")],
    });
    const expand = vi.spyOn(TestBed.inject(MacroExpansionService), "expand");
    if (failed) expand.mockRejectedValueOnce(new Error("first"));
    else expand.mockResolvedValueOnce(expansionFixture(actions.getWorkflowContent(), []));
    expand.mockRejectedValueOnce(new Error("latest"));
    const run = watchRun();
    const first = service.executeWorkflowWithReplay({ eid: 2, interaction: "first" });
    const latest = service.executeWorkflowWithReplay({ eid: 3, interaction: "latest" });
    expect(await Promise.all([first, latest])).toEqual([false, false]);
    expect(run.error).toHaveBeenCalledTimes(1);
    expect(run.error).toHaveBeenCalledWith("latest");
    expect(run.reset).not.toHaveBeenCalled();
  });

  it("reports a missing macro bundle without throwing or resetting the execution", async () => {
    const actions = TestBed.inject(WorkflowActionService);
    const d = testMacro("missing", [mockScanPredicate], {
      outputs: [testPort("output-0", mockScanPredicate.operatorID)],
      name: "Missing",
    });
    actions.setMacroDependencies([d]);
    actions.addOperator(macroInstance(d, "macro"), { x: 0, y: 0 });
    actions.setMacroDependencies([]);
    const { error, reset } = watchRun();
    vi.spyOn(TestBed.inject(MacroExpansionService), "expand").mockRejectedValue(new Error("Missing macro version"));
    await service.executeWorkflow("Broken");
    expect(error).toHaveBeenCalledWith(expect.stringContaining("Missing macro version"));
    expect(reset).not.toHaveBeenCalled();
  });

  it("uses the executed revision for followed workers, regions and failures and refuses stale paused edits", async () => {
    const actions = TestBed.inject(WorkflowActionService);
    const status = TestBed.inject(WorkflowStatusService);
    const expansions = TestBed.inject(MacroExpansionService);
    TestBed.inject(MacroNavigationService);
    const pin = testMacro("child", [mockScanPredicate], { wid: 12 });
    const latest = testMacro("child", [mockSentimentPredicate], { wid: 12, version: 2 });
    actions.setMacroDependencies([pin]);
    actions.addOperator({ ...macroInstance(pin, "call"), followLatest: true }, { x: 0, y: 0 });
    const preview = actions.getWorkflowContent();
    const run = {
      ...preview,
      operators: [{ ...macroInstance(latest, "call"), followLatest: true }],
      macroDependencies: [latest],
    };
    expansions.remember(preview, expansionFixture(preview, [[["call", "old"], mockScanPredicate]]));
    const actual = expansionFixture(run, [[["call", "new"], mockSentimentPredicate]]);
    const [operatorId] = Object.keys(actual.paths);
    status.setExternalStatus({}, run);
    const updates = observeRegions();
    emitRegions([[1, [operatorId]]]);
    emitWsEvent({ type: "WorkerAssignmentUpdateEvent", operatorId, workerIds: ["new-worker"] });
    const error = {
      message: "failed",
      details: "",
      operatorId,
      workerId: "w",
      type: { name: "Error" },
      timestamp: { nanos: 0, seconds: 1 },
    };
    emitWsEvent({ type: "WorkflowErrorEvent", fatalErrors: [error] });
    expect(service.getWorkerIds("call")).toEqual([]);
    expansions.remember(run, actual);
    expect(updates.at(-1)?.regions).toEqual([[1, ["call"]]]);
    expect(service.getWorkerIds("call")).toEqual(["new-worker"]);
    expect(service.getErrorMessages()).toMatchObject([{ operatorId: "call" }]);
    (service as any).currentState = { state: ExecutionState.Paused };
    const send = vi.spyOn(TestBed.inject(WorkflowWebsocketService), "send");
    await expect(service.modifyOperatorLogic("call")).rejects.toThrow(/revision/);
    expect(send).not.toHaveBeenCalled();
  });

  it("checks followed descendants even when the paused outer call is pinned", async () => {
    const actions = TestBed.inject(WorkflowActionService);
    const status = TestBed.inject(WorkflowStatusService);
    const nested = (version: number) => {
      const leaf = testMacro("leaf", [mockScanPredicate], { wid: 12, version });
      const parent = testMacro("parent", [{ ...macroInstance(leaf, "inner"), followLatest: true }]);
      return [parent, leaf];
    };
    const definitions = nested(1);
    actions.setMacroDependencies(definitions);
    actions.addOperator(macroInstance(definitions[0], "outer"), { x: 0, y: 0 });
    const content = actions.getWorkflowContent();
    const result = expansionFixture(content, [[["outer", "inner", mockScanPredicate.operatorID], mockScanPredicate]]);
    TestBed.inject(MacroExpansionService).remember(content, result);
    (service as any).currentState = { state: ExecutionState.Paused };
    const send = vi.spyOn(TestBed.inject(WorkflowWebsocketService), "send");
    status.setExternalStatus({}, { ...content, macroDependencies: nested(2) });
    await expect(service.modifyOperatorLogic("outer")).rejects.toThrow(/revision/);
    expect(send).not.toHaveBeenCalled();
    status.setExternalStatus({}, content);
    await service.modifyOperatorLogic("outer");
    expect(send).toHaveBeenCalledOnce();
  });

  it("reconfigures a paused macro using backend leaves and rejects missing versions before sending", async () => {
    const actions = TestBed.inject(WorkflowActionService);
    const definition = testMacro("live", [mockSentimentPredicate], {
      formBinding: testBinding(mockSentimentPredicate.operatorID, "attribute", "attribute", "Attribute"),
      inputs: [testPort("input-0", mockSentimentPredicate.operatorID)],
      outputs: [testPort("output-0", mockSentimentPredicate.operatorID)],
      name: "Live",
    });
    actions.setMacroDependencies([definition]);
    actions.addOperator(
      { ...macroInstance(definition, "m"), operatorProperties: { attribute: "new column" } },
      { x: 0, y: 0 }
    );
    (service as any).currentState = { state: ExecutionState.Paused };
    const send = vi.spyOn(TestBed.inject(WorkflowWebsocketService), "send");
    const compile = vi
      .spyOn(TestBed.inject(MacroExpansionService), "expand")
      .mockResolvedValue(
        expansionFixture(actions.getWorkflowContent(), [
          [
            ["m", mockSentimentPredicate.operatorID],
            { ...mockSentimentPredicate, operatorProperties: { attribute: "new column" } },
          ],
        ])
      );
    await service.modifyOperatorLogic("m");
    expect(send).toHaveBeenCalledOnce();
    expect(send).toHaveBeenCalledWith("ModifyLogicRequest", {
      operator: expect.objectContaining({ operatorType: "NlpSentiment", attribute: "new column" }),
    });
    send.mockClear();
    actions.setMacroDependencies([]);
    compile.mockRejectedValue(new Error("Missing macro version"));
    await expect(service.modifyOperatorLogic("m")).rejects.toThrow(/macro version/i);
    expect(send).not.toHaveBeenCalled();
  });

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

    expect(logicalPlanSpy).toHaveBeenCalledWith(
      service["workflowActionService"].getTexeraGraph(),
      targetOperatorId,
      [],
      undefined
    );
    expect(settingsSpy).toHaveBeenCalled();
    expect(resetExecutionStateSpy).toHaveBeenCalled();
    expect(resetStatusSpy).toHaveBeenCalled();
    expect(sendExecutionRequestSpy).toHaveBeenCalledWith(
      executionName,
      expect.any(Object),
      expect.any(Object),
      emailNotificationEnabled,
      undefined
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

    expect(logicalPlanSpy).toHaveBeenCalledWith(
      service["workflowActionService"].getTexeraGraph(),
      targetOperatorId,
      [],
      undefined
    );
    expect(resetExecutionStateSpy).not.toHaveBeenCalled();
    expect(resetStatusSpy).not.toHaveBeenCalled();
    expect(sendExecutionRequestSpy).not.toHaveBeenCalled();
  });

  // ---- constructor: websocket-event routing --------------------------------------------------

  it("routes region and worker-assignment websocket events to their dedicated streams", () => {
    const regionUpdates = observeRegions();
    const regionStates = observeRegionStates();

    emitRegions([]);
    emitWsEvent({ type: "RegionStateEvent", id: 7, state: "COMPLETED" });
    emitWsEvent({ type: "WorkerAssignmentUpdateEvent", operatorId: "opX", workerIds: ["w1", "w2"] });

    expect(regionUpdates).toEqual([{ type: "RegionUpdateEvent", regions: [] }]);
    expect(regionStates).toEqual([{ type: "RegionStateEvent", id: 7, state: "COMPLETED" }]);
    expect(service.getWorkerIds("opX")).toEqual(["w1", "w2"]);
  });

  it("reprojects the last regions through nested runtime IDs when the inspector changes", () => {
    const actions = TestBed.inject(WorkflowActionService);
    const rootPaths = { leafA: ["macro", "nested", "a"], leafB: ["macro", "nested", "b"] };
    let paths: Record<string, string[]> = rootPaths;
    let ids: Record<string, string> | undefined;
    actions.runtimeOperatorIDs = () => ids;
    vi.spyOn(actions, "getMacroExpansion").mockImplementation(() => ({
      content: actions.getWorkflowContent(),
      paths,
      ports: {},
    }));
    const updates = observeRegions();
    emitRegions([
      [1, ["source", "leafA", "leafB"]],
      [2, []],
    ]);
    const expectMembers = (members: string[]) =>
      expect(updates.at(-1)?.regions).toEqual([
        [1, members],
        [2, []],
      ]);
    const inspect = (mapping: typeof ids, projection: typeof paths) => {
      ids = mapping;
      paths = projection;
      TestBed.inject(WorkflowStatusService).refresh();
    };
    expectMembers(["source", "macro"]);
    inspect(undefined, rootPaths);
    expect(updates).toHaveLength(1);
    inspect({ localA: "leafA", localB: "leafB" }, { localA: ["nested", "a"], localB: ["nested", "b"] });
    expectMembers(["nested"]);
    inspect({ a: "leafA", b: "leafB" }, {});
    expectMembers(["a", "b"]);
    // An unverified revision must not inherit an old run's regions.
    inspect({}, {});
    expectMembers([]);
    inspect(undefined, rootPaths);
    expectMembers(["source", "macro"]);
  });

  it("redraws equal region projections when nested documents reuse local operator IDs", () => {
    const actions = TestBed.inject(WorkflowActionService);
    const status = TestBed.inject(WorkflowStatusService);
    const updates = observeRegions();
    emitRegions([[1, ["child"]]]);
    status.refresh();
    expect(updates).toHaveLength(1);

    actions.openWorkflowDraft(actions.getWorkflow());
    status.refresh();
    expect(updates).toHaveLength(2);
    expect(updates[1]).toEqual(updates[0]);
    status.refresh();
    expect(updates).toHaveLength(2);
  });

  it("replays the latest topology and each region's latest phase to a remounted canvas", () => {
    emitRegions([
      [1, ["a"]],
      [2, ["b"]],
    ]);
    emitWsEvent({ type: "RegionStateEvent", id: 1, state: "Running" });
    emitWsEvent({ type: "RegionStateEvent", id: 1, state: "Completed" });
    emitWsEvent({ type: "RegionStateEvent", id: 2, state: "ExecutingDependeePortsPhase" });
    expect(observeRegions()).toHaveLength(1);
    expect(observeRegionStates()).toEqual([
      { type: "RegionStateEvent", id: 1, state: "Completed" },
      { type: "RegionStateEvent", id: 2, state: "ExecutingDependeePortsPhase" },
    ]);
  });

  it("continues a terminal only when both real endpoints of its boundary link share the region", () => {
    const actions = TestBed.inject(WorkflowActionService);
    actions.runtimeBoundaryLinks = () => [
      {
        terminal: { direction: "inputs", portID: "rows" },
        links: [testLink("outside", "inside", "output-0", "input-0", "in")],
      },
      {
        terminal: { direction: "outputs", portID: "result" },
        links: [testLink("inside", "next", "output-0", "input-0", "out")],
      },
      { terminal: { direction: "inputs", portID: "unconnected" }, links: [] },
    ];
    const updates = observeRegions();
    emitRegions([
      [1, ["outside", "inside"]],
      [2, ["inside", "next"]],
      [3, ["inside"]],
      [4, ["outside"]],
      [5, []],
    ]);
    expect(updates.at(-1)?.terminals).toEqual({
      1: [{ direction: "inputs", portID: "rows" }],
      2: [{ direction: "outputs", portID: "result" }],
      3: [],
      4: [],
      5: [],
    });
  });

  it.each(["resetExecutionState", "resetExecutionAndWorkers"] as const)(
    "clears region topology and phases on %s",
    reset => {
      emitRegions([[1, ["old-operator"]]]);
      emitWsEvent({ type: "RegionStateEvent", id: 1, state: "Completed" });
      service[reset]();
      expect(observeRegions().at(-1)?.regions).toEqual([]);
      expect(observeRegionStates()).toEqual([]);
    }
  );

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

    expect(logicalPlanSpy).toHaveBeenCalledWith(
      service["workflowActionService"].getTexeraGraph(),
      undefined,
      [],
      undefined
    );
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

  it("can cancel a queued replay and resend the same request", fakeAsync(() => {
    const { send } = watchRun();
    const replay = { eid: 1, interaction: "step" };
    const settings = TestBed.inject(WorkflowActionService).getWorkflowSettings();
    service.sendExecutionRequest("old", {} as LogicalPlan, settings, false, replay);
    expect(service.cancelPendingReplay()).toBe(true);
    service.sendExecutionRequest("retry", {} as LogicalPlan, settings, false, replay);
    tick(FORM_DEBOUNCE_TIME_MS + 1);
    expect(send).toHaveBeenCalledTimes(1);
    expect(send).toHaveBeenCalledWith(
      "WorkflowExecuteRequest",
      expect.objectContaining({ executionName: "retry", replayFromExecution: replay })
    );
    expect(service.cancelPendingReplay()).toBe(false);
  }));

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

  it("preserves the previous run when a required warehouse is missing (#7817)", fakeAsync(() => {
    TestBed.inject(GuiConfigService).env.warehouseEnabled = true;
    try {
      TestBed.inject(WarehouseService).selectWarehouse(undefined);
      const run = watchRun();

      service.executeWorkflowWithEmailNotification("exec", false);
      tick(FORM_DEBOUNCE_TIME_MS + 1);
      flush();

      expect(run.send).not.toHaveBeenCalledWith("WorkflowExecuteRequest", expect.anything());
      expect(run.reset).not.toHaveBeenCalled();
      expect(run.resetStatus).not.toHaveBeenCalled();
      expect(run.error).toHaveBeenCalledWith("Create or select a warehouse before running.");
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
    const unavailableMessage = "The selected computing unit is unavailable. Select a running unit or create a new one.";

    const entryPoints: { name: string; run: () => void }[] = [
      {
        name: "executeWorkflowWithEmailNotification",
        run: () => service.executeWorkflowWithEmailNotification("e", false),
      },
      { name: "executeWorkflowWithReplay", run: () => service.executeWorkflowWithReplay(replayInfo) },
    ];

    for (const entryPoint of entryPoints) {
      const blocked = [
        [
          "Terminating",
          "The selected computing unit is shutting down. Wait for it to finish, then select or create another one.",
        ],
        ["Failed", unavailableMessage],
        ["Unknown", unavailableMessage],
      ] as const;
      for (const [status, message] of blocked) {
        it(`${entryPoint.name} refuses a ${status} unit and preserves the previous run`, fakeAsync(() => {
          selectUnitWithStatus(status);
          const run = watchRun();

          entryPoint.run();
          tick(FORM_DEBOUNCE_TIME_MS + 1);
          flush();

          expect(run.send).not.toHaveBeenCalledWith("WorkflowExecuteRequest", expect.anything());
          expect(run.reset).not.toHaveBeenCalled();
          expect(run.resetStatus).not.toHaveBeenCalled();
          expect(run.error).toHaveBeenCalledWith(message);
        }));
      }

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
        expect(errorSpy).toHaveBeenCalledWith(unavailableMessage);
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

  it("modifyOperatorLogic requires a paused state and sends the operator logic", async () => {
    (service as any).currentState = { state: ExecutionState.Running };
    await expect(service.modifyOperatorLogic("1")).rejects.toThrowError(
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
