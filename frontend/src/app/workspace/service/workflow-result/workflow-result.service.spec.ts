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

import { TestBed } from "@angular/core/testing";
import { HttpErrorResponse } from "@angular/common/http";
import { HttpClientTestingModule, HttpTestingController } from "@angular/common/http/testing";
import {
  ALL_COLUMNS,
  OperatorPaginationResultService,
  OperatorResultService,
  ResultChange,
  ResultReadContext,
  WorkflowResultService,
} from "./workflow-result.service";
import { RESULT_API_BASE_URL, StoredResultPage, StoredResultService } from "./stored-result.service";
import { WorkflowWebsocketService } from "../workflow-websocket/workflow-websocket.service";
import { firstValueFrom, of, Subject, throwError } from "rxjs";
import { SchemaAttribute } from "../../types/workflow-compiling.interface";
import { WebDataUpdate, WebPaginationUpdate } from "../../types/execute-workflow.interface";
import { PaginatedResultEvent } from "../../types/workflow-websocket.interface";
import { commonTestProviders } from "../../../common/testing/test-utils";
import type { Mocked } from "vitest";

/**
 * Push a raw websocket event through the real WorkflowWebsocketService's response subject so the
 * WorkflowResultService's constructor subscriptions fire exactly as they would against a live socket.
 */
function pushWsEvent(ws: WorkflowWebsocketService, event: Record<string, unknown>): void {
  (ws as any).webSocketResponseSubject.next(event);
}

function paginationUpdate(totalNumTuples: number, dirtyPageIndices: number[] = []): WebPaginationUpdate {
  return { mode: { type: "PaginationMode" }, totalNumTuples, dirtyPageIndices };
}

function snapshotUpdate(table: ReadonlyArray<object>): WebDataUpdate {
  return { mode: { type: "SetSnapshotMode" }, table };
}

describe("WorkflowResultService", () => {
  let service: WorkflowResultService;

  beforeEach(() => {
    TestBed.configureTestingModule({
      imports: [HttpClientTestingModule],
      providers: [WorkflowResultService, ...commonTestProviders],
    });
    service = TestBed.inject(WorkflowResultService);
  });

  it("should be created", () => {
    expect(service).toBeTruthy();
  });

  it("clearResults() drops cached operator results", () => {
    (service as any).operatorResultServices.set("op1", {});
    (service as any).paginatedResultServices.set("op2", {});
    expect(service.hasAnyResult("op1")).toBe(true);
    expect(service.hasAnyResult("op2")).toBe(true);

    service.clearResults();

    expect(service.hasAnyResult("op1")).toBe(false);
    expect(service.hasAnyResult("op2")).toBe(false);
  });

  it("clearResults() resets table stats to empty for subscribers", () => {
    const pairs: [unknown, unknown][] = [];
    service.getResultTableStats().subscribe(p => pairs.push(p));
    (service as any).resultTableStats.next({ op1: {} });
    service.clearResults();
    expect(pairs[pairs.length - 1][1]).toEqual({});
  });

  it("clearResults() emits on the cleared stream so the UI tears down stale frames", () => {
    let clearedCount = 0;
    service.getResultClearedStream().subscribe(() => clearedCount++);
    service.clearResults();
    expect(clearedCount).toBe(1);
  });

  it("routes pagination updates to a paginated service and data updates to a result service", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    const updateEvents: Record<string, unknown>[] = [];
    // Sampled from INSIDE the subscriber so the emit point is pinned, not just the payload:
    // consumers (visualization-frame-content) read the operator's result service back out of this
    // service while handling the event, so routing must be finished before the stream fires.
    const routedAtEmit: boolean[] = [];
    service.getResultUpdateStream().subscribe(u => {
      updateEvents.push(u);
      routedAtEmit.push(service.hasResult("dataOp"), service.hasPaginatedResult("pagOp"));
    });

    const updates = { pagOp: paginationUpdate(42, [2]), dataOp: snapshotUpdate([{ a: 1 }]) };
    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates, tableStats: {} });

    expect(routedAtEmit).toEqual([true, true]);
    expect(service.hasPaginatedResult("pagOp")).toBe(true);
    expect(service.hasResult("pagOp")).toBe(false);
    expect(service.hasResult("dataOp")).toBe(true);
    expect(service.hasPaginatedResult("dataOp")).toBe(false);
    expect(service.hasAnyResult("pagOp")).toBe(true);
    expect(service.getPaginatedResultService("pagOp")!.getCurrentTotalNumTuples()).toBe(42);
    expect(service.getResultService("dataOp")!.getCurrentResultSnapshot()).toEqual([{ a: 1 }]);
    // the raw update record is republished verbatim on the result-update stream
    expect(updateEvents).toEqual([updates]);
  });

  describe("getPortPaginatedResultService", () => {
    it("gives the first port's service for port 0, and nothing for an operator without a table", () => {
      const ws = TestBed.inject(WorkflowWebsocketService);
      pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { pagOp: paginationUpdate(3) }, tableStats: {} });

      expect(service.getPortPaginatedResultService("pagOp", 0)).toBe(service.getPaginatedResultService("pagOp"));
      expect(service.getPortPaginatedResultService("noResult", 0)).toBeUndefined();
      expect(service.getPortPaginatedResultService("noResult", 1)).toBeUndefined();
    });

    it("makes one service for another port, kept until the results are cleared", () => {
      const ws = TestBed.inject(WorkflowWebsocketService);
      pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { pagOp: paginationUpdate(3) }, tableStats: {} });

      const second = service.getPortPaginatedResultService("pagOp", 1)!;

      expect(second.portIndex).toBe(1);
      expect(second.operatorID).toBe("pagOp");
      expect(second).not.toBe(service.getPaginatedResultService("pagOp"));
      expect(service.getPortPaginatedResultService("pagOp", 1)).toBe(second);

      service.clearResults();
      pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { pagOp: paginationUpdate(3) }, tableStats: {} });
      expect(service.getPortPaginatedResultService("pagOp", 1)).not.toBe(second);
    });
  });

  describe("paging", () => {
    let http: HttpTestingController;
    const pageUrl = (eid: number) => `${RESULT_API_BASE_URL}/executions/${eid}/operators/pagOp/pages`;
    const pushUpdate = (executionId: number) =>
      pushWsEvent(TestBed.inject(WorkflowWebsocketService), {
        type: "WebResultUpdateEvent",
        executionId,
        updates: { pagOp: paginationUpdate(3) },
        tableStats: {},
      });

    beforeEach(() => (http = TestBed.inject(HttpTestingController)));

    afterEach(() => http.verify());

    it("reads the pages of the execution the latest update names", () => {
      pushUpdate(7);
      const paginated = service.getPaginatedResultService("pagOp")!;
      paginated.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(7)).flush({ table: [], schema: [], rowCount: 3 });

      // a new run's updates name its execution, which the same service then reads
      pushUpdate(8);
      paginated.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(8)).flush({ table: [], schema: [], rowCount: 3 });
    });

    it("reads another output port of the same execution", () => {
      pushUpdate(7);

      service.getPortPaginatedResultService("pagOp", 1)!.selectPage(1, 10).subscribe();

      const request = http.expectOne(req => req.url === pageUrl(7));
      expect(request.request.params.get("port")).toBe("1");
      request.flush({ table: [], schema: [], rowCount: 0 });
    });

    it("reads nothing once the results are cleared", () => {
      pushUpdate(7);
      const paginated = service.getPaginatedResultService("pagOp")!;
      service.clearResults();

      const pages: PaginatedResultEvent[] = [];
      paginated.selectPage(1, 10).subscribe(page => pages.push(page));

      http.expectNone(() => true);
      expect(pages.map(page => page.table)).toEqual([[]]);
    });

    it("asks no more for a refused execution from any operator or port, until an update names another", () => {
      pushWsEvent(TestBed.inject(WorkflowWebsocketService), {
        type: "WebResultUpdateEvent",
        executionId: 7,
        updates: { pagOp: paginationUpdate(3), otherOp: paginationUpdate(3) },
        tableStats: {},
      });
      service.getPaginatedResultService("pagOp")!.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(7)).flush("refused", { status: 403, statusText: "Forbidden" });

      const otherPort = service.getPortPaginatedResultService("pagOp", 1)!;
      const otherOperator = service.getPaginatedResultService("otherOp")!;
      otherPort.selectPage(1, 10).subscribe();
      otherOperator.selectPage(1, 10).subscribe();

      http.expectNone(() => true);
      expect(otherPort.isReadRefused()).toBe(true);
      expect(otherOperator.isReadRefused()).toBe(true);

      pushUpdate(8);
      otherPort.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(8)).flush({ table: [], schema: [], rowCount: 0 });
    });

    // The service outlives the workspace, and the next user to open the execution may read it.
    it("forgets a refused execution once the results are cleared", () => {
      pushUpdate(7);
      service.getPaginatedResultService("pagOp")!.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(7)).flush("refused", { status: 403, statusText: "Forbidden" });

      service.clearResults();
      pushUpdate(7);
      service.getPaginatedResultService("pagOp")!.selectPage(1, 10).subscribe();

      http.expectOne(req => req.url === pageUrl(7)).flush({ table: [], schema: [], rowCount: 3 });
    });

    it("drops the row counts of the execution before when an update names another", () => {
      pushUpdate(7);
      const otherPort = service.getPortPaginatedResultService("pagOp", 1)!;
      otherPort.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(7)).flush({ table: [], schema: [], rowCount: 5 });
      const pushNoResult = (executionId: number) =>
        pushWsEvent(TestBed.inject(WorkflowWebsocketService), {
          type: "WebResultUpdateEvent",
          executionId,
          updates: {},
          tableStats: {},
        });

      // an update leaves out the results it does not change
      pushNoResult(7);
      expect(service.getPaginatedResultService("pagOp")!.getCurrentTotalNumTuples()).toBe(3);
      expect(otherPort.getCurrentTotalNumTuples()).toBe(5);

      // as a new run's first update, which names no result
      pushNoResult(8);
      expect(service.getPaginatedResultService("pagOp")!.getCurrentTotalNumTuples()).toBe(0);
      expect(otherPort.getCurrentTotalNumTuples()).toBe(0);
    });

    it("tells the tables to read again when an update names another execution", () => {
      const changes: ResultChange[] = [];
      service.getResultChangedStream().subscribe(change => changes.push(change));

      pushUpdate(7);
      pushUpdate(7);
      pushUpdate(8);

      expect(changes).toEqual([{}, {}]);
    });

    it("tells the tables showing an operator port when a read finds its result gone", () => {
      pushUpdate(7);
      const changes: ResultChange[] = [];
      service.getResultChangedStream().subscribe(change => changes.push(change));
      const paginated = service.getPaginatedResultService("pagOp")!;

      // as when row details are read after the results were deleted
      paginated.selectTuple(0, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(7)).flush("gone", { status: 404, statusText: "Not Found" });
      // the tables read it again, and find it gone still
      paginated.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(7)).flush("gone", { status: 404, statusText: "Not Found" });

      expect(changes).toEqual([{ operatorID: "pagOp", portIndex: 0 }]);
    });

    it("tells the tables to read again when an execution is first refused", () => {
      pushUpdate(7);
      const changes: ResultChange[] = [];
      service.getResultChangedStream().subscribe(change => changes.push(change));
      const paginated = service.getPaginatedResultService("pagOp")!;

      // a table's read and a row details read, both refused
      paginated.selectPage(1, 10).subscribe();
      paginated.selectTuple(0, 10).subscribe();
      http
        .match(req => req.url === pageUrl(7))
        .forEach(request => request.flush("refused", { status: 403, statusText: "Forbidden" }));

      expect(changes).toEqual([{}]);
    });
  });

  it("hasNonEmptyResult tells an empty result apart from one with rows", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    pushWsEvent(ws, {
      type: "WebResultUpdateEvent",
      updates: {
        emptyPag: paginationUpdate(0),
        fullPag: paginationUpdate(5),
        emptySnap: snapshotUpdate([]),
        fullSnap: snapshotUpdate([{ a: 1 }]),
      },
      tableStats: {},
    });

    // A service exists for the empty step (hasAnyResult), but it holds nothing.
    expect(service.hasAnyResult("emptyPag")).toBe(true);
    expect(service.hasNonEmptyResult("emptyPag")).toBe(false);
    expect(service.hasNonEmptyResult("fullPag")).toBe(true);
    expect(service.hasNonEmptyResult("emptySnap")).toBe(false);
    expect(service.hasNonEmptyResult("fullSnap")).toBe(true);
    expect(service.hasNonEmptyResult("never-ran")).toBe(false);
  });

  it("announces newly-created operators on the result-initiate stream", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    const initiated: string[] = [];
    service.getResultInitiateStream().subscribe(op => initiated.push(op));

    pushWsEvent(ws, {
      type: "WebResultUpdateEvent",
      updates: { pagOp: paginationUpdate(1), dataOp: snapshotUpdate([]) },
      tableStats: {},
    });

    expect(initiated).toEqual(["pagOp", "dataOp"]);
  });

  it("creates no result service for a cleared operator entry but still forwards the update record", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    const updateEvents: Record<string, unknown>[] = [];
    service.getResultUpdateStream().subscribe(u => updateEvents.push(u));
    const initiated: string[] = [];
    service.getResultInitiateStream().subscribe(op => initiated.push(op));

    // An undefined entry means the operator's result was cleared: it is neither a pagination
    // nor a data update, so no service of either kind may be created for it.
    const updates = { clearedOp: undefined };
    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates, tableStats: {} });

    expect(service.hasResult("clearedOp")).toBe(false);
    expect(service.hasPaginatedResult("clearedOp")).toBe(false);
    expect(service.hasAnyResult("clearedOp")).toBe(false);
    expect(initiated).toEqual([]);
    // the record itself is still republished verbatim so consumers can drop the stale frame
    expect(updateEvents.length).toBe(1);
    expect(updateEvents[0]).toBe(updates);
  });

  it("reuses the existing result service for a second data update and announces the operator only once", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    const initiated: string[] = [];
    service.getResultInitiateStream().subscribe(op => initiated.push(op));

    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { op: snapshotUpdate([{ a: 1 }]) }, tableStats: {} });
    const firstService = service.getResultService("op");
    expect(firstService).toBeDefined();

    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { op: snapshotUpdate([{ b: 2 }]) }, tableStats: {} });

    // the SAME instance is reused for the second update -- this identity check carries the whole
    // reuse claim on its own
    expect(service.getResultService("op")).toBe(firstService);
    // a plain shape check on the routed payload; SetSnapshotMode REPLACES the snapshot rather than
    // accumulating, so this value alone would also hold for a freshly-constructed service
    expect(service.getResultService("op")!.getCurrentResultSnapshot()).toEqual([{ b: 2 }]);
    // and the operator is announced only on first creation, not on every update
    expect(initiated).toEqual(["op"]);
  });

  it("reuses the existing paginated service for a second pagination update and announces it only once", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    const initiated: string[] = [];
    service.getResultInitiateStream().subscribe(op => initiated.push(op));

    // tableStats also names pagOp, so handleTableStatsUpdate reaches the same get-or-init path in
    // the same frame; neither that nor the second frame may re-announce the operator.
    pushWsEvent(ws, {
      type: "WebResultUpdateEvent",
      updates: { pagOp: paginationUpdate(3) },
      tableStats: { pagOp: { colA: { count: 1 } } },
    });
    const firstService = service.getPaginatedResultService("pagOp");
    expect(firstService).toBeDefined();

    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { pagOp: paginationUpdate(9) }, tableStats: {} });

    expect(service.getPaginatedResultService("pagOp")).toBe(firstService);
    expect(service.getPaginatedResultService("pagOp")!.getCurrentTotalNumTuples()).toBe(9);
    expect(initiated).toEqual(["pagOp"]);
  });

  it("feeds table stats to the matching paginated service and republishes the snapshot", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    const statsPairs: [unknown, unknown][] = [];
    service.getResultTableStats().subscribe(p => statsPairs.push(p));

    const tableStats = { pagOp: { colA: { count: 5 } } };
    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { pagOp: paginationUpdate(3) }, tableStats });

    expect(service.getPaginatedResultService("pagOp")!.getStats()).toEqual({ colA: { count: 5 } });
    expect(statsPairs[statsPairs.length - 1][1]).toEqual(tableStats);
  });

  it("switches an operator from data output to paginated output and clears the stale service", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { op: snapshotUpdate([{ a: 1 }]) }, tableStats: {} });
    expect(service.hasResult("op")).toBe(true);
    expect(service.hasPaginatedResult("op")).toBe(false);

    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { op: paginationUpdate(9) }, tableStats: {} });
    expect(service.hasPaginatedResult("op")).toBe(true);
    expect(service.hasResult("op")).toBe(false);

    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { op: snapshotUpdate([{ b: 2 }]) }, tableStats: {} });
    expect(service.hasResult("op")).toBe(true);
    expect(service.hasPaginatedResult("op")).toBe(false);
  });

  it("determineOutputTypes distinguishes binary from non-binary paginated output", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    pushWsEvent(ws, {
      type: "WebResultUpdateEvent",
      updates: { binOp: paginationUpdate(1), tblOp: paginationUpdate(1) },
      tableStats: {},
    });
    (service.getPaginatedResultService("binOp") as any).schema = [{ attributeName: "b", attributeType: "binary" }];
    (service.getPaginatedResultService("tblOp") as any).schema = [{ attributeName: "s", attributeType: "string" }];

    expect(service.determineOutputTypes("binOp")).toEqual({
      hasAnyResult: true,
      isTableOutput: true,
      containsBinaryData: true,
      isVisualizationOutput: false,
    });
    expect(service.determineOutputTypes("tblOp")).toEqual({
      hasAnyResult: true,
      isTableOutput: true,
      containsBinaryData: false,
      isVisualizationOutput: false,
    });
  });

  it("determineOutputTypes marks a data-only operator as visualization output", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { vizOp: snapshotUpdate([{ a: 1 }]) }, tableStats: {} });

    expect(service.determineOutputTypes("vizOp")).toEqual({
      hasAnyResult: true,
      isTableOutput: false,
      containsBinaryData: false,
      isVisualizationOutput: true,
    });
  });

  it("determineOutputTypes returns all-false for an operator with no results", () => {
    expect(service.determineOutputTypes("missing")).toEqual({
      hasAnyResult: false,
      isTableOutput: false,
      containsBinaryData: false,
      isVisualizationOutput: false,
    });
  });

  it("determineOutputExtension short-circuits the 'data' extension", () => {
    expect(service.determineOutputExtension("anything", "data")).toBe("data");
  });

  it("determineOutputExtension returns html for visualization output", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { vizOp: snapshotUpdate([{ a: 1 }]) }, tableStats: {} });
    expect(service.determineOutputExtension("vizOp", "csv")).toBe("html");
  });

  it("determineOutputExtension keeps csv for table output and passes other extensions through", () => {
    const ws = TestBed.inject(WorkflowWebsocketService);
    pushWsEvent(ws, { type: "WebResultUpdateEvent", updates: { tblOp: paginationUpdate(1) }, tableStats: {} });

    expect(service.determineOutputExtension("tblOp", "csv")).toBe("csv");
    expect(service.determineOutputExtension("tblOp", "json")).toBe("json");
    // no result at all -> the (defaulted) extension is returned unchanged
    expect(service.determineOutputExtension("missing")).toBe("csv");
  });

  describe("restored results", () => {
    let ws: WorkflowWebsocketService;
    let http: HttpTestingController;
    const pageUrl = (eid: number, operatorId: string) =>
      `${RESULT_API_BASE_URL}/executions/${eid}/operators/${operatorId}/pages`;
    const push = (executionId: number, updates: Record<string, unknown>) =>
      pushWsEvent(ws, { type: "WebResultUpdateEvent", executionId, updates, tableStats: {} });

    beforeEach(() => {
      ws = TestBed.inject(WorkflowWebsocketService);
      http = TestBed.inject(HttpTestingController);
    });

    afterEach(() => http.verify());

    it("shows them as a push would, and pages their tables from the restored execution", () => {
      const updateEvents: Record<string, unknown>[] = [];
      service.getResultUpdateStream().subscribe(u => updateEvents.push(u));
      const updates = { tblOp: paginationUpdate(30), vizOp: snapshotUpdate([{ a: 1 }]) };

      service.restoreResults(41, updates, { tblOp: { a: { min: 1 } } });

      expect(updateEvents).toEqual([updates]);
      expect(service.hasRestoredResults()).toBe(true);
      expect(service.getResultService("vizOp")!.getCurrentResultSnapshot()).toEqual([{ a: 1 }]);
      const table = service.getPaginatedResultService("tblOp")!;
      expect(table.getCurrentTotalNumTuples()).toBe(30);
      expect(table.getStats()).toEqual({ a: { min: 1 } });

      const pages: PaginatedResultEvent[] = [];
      table.selectPage(2, 10).subscribe(page => pages.push(page));
      const request = http.expectOne(req => req.url === pageUrl(41, "tblOp"));
      expect(request.request.params.get("pageIndex")).toBe("2");
      request.flush({ table: [{ a: 1 }], schema: [{ attributeName: "a", attributeType: "integer" }], rowCount: 30 });

      expect(pages.map(page => page.table)).toEqual([[{ a: 1 }]]);
    });

    it("pages a restored table's other output ports from the restored execution too", () => {
      service.restoreResults(41, { tblOp: paginationUpdate(30) }, {});

      service.getPortPaginatedResultService("tblOp", 1)!.selectPage(1, 10).subscribe();

      const request = http.expectOne(req => req.url === pageUrl(41, "tblOp"));
      expect(request.request.params.get("port")).toBe("1");
      request.flush({ table: [], schema: [], rowCount: 0 });
    });

    it("tells the tables shown to read again, as no page of a restored result is marked changed", () => {
      const changes: ResultChange[] = [];
      service.getResultChangedStream().subscribe(change => changes.push(change));

      service.restoreResults(41, { tblOp: paginationUpdate(30) }, {});

      expect(changes).toEqual([{}]);
    });

    it("replaces them all with the first result the computing unit pushes, paged from its execution", () => {
      service.restoreResults(41, { tblOp: paginationUpdate(30), vizOp: snapshotUpdate([{ a: 1 }]) }, {});

      push(42, { tblOp: paginationUpdate(3) });

      expect(service.hasRestoredResults()).toBe(false);
      // the chart was another execution's, and this push says nothing about it
      expect(service.hasAnyResult("vizOp")).toBe(false);
      const table = service.getPaginatedResultService("tblOp")!;
      expect(table.getCurrentTotalNumTuples()).toBe(3);
      table.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(42, "tblOp")).flush({ table: [], schema: [], rowCount: 3 });
    });

    // as on reopening a workflow whose computing unit still holds the run restored
    it("keeps them through a first push of the restored execution, as results it pushed", () => {
      service.restoreResults(41, { tblOp: paginationUpdate(30), vizOp: snapshotUpdate([{ a: 1 }]) }, {});
      const table = service.getPaginatedResultService("tblOp");
      let clears = 0;
      service.getResultClearedStream().subscribe(() => clears++);

      push(41, { tblOp: paginationUpdate(30) });

      expect(clears).toBe(0);
      expect(service.hasRestoredResults()).toBe(false);
      expect(service.hasAnyResult("vizOp")).toBe(true);
      expect(service.getPaginatedResultService("tblOp")).toBe(table);
    });

    // A table shown goes on paging the service it read from before the push, and a page it asked
    // of the restored execution can be back only after the push.
    it("has the tables shown read again on the first push, and reads a restored page back late for the pushed execution", () => {
      service.restoreResults(41, { tblOp: paginationUpdate(30) }, {});
      const changes: ResultChange[] = [];
      service.getResultChangedStream().subscribe(change => changes.push(change));
      const pages: PaginatedResultEvent[] = [];
      service
        .getPaginatedResultService("tblOp")!
        .selectPage(1, 10)
        .subscribe(page => pages.push(page));
      const restoredRead = http.expectOne(req => req.url === pageUrl(41, "tblOp"));

      push(42, { tblOp: paginationUpdate(3) });
      restoredRead.flush({ table: [{ a: "restored" }], schema: [], rowCount: 30 });
      http
        .expectOne(req => req.url === pageUrl(42, "tblOp"))
        .flush({ table: [{ a: "pushed" }], schema: [], rowCount: 3 });

      expect(changes).toEqual([{}]);
      expect(pages.map(page => page.table)).toEqual([[{ a: "pushed" }]]);
    });

    it("keeps them through a push that carries no result, and reads them still", () => {
      service.restoreResults(41, { tblOp: paginationUpdate(30) }, {});

      push(42, {});

      expect(service.hasRestoredResults()).toBe(true);
      const table = service.getPaginatedResultService("tblOp")!;
      expect(table.getCurrentTotalNumTuples()).toBe(30);
      table.selectPage(1, 10).subscribe();
      http.expectOne(req => req.url === pageUrl(41, "tblOp")).flush({ table: [], schema: [], rowCount: 30 });
    });

    it("does not restore over results the computing unit has already pushed", () => {
      push(42, { tblOp: paginationUpdate(3) });

      service.restoreResults(41, { tblOp: paginationUpdate(30), vizOp: snapshotUpdate([{ a: 1 }]) }, {});

      expect(service.hasRestoredResults()).toBe(false);
      expect(service.hasAnyResult("vizOp")).toBe(false);
      expect(service.getPaginatedResultService("tblOp")!.getCurrentTotalNumTuples()).toBe(3);
    });

    it("restores again once the results are cleared, as when another workflow opens", () => {
      push(42, { tblOp: paginationUpdate(3) });
      service.clearResults();

      service.restoreResults(41, { tblOp: paginationUpdate(30) }, {});

      expect(service.hasRestoredResults()).toBe(true);
      expect(service.getPaginatedResultService("tblOp")!.getCurrentTotalNumTuples()).toBe(30);
    });

    it("announces each push that carries a result, so a restore still loading can stop", () => {
      let pushes = 0;
      service.getResultPushStream().subscribe(() => pushes++);

      push(42, {});
      push(42, { tblOp: paginationUpdate(3) });

      expect(pushes).toBe(1);
    });
  });
});

describe("OperatorPaginationResultService", () => {
  let service: OperatorPaginationResultService;
  let storedResultService: Mocked<StoredResultService>;
  // the execution the latest pushed update named
  let executionId: number | undefined;
  // an execution result-service refused this user, which the workflow's paging services share
  let refusedExecutionId: number | undefined;
  let context: ResultReadContext;

  const storedPage = (rowCount: number): StoredResultPage => ({
    table: [{ id: 7 }],
    schema: [{ attributeName: "id", attributeType: "integer" }],
    rowCount,
  });

  beforeEach(() => {
    storedResultService = { getPage: vi.fn() } as unknown as Mocked<StoredResultService>;
    storedResultService.getPage.mockReturnValue(of(storedPage(1)));
    executionId = 41;
    refusedExecutionId = undefined;
    context = {
      executionId: () => executionId,
      refusedExecutionId: () => refusedExecutionId,
      refuse: refused => (refusedExecutionId = refused),
      resultGone: vi.fn(),
    };

    service = new OperatorPaginationResultService("testOperator", storedResultService, context);
  });

  describe("getSchema", () => {
    it("should return the current schema", () => {
      const testSchema: SchemaAttribute[] = [
        { attributeName: "id", attributeType: "integer" },
        { attributeName: "name", attributeType: "string" },
      ];
      service["schema"] = testSchema;

      expect(service.getSchema()).toEqual(testSchema);
    });
  });

  describe("selectTuple", () => {
    it("should return the correct tuple and schema", async () => {
      const testSchema: SchemaAttribute[] = [
        { attributeName: "id", attributeType: "integer" },
        { attributeName: "name", attributeType: "string" },
      ];
      service["schema"] = testSchema;

      const testTable = [
        { id: 1, name: "Alice" },
        { id: 2, name: "Bob" },
        { id: 3, name: "Charlie" },
      ];

      vi.spyOn(service, "selectPage").mockReturnValue(
        of({
          requestID: "test",
          operatorID: "testOperator",
          pageIndex: 1,
          table: testTable,
          schema: testSchema,
          portIndex: 0,
          totalTuples: testTable.length,
        })
      );

      const result = await firstValueFrom(service.selectTuple(1, 3));
      expect(result.tuple).toEqual({ id: 2, name: "Bob" });
      expect(result.schema).toEqual(testSchema);
    });

    it("should handle out-of-bounds tuple index", async () => {
      const testSchema: SchemaAttribute[] = [
        { attributeName: "id", attributeType: "integer" },
        { attributeName: "name", attributeType: "string" },
      ];
      service["schema"] = testSchema;

      const testTable = [
        { id: 1, name: "Alice" },
        { id: 2, name: "Bob" },
      ];

      vi.spyOn(service, "selectPage").mockReturnValue(
        of({
          requestID: "test",
          operatorID: "testOperator",
          pageIndex: 1,
          table: testTable,
          schema: testSchema,
          portIndex: 0,
          totalTuples: testTable.length,
        })
      );

      const result = await firstValueFrom(service.selectTuple(2, 3));
      expect(result.tuple).toBeUndefined();
      expect(result.schema).toEqual(testSchema);
    });
  });

  describe("selectPage", () => {
    it("returns the cached page without contacting the server", () => {
      const cachedPage = [{ id: 1 }, { id: 2 }];
      (service as any).resultCache.set(2, cachedPage);
      service["schema"] = [{ attributeName: "id", attributeType: "integer" }];

      let result: PaginatedResultEvent | undefined;
      service.selectPage(2, 10).subscribe(e => (result = e));

      expect(storedResultService.getPage).not.toHaveBeenCalled();
      expect(result).toEqual({
        requestID: "",
        operatorID: "testOperator",
        pageIndex: 2,
        table: cachedPage,
        schema: [{ attributeName: "id", attributeType: "integer" }],
        portIndex: 0,
        totalTuples: 0,
      });
      expect(service.getCurrentPageIndex()).toBe(2);
    });

    it("reads the page from result-service, of the execution the latest update named", () => {
      const received: PaginatedResultEvent[] = [];
      service.selectPage(3, 10).subscribe(e => received.push(e));

      expect(storedResultService.getPage).toHaveBeenCalledWith(41, "testOperator", 0, {
        pageIndex: 3,
        pageSize: 10,
        columnOffset: 0,
        columnLimit: ALL_COLUMNS,
        columnSearch: "",
      });
      expect(service.getCurrentPageIndex()).toBe(3);
      expect(received).toEqual([
        {
          requestID: "",
          operatorID: "testOperator",
          pageIndex: 3,
          table: [{ id: 7 }],
          schema: [{ attributeName: "id", attributeType: "integer" }],
          portIndex: 0,
          totalTuples: 1,
        },
      ]);
      // the schema is refreshed from the page
      expect(service.getSchema()).toEqual([{ attributeName: "id", attributeType: "integer" }]);
    });

    it("reads the execution named when it reads, not when the service was made", () => {
      executionId = 42;

      service.selectPage(1, 10).subscribe();

      expect(storedResultService.getPage).toHaveBeenCalledWith(42, "testOperator", 0, expect.anything());
    });

    it("reads nothing while no update names an execution", () => {
      executionId = undefined;
      const received: PaginatedResultEvent[] = [];

      service.selectPage(1, 10).subscribe(e => received.push(e));

      expect(storedResultService.getPage).not.toHaveBeenCalled();
      expect(received.map(e => e.table)).toEqual([[]]);
    });

    it("leaves the first port's row count to the pushed updates", () => {
      service.handleResultUpdate({ mode: { type: "PaginationMode" }, totalNumTuples: 55, dirtyPageIndices: [] });
      storedResultService.getPage.mockReturnValue(of(storedPage(60)));

      service.selectPage(1, 10).subscribe();

      expect(service.getCurrentTotalNumTuples()).toBe(55);
    });

    it("asks for every column within the server's Int when no column limit is given", () => {
      service.selectPage(3, 10).subscribe();

      expect(storedResultService.getPage).toHaveBeenCalledWith(
        41,
        "testOperator",
        0,
        expect.objectContaining({ columnLimit: ALL_COLUMNS })
      );
    });

    it("bypasses the frontend cache when column filters are set", () => {
      (service as any).resultCache.set(2, [{ id: 1 }]);
      service.selectPage(2, 10, 5).subscribe();

      expect(storedResultService.getPage).toHaveBeenCalledWith(
        41,
        "testOperator",
        0,
        expect.objectContaining({ pageIndex: 2, columnOffset: 5 })
      );
    });
  });

  describe("when a page read fails", () => {
    const failWith = (status: number) =>
      storedResultService.getPage.mockReturnValue(throwError(() => new HttpErrorResponse({ status })));

    beforeEach(() => {
      service.handleResultUpdate({ mode: { type: "PaginationMode" }, totalNumTuples: 55, dirtyPageIndices: [] });
      service["schema"] = [{ attributeName: "id", attributeType: "integer" }];
    });

    // as when a new run on the same computing unit deleted the previous run's results
    it("empties the result once its execution's results are gone", () => {
      failWith(404);
      const received: PaginatedResultEvent[] = [];

      service.selectPage(2, 10).subscribe(e => received.push(e));

      expect(received).toEqual([
        {
          requestID: "",
          operatorID: "testOperator",
          pageIndex: 2,
          table: [],
          schema: [],
          portIndex: 0,
          totalTuples: 0,
        },
      ]);
      expect(service.getCurrentTotalNumTuples()).toBe(0);
      expect(service.getSchema()).toEqual([]);
      expect(service.isReadRefused()).toBe(false);
      // so the tables showing it read it again, not only the one that asked
      expect(context.resultGone).toHaveBeenCalledTimes(1);
      expect(context.resultGone).toHaveBeenCalledWith("testOperator", 0);
    });

    it("tells the tables once, as the result goes from shown to gone, so their reads end there", () => {
      failWith(404);

      service.selectPage(2, 10).subscribe();
      service.selectPage(2, 10).subscribe();

      expect(storedResultService.getPage).toHaveBeenCalledTimes(2);
      expect(context.resultGone).toHaveBeenCalledTimes(1);
    });

    // as when another user started the execution on a computing unit this user cannot use
    it("asks no more for an execution result-service refused, until an update names another", () => {
      failWith(403);
      const received: PaginatedResultEvent[] = [];

      service.selectPage(2, 10).subscribe(e => received.push(e));
      service.peekFirstRows(5).subscribe(e => received.push(e));

      expect(received.map(e => [e.pageIndex, e.table, e.totalTuples])).toEqual([
        [2, [], 55],
        [1, [], 55],
      ]);
      expect(service.isReadRefused()).toBe(true);
      expect(service.getSchema()).toEqual([{ attributeName: "id", attributeType: "integer" }]);
      // the refusal is the execution's, kept where the workflow's other paging services see it
      expect(refusedExecutionId).toBe(41);

      executionId = 42;
      expect(service.isReadRefused()).toBe(false);
      service.selectPage(2, 10).subscribe();

      expect(storedResultService.getPage.mock.calls.map(call => call[0])).toEqual([41, 42]);
    });

    // as when a table reads a new run's result just before the run stores it
    it("reads again a 404 that an update for the result came during", () => {
      const reply = new Subject<StoredResultPage>();
      storedResultService.getPage.mockReturnValueOnce(reply);
      service.selectPage(1, 10).subscribe();
      service.handleResultUpdate({ mode: { type: "PaginationMode" }, totalNumTuples: 60, dirtyPageIndices: [1] });

      reply.error(new HttpErrorResponse({ status: 404 }));

      expect(storedResultService.getPage).toHaveBeenCalledTimes(2);
      expect(service.getCurrentTotalNumTuples()).toBe(60);
      expect(context.resultGone).not.toHaveBeenCalled();
    });

    it("gives an empty page but keeps the row count and schema on any other failure, and reads again", () => {
      failWith(500);
      const received: PaginatedResultEvent[] = [];

      service.selectPage(2, 10).subscribe(e => received.push(e));
      service.selectPage(2, 10).subscribe(e => received.push(e));

      expect(received.map(e => [e.table, e.totalTuples])).toEqual([
        [[], 55],
        [[], 55],
      ]);
      expect(service.getCurrentTotalNumTuples()).toBe(55);
      expect(service.getSchema()).toEqual([{ attributeName: "id", attributeType: "integer" }]);
      expect(storedResultService.getPage).toHaveBeenCalledTimes(2);
      expect(service.isReadRefused()).toBe(false);
    });
  });

  // A read for row details or a report can come back after a new run's update named its execution.
  describe("when an update names another execution while a page is read", () => {
    let reply: Subject<StoredResultPage>;

    beforeEach(() => {
      reply = new Subject<StoredResultPage>();
      storedResultService.getPage.mockReturnValueOnce(reply);
      service.handleResultUpdate({ mode: { type: "PaginationMode" }, totalNumTuples: 55, dirtyPageIndices: [] });
      service["schema"] = [{ attributeName: "name", attributeType: "string" }];
    });

    it("reads the page of the execution named now, not the one that comes back", () => {
      const received: PaginatedResultEvent[] = [];
      service.selectPage(1, 10).subscribe(e => received.push(e));
      executionId = 42;

      reply.next({ table: [{ id: 1 }], schema: [{ attributeName: "old", attributeType: "string" }], rowCount: 9 });

      expect(storedResultService.getPage.mock.calls.map(call => call[0])).toEqual([41, 42]);
      expect(received.map(e => e.table)).toEqual([[{ id: 7 }]]);
      expect(service.getSchema()).toEqual([{ attributeName: "id", attributeType: "integer" }]);
    });

    it("leaves the result alone when the failure that comes back was the execution before's", () => {
      service.selectPage(1, 10).subscribe();
      executionId = 42;

      reply.error(new HttpErrorResponse({ status: 404 }));

      expect(storedResultService.getPage.mock.calls.map(call => call[0])).toEqual([41, 42]);
      expect(service.getCurrentTotalNumTuples()).toBe(55);
      expect(context.resultGone).not.toHaveBeenCalled();
    });
  });

  describe("peekFirstRows", () => {
    // A hover preview asks for the first rows while the result table may be on any page; the
    // table's page and cache must come through untouched.
    it("fetches the first rows without moving the table's page or reading its cache", () => {
      (service as any).currentPageIndex = 4;
      (service as any).resultCache.set(1, [{ id: "cached" }]);
      const received: PaginatedResultEvent[] = [];

      service.peekFirstRows(5).subscribe(e => received.push(e));

      expect(storedResultService.getPage).toHaveBeenCalledWith(41, "testOperator", 0, {
        pageIndex: 1,
        pageSize: 5,
        columnOffset: 0,
        // within the server's Int, which a larger number fails to parse as
        columnLimit: 2147483647,
        columnSearch: "",
      });
      expect(received.map(e => e.table)).toEqual([[{ id: 7 }]]);
      expect(service.getCurrentPageIndex()).toBe(4);
      expect((service as any).resultCache.get(1)).toEqual([{ id: "cached" }]);
    });
  });

  describe("handleResultUpdate", () => {
    it("records the total tuple count and evicts only the dirty pages", () => {
      (service as any).resultCache.set(1, [{ id: 1 }]);
      (service as any).resultCache.set(2, [{ id: 2 }]);

      service.handleResultUpdate({ mode: { type: "PaginationMode" }, totalNumTuples: 55, dirtyPageIndices: [2] });

      expect(service.getCurrentTotalNumTuples()).toBe(55);
      expect((service as any).resultCache.has(1)).toBe(true);
      expect((service as any).resultCache.has(2)).toBe(false);
    });
  });

  describe("handleStatsUpdate", () => {
    it("replaces the current stats on each update", () => {
      const first = { colA: { count: 1 } };
      const second = { colA: { count: 2 } };

      expect(service.getStats()).toEqual({});

      service.handleStatsUpdate(first);
      expect(service.getStats()).toEqual(first);

      service.handleStatsUpdate(second);
      expect(service.getStats()).toEqual(second);
    });
  });

  describe("reset", () => {
    it("clears caches, page index and tuple total", () => {
      (service as any).resultCache.set(1, [{ id: 1 }]);
      (service as any).currentPageIndex = 5;
      (service as any).currentTotalNumTuples = 99;

      service.reset();

      expect((service as any).resultCache.size).toBe(0);
      expect(service.getCurrentPageIndex()).toBe(1);
      expect(service.getCurrentTotalNumTuples()).toBe(0);
    });
  });

  describe("for an output port past the first", () => {
    let secondPort: OperatorPaginationResultService;

    beforeEach(() => {
      secondPort = new OperatorPaginationResultService("testOperator", storedResultService, context, 1);
    });

    it("reads its own port, as the first port's service reads port 0", () => {
      secondPort.selectPage(1, 10).subscribe();
      secondPort.peekFirstRows(5).subscribe();
      service.selectPage(1, 10).subscribe();

      expect(storedResultService.getPage.mock.calls.map(call => call[2])).toEqual([1, 1, 0]);
    });

    it("takes its row count from each page it reads, as no live update reports on it", () => {
      storedResultService.getPage.mockReturnValue(of(storedPage(37)));

      secondPort.selectPage(1, 10).subscribe();

      expect(secondPort.getCurrentTotalNumTuples()).toBe(37);
      expect(secondPort.getSchema()).toEqual([{ attributeName: "id", attributeType: "integer" }]);
      // the first port's service did not read, so the page changes nothing there
      expect(service.getCurrentTotalNumTuples()).toBe(0);
      expect(service.getSchema()).toEqual([]);
    });

    it("asks the server again for a page it has read, so the page is never stale", () => {
      (secondPort as any).resultCache.set(1, [{ id: 0 }]);

      secondPort.selectPage(1, 10).subscribe();

      expect(storedResultService.getPage).toHaveBeenCalledTimes(1);
    });
  });
});

describe("OperatorResultService", () => {
  it("exposes the latest snapshot and clears it on reset", () => {
    const resultService = new OperatorResultService("op");
    expect(resultService.getCurrentResultSnapshot()).toBeUndefined();

    const table = [{ a: 1 }];
    resultService.handleResultUpdate({ mode: { type: "SetSnapshotMode" }, table });
    expect(resultService.getCurrentResultSnapshot()).toEqual(table);

    resultService.reset();
    expect(resultService.getCurrentResultSnapshot()).toBeUndefined();
  });

  it("ignores delta-mode updates and keeps the last snapshot", () => {
    const resultService = new OperatorResultService("op");
    resultService.handleResultUpdate({ mode: { type: "SetSnapshotMode" }, table: [{ a: 1 }] });
    resultService.handleResultUpdate({ mode: { type: "SetDeltaMode" }, table: [{ b: 2 }] });
    expect(resultService.getCurrentResultSnapshot()).toEqual([{ a: 1 }]);
  });
});
