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
import { of, Subject, throwError } from "rxjs";
import type { Mocked, MockInstance } from "vitest";
import { ResultRestoreService } from "./result-restore.service";
import { StoredResult, StoredResultService } from "./stored-result.service";
import { ALL_COLUMNS, WorkflowResultService } from "./workflow-result.service";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";

const TABLE: StoredResult = { operatorId: "table", portIndex: 0, outputMode: "SET_SNAPSHOT", rowCount: 25 };
// result-service records no row count for a visualization
const CHART: StoredResult = { operatorId: "chart", portIndex: 0, outputMode: "SINGLE_SNAPSHOT", rowCount: null };
const TABLE_STATS = { city: { distinct: 2 } };
const CHART_ROWS = [{ "html-content": "<p>chart</p>" }];
// one row of each stored result, with the stored result's row count
const TABLE_PAGE = { table: [{ city: "Irvine" }], schema: [], rowCount: 25 };
const CHART_PAGE = { table: CHART_ROWS, schema: [], rowCount: 1 };

// a page of the one row at rowNumber, counted from 1, with every column
const oneRow = (rowNumber: number) => ({
  pageIndex: rowNumber,
  pageSize: 1,
  columnOffset: 0,
  columnLimit: ALL_COLUMNS,
  columnSearch: "",
});

describe("ResultRestoreService", () => {
  let service: ResultRestoreService;
  let storedResultService: Mocked<StoredResultService>;
  let actionService: Mocked<WorkflowActionService>;
  let resultService: Mocked<WorkflowResultService>;
  let pushes: Subject<void>;
  let consoleError: MockInstance<typeof console.error>;

  beforeEach(() => {
    // Default arrangement: a saved workflow whose latest finished execution stored a table and a chart.
    storedResultService = {
      getLatestExecutionId: vi.fn(() => of(41)),
      getResults: vi.fn(() => of([TABLE, CHART])),
      getStatistics: vi.fn(() => of(TABLE_STATS)),
      getPage: vi.fn((_eid: number, operatorId: string) =>
        of(operatorId === TABLE.operatorId ? TABLE_PAGE : CHART_PAGE)
      ),
    } as unknown as Mocked<StoredResultService>;
    actionService = {
      getWorkflowMetadata: vi.fn(() => ({ wid: 42 })),
    } as unknown as Mocked<WorkflowActionService>;
    // A plain Subject, like the real one: subscribing does not emit, so it only cuts the restore
    // short when the computing unit actually pushes a result.
    pushes = new Subject<void>();
    resultService = {
      restoreResults: vi.fn(),
      getResultPushStream: vi.fn(() => pushes.asObservable()),
    } as unknown as Mocked<WorkflowResultService>;
    // A failure to apply what was read is logged, and a skipped restore logs nothing.
    consoleError = vi.spyOn(console, "error").mockImplementation(() => {});

    TestBed.configureTestingModule({
      providers: [
        ResultRestoreService,
        { provide: StoredResultService, useValue: storedResultService },
        { provide: WorkflowActionService, useValue: actionService },
        { provide: WorkflowResultService, useValue: resultService },
      ],
    });
    service = TestBed.inject(ResultRestoreService);
  });

  afterEach(() => consoleError.mockRestore());

  it("restores the latest finished execution's results as the computing unit's push carries them", () => {
    service.restoreLatestResults();

    expect(storedResultService.getLatestExecutionId).toHaveBeenCalledWith(42);
    expect(storedResultService.getResults).toHaveBeenCalledWith(41);
    expect(resultService.restoreResults).toHaveBeenCalledTimes(1);
    expect(resultService.restoreResults).toHaveBeenCalledWith(
      41,
      {
        table: { mode: { type: "PaginationMode" }, totalNumTuples: 25, dirtyPageIndices: [] },
        chart: { mode: { type: "SetSnapshotMode" }, table: CHART_ROWS },
      },
      { table: TABLE_STATS }
    );
  });

  it("reads a table's column statistics and its row count alone, leaving its rows to a view that pages it", () => {
    storedResultService.getResults.mockReturnValue(of([TABLE]));

    service.restoreLatestResults();

    expect(storedResultService.getStatistics).toHaveBeenCalledWith(41, "table", 0);
    expect(storedResultService.getPage).toHaveBeenCalledTimes(1);
    expect(storedResultService.getPage).toHaveBeenCalledWith(41, "table", 0, { ...oneRow(1), columnLimit: 0 });
  });

  // A killed run records no final count, so the one beside its result can be behind its table, or
  // missing when the run was killed before the first count was recorded.
  it("takes a table's row count off the stored table, not the count recorded beside it", () => {
    storedResultService.getResults.mockReturnValue(of([{ ...TABLE, rowCount: 3 }]));

    service.restoreLatestResults();

    expect(resultService.restoreResults.mock.calls[0][1]).toEqual({
      table: { mode: { type: "PaginationMode" }, totalNumTuples: 25, dirtyPageIndices: [] },
    });
  });

  it("reads a visualization's one row, and no statistics for it", () => {
    storedResultService.getResults.mockReturnValue(of([CHART]));

    service.restoreLatestResults();

    expect(storedResultService.getPage).toHaveBeenCalledTimes(1);
    expect(storedResultService.getPage).toHaveBeenCalledWith(41, "chart", 0, oneRow(1));
    expect(storedResultService.getStatistics).not.toHaveBeenCalled();
  });

  // A visualization can store a row for each of its inputs, and a view draws the last.
  it("reads the last row of a visualization that stored many, the one a view draws", () => {
    storedResultService.getResults.mockReturnValue(of([CHART]));
    const lastRow = [{ "html-content": "<p>last</p>" }];
    storedResultService.getPage
      .mockReturnValueOnce(of({ table: CHART_ROWS, schema: [], rowCount: 1001 }))
      .mockReturnValueOnce(of({ table: lastRow, schema: [], rowCount: 1001 }));

    service.restoreLatestResults();

    expect(storedResultService.getPage).toHaveBeenLastCalledWith(41, "chart", 0, oneRow(1001));
    expect(resultService.restoreResults.mock.calls[0][1]).toEqual({
      chart: { mode: { type: "SetSnapshotMode" }, table: lastRow },
    });
  });

  // Nothing tells whether such a result is a visualization, and result-service sends a
  // visualization whole only when its mode says so.
  it("leaves out a result with no recorded output mode, as one stored before modes were recorded", () => {
    storedResultService.getResults.mockReturnValue(
      of([TABLE, { operatorId: "legacy", portIndex: 0, outputMode: null, rowCount: null }])
    );

    service.restoreLatestResults();

    expect(storedResultService.getStatistics).toHaveBeenCalledTimes(1);
    expect(storedResultService.getPage.mock.calls.map(call => call[1])).toEqual(["table"]);
    expect(resultService.restoreResults.mock.calls[0][1]).toEqual({
      table: { mode: { type: "PaginationMode" }, totalNumTuples: 25, dirtyPageIndices: [] },
    });
  });

  it("reads only each operator's first output port, which is what a push is about", () => {
    storedResultService.getResults.mockReturnValue(of([TABLE, { ...TABLE, portIndex: 1, rowCount: 7 }]));

    service.restoreLatestResults();

    expect(storedResultService.getStatistics).toHaveBeenCalledTimes(1);
    expect(storedResultService.getStatistics).toHaveBeenCalledWith(41, "table", 0);
    expect(storedResultService.getPage).toHaveBeenCalledTimes(1);
    expect(resultService.restoreResults.mock.calls[0][1]).toEqual({
      table: { mode: { type: "PaginationMode" }, totalNumTuples: 25, dirtyPageIndices: [] },
    });
  });

  it("restores nothing when the execution stored no results", () => {
    storedResultService.getResults.mockReturnValue(of([]));

    service.restoreLatestResults();

    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("does nothing for a workflow never saved, whose wid is 0", () => {
    actionService.getWorkflowMetadata.mockReturnValue({ wid: 0 } as never);

    service.restoreLatestResults();

    expect(storedResultService.getLatestExecutionId).not.toHaveBeenCalled();
    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  // The restore is the workflow's: a view going away, as on a switch between the canvas and the
  // Form View, does not end it. A restore started again, as on reopening the workflow, does.
  it("drops a restore still reading when another starts", () => {
    const firstLatest = new Subject<number>();
    storedResultService.getLatestExecutionId.mockReturnValueOnce(firstLatest.asObservable());
    service.restoreLatestResults();

    service.restoreLatestResults();
    firstLatest.next(40);

    expect(resultService.restoreResults).toHaveBeenCalledTimes(1);
    expect(resultService.restoreResults.mock.calls[0][0]).toBe(41);
  });

  it("restores nothing when the workflow is no longer open once the reads are back", () => {
    const latest = new Subject<number>();
    storedResultService.getLatestExecutionId.mockReturnValue(latest.asObservable());
    service.restoreLatestResults();

    // leaving a workflow resets the metadata to the default workflow's, whose wid is 0
    actionService.getWorkflowMetadata.mockReturnValue({ wid: 0 } as never);
    latest.next(41);

    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("skips silently when the user has no finished execution of the workflow", () => {
    storedResultService.getLatestExecutionId.mockReturnValue(throwError(() => new Error("404")));

    service.restoreLatestResults();

    expect(storedResultService.getResults).not.toHaveBeenCalled();
    expect(resultService.restoreResults).not.toHaveBeenCalled();
    expect(consoleError).not.toHaveBeenCalled();
  });

  it("restores the other results, and skips silently, when reading one of them fails", () => {
    storedResultService.getStatistics.mockReturnValue(throwError(() => new Error("503")));

    service.restoreLatestResults();

    expect(resultService.restoreResults).toHaveBeenCalledWith(
      41,
      { chart: { mode: { type: "SetSnapshotMode" }, table: CHART_ROWS } },
      {}
    );
    expect(consoleError).not.toHaveBeenCalled();
  });

  it("restores nothing, and skips silently, when no result can be read", () => {
    storedResultService.getPage.mockReturnValue(throwError(() => new Error("503")));

    service.restoreLatestResults();

    expect(resultService.restoreResults).not.toHaveBeenCalled();
    expect(consoleError).not.toHaveBeenCalled();
  });

  it("drops the restore when the computing unit pushes a result while the reads are in flight", () => {
    storedResultService.getResults.mockImplementation(() => {
      pushes.next();
      return of([TABLE, CHART]);
    });

    service.restoreLatestResults();

    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("logs a failure to apply what it read instead of swallowing it as a skipped restore", () => {
    const failure = new Error("apply failed");
    resultService.restoreResults.mockImplementation(() => {
      throw failure;
    });

    service.restoreLatestResults();

    expect(consoleError).toHaveBeenCalledWith("Failed to restore results:", failure);
  });
});
