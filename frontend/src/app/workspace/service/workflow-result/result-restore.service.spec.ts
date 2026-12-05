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
import type { Mocked } from "vitest";
import { ResultRestoreService, VISUALIZATION_PAGE_SIZE } from "./result-restore.service";
import { StoredResult, StoredResultService } from "./stored-result.service";
import { ALL_COLUMNS, WorkflowResultService } from "./workflow-result.service";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";

const TABLE: StoredResult = { operatorId: "table", portIndex: 0, outputMode: "SET_SNAPSHOT", rowCount: 25 };
const CHART: StoredResult = { operatorId: "chart", portIndex: 0, outputMode: "SINGLE_SNAPSHOT", rowCount: null };
const TABLE_STATS = { city: { distinct: 2 } };
const CHART_ROWS = [{ "html-content": "<p>chart</p>" }];

describe("ResultRestoreService", () => {
  let service: ResultRestoreService;
  let storedResultService: Mocked<StoredResultService>;
  let actionService: Mocked<WorkflowActionService>;
  let resultService: Mocked<WorkflowResultService>;
  let pushes: Subject<void>;

  beforeEach(() => {
    // Default arrangement: a saved workflow whose latest finished execution stored a table and a chart.
    storedResultService = {
      getLatestExecutionId: vi.fn(() => of(41)),
      getResults: vi.fn(() => of([TABLE, CHART])),
      getStatistics: vi.fn(() => of(TABLE_STATS)),
      getPage: vi.fn(() => of({ table: CHART_ROWS, schema: [], rowCount: 1 })),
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

  it("restores the latest finished execution's results as the computing unit's push carries them", () => {
    service.restoreLatestResults().subscribe();

    expect(storedResultService.getLatestExecutionId).toHaveBeenCalledWith(42);
    expect(storedResultService.getResults).toHaveBeenCalledWith(41);
    expect(resultService.restoreResults).toHaveBeenCalledTimes(1);
    expect(resultService.restoreResults).toHaveBeenCalledWith(
      { executionId: 41, storedResultService },
      {
        table: { mode: { type: "PaginationMode" }, totalNumTuples: 25, dirtyPageIndices: [] },
        chart: { mode: { type: "SetSnapshotMode" }, table: CHART_ROWS },
      },
      { table: TABLE_STATS }
    );
  });

  it("reads a table's column statistics but none of its rows, which a view pages when it shows them", () => {
    storedResultService.getResults.mockReturnValue(of([TABLE]));

    service.restoreLatestResults().subscribe();

    expect(storedResultService.getStatistics).toHaveBeenCalledWith(41, "table", 0);
    expect(storedResultService.getPage).not.toHaveBeenCalled();
  });

  it("reads a visualization whole, and no statistics for it", () => {
    storedResultService.getResults.mockReturnValue(of([CHART]));

    service.restoreLatestResults().subscribe();

    expect(storedResultService.getPage).toHaveBeenCalledWith(41, "chart", 0, {
      pageIndex: 1,
      pageSize: VISUALIZATION_PAGE_SIZE,
      columnOffset: 0,
      columnLimit: ALL_COLUMNS,
      columnSearch: "",
    });
    expect(storedResultService.getStatistics).not.toHaveBeenCalled();
  });

  // As result-service itself does: a result with no recorded output mode is not a visualization.
  it("restores a result with no recorded output mode or row count as a table of no rows yet", () => {
    storedResultService.getResults.mockReturnValue(of([{ ...TABLE, outputMode: null, rowCount: null }]));

    service.restoreLatestResults().subscribe();

    expect(resultService.restoreResults).toHaveBeenCalledWith(
      expect.anything(),
      { table: { mode: { type: "PaginationMode" }, totalNumTuples: 0, dirtyPageIndices: [] } },
      { table: TABLE_STATS }
    );
  });

  it("reads only each operator's first output port, which is what a push is about", () => {
    storedResultService.getResults.mockReturnValue(of([TABLE, { ...TABLE, portIndex: 1, rowCount: 7 }]));

    service.restoreLatestResults().subscribe();

    expect(storedResultService.getStatistics).toHaveBeenCalledTimes(1);
    expect(storedResultService.getStatistics).toHaveBeenCalledWith(41, "table", 0);
    expect(resultService.restoreResults.mock.calls[0][1]).toEqual({
      table: { mode: { type: "PaginationMode" }, totalNumTuples: 25, dirtyPageIndices: [] },
    });
  });

  it("restores nothing when the execution stored no results", () => {
    storedResultService.getResults.mockReturnValue(of([]));

    service.restoreLatestResults().subscribe();

    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("does nothing for an unsaved workflow (no wid)", () => {
    actionService.getWorkflowMetadata.mockReturnValue({ wid: undefined } as never);

    service.restoreLatestResults().subscribe();

    expect(storedResultService.getLatestExecutionId).not.toHaveBeenCalled();
    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("is cold: reads nothing until subscribed", () => {
    const pending = service.restoreLatestResults();

    expect(actionService.getWorkflowMetadata).not.toHaveBeenCalled();
    expect(storedResultService.getLatestExecutionId).not.toHaveBeenCalled();

    pending.subscribe();

    expect(storedResultService.getLatestExecutionId).toHaveBeenCalledWith(42);
  });

  // The error paths are pinned via an explicit { error, complete } observer. RxJS 7 reports an
  // unhandled error asynchronously instead of rethrowing from subscribe(), so a not.toThrow()
  // assertion would pass with catchError deleted.
  it("skips silently when the user has no finished execution of the workflow", () => {
    storedResultService.getLatestExecutionId.mockReturnValue(throwError(() => new Error("404")));
    const onError = vi.fn();
    const onComplete = vi.fn();

    service.restoreLatestResults().subscribe({ error: onError, complete: onComplete });

    expect(onError).not.toHaveBeenCalled();
    expect(onComplete).toHaveBeenCalledTimes(1);
    expect(storedResultService.getResults).not.toHaveBeenCalled();
    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("restores nothing, and skips silently, when reading one of the results fails", () => {
    storedResultService.getStatistics.mockReturnValue(throwError(() => new Error("503")));
    const onError = vi.fn();
    const onComplete = vi.fn();

    service.restoreLatestResults().subscribe({ error: onError, complete: onComplete });

    expect(onError).not.toHaveBeenCalled();
    expect(onComplete).toHaveBeenCalledTimes(1);
    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("drops the restore when the computing unit pushes a result while the reads are in flight", () => {
    storedResultService.getResults.mockImplementation(() => {
      pushes.next();
      return of([TABLE, CHART]);
    });

    service.restoreLatestResults().subscribe();

    expect(resultService.restoreResults).not.toHaveBeenCalled();
  });

  it("surfaces a failure to apply what it read instead of swallowing it as a skipped restore", () => {
    resultService.restoreResults.mockImplementation(() => {
      throw new Error("apply failed");
    });
    const onError = vi.fn();

    service.restoreLatestResults().subscribe({ error: onError });

    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ message: "apply failed" }));
  });
});
