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

import { Injectable } from "@angular/core";
import { defer, EMPTY, forkJoin, Observable, of, Subscription } from "rxjs";
import { catchError, filter, map, switchMap, takeUntil, tap } from "rxjs/operators";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { ALL_COLUMNS, WorkflowResultService } from "./workflow-result.service";
import { StoredResult, StoredResultPageRequest, StoredResultService } from "./stored-result.service";
import {
  WebResultUpdate,
  WorkflowResultTableStats,
  WorkflowResultUpdate,
} from "../../types/execute-workflow.interface";
import { isDefined } from "../../../common/util/predicate";

/** One operator's restored result: its update as a push carries it, and a table's statistics. */
interface RestoredResult {
  readonly operatorId: string;
  readonly update: WebResultUpdate;
  readonly tableStats?: Record<string, Record<string, number>>;
}

/**
 * Restores the results of the user's latest finished execution when a workflow opens, read from
 * result-service, so they show without the computing unit that ran it, even one since terminated.
 */
@Injectable({
  providedIn: "root",
})
export class ResultRestoreService {
  // The restore under way. It is the open workflow's rather than a view's: the canvas and the Form
  // View hand a workflow over to each other, and the view arriving does not restore again.
  private restoring?: Subscription;

  constructor(
    private storedResultService: StoredResultService,
    private workflowActionService: WorkflowActionService,
    private workflowResultService: WorkflowResultService
  ) {}

  /**
   * Reads what the computing unit's push carries for the latest finished execution, which is
   * which operators have results, each table's row count and column statistics, and each
   * visualization, and hands it to WorkflowResultService. A table's rows are read only when a view
   * pages them. A result that cannot be read is left out. A restore under way is dropped for this
   * one. Skips silently (restoring is best-effort) when:
   * - the workflow has never been saved (no wid),
   * - the user has no finished execution of it, or no result of it can be read,
   * - the computing unit pushes a result first: its results are the ones shown,
   * - the workflow is no longer open once the reads are back.
   */
  public restoreLatestResults(): void {
    this.restoring?.unsubscribe();
    this.restoring = this.readLatestResults().subscribe({
      // only the reads are best-effort, so an error here is a bug in applying what they read
      error: (err: unknown) => console.error("Failed to restore results:", err),
    });
  }

  private readLatestResults(): Observable<void> {
    return defer(() => {
      const wid = this.workflowActionService.getWorkflowMetadata()?.wid;
      // a workflow never saved has the default metadata, whose wid is 0
      if (!wid) {
        return EMPTY;
      }
      return this.storedResultService.getLatestExecutionId(wid).pipe(
        switchMap(eid =>
          this.storedResultService.getResults(eid).pipe(
            switchMap(results => this.readResults(eid, results)),
            map(restored => ({ eid, restored }))
          )
        ),
        // Only the reads are best-effort. Placed above the tap so a failure to apply what they
        // read still surfaces instead of looking like an execution with nothing to restore.
        catchError(() => EMPTY),
        // the workflow was left, or another one opened, while the reads were in flight
        filter(() => this.workflowActionService.getWorkflowMetadata()?.wid === wid),
        tap(({ eid, restored }) => {
          const updates: WorkflowResultUpdate = {};
          const tableStats: WorkflowResultTableStats = {};
          restored.forEach(result => {
            updates[result.operatorId] = result.update;
            if (result.tableStats) {
              tableStats[result.operatorId] = result.tableStats;
            }
          });
          this.workflowResultService.restoreResults(eid, updates, tableStats);
        }),
        map(() => undefined),
        // A result the computing unit pushes while the reads are in flight is the one to show:
        // unsubscribing tears the pending reads down, so the tap above never runs.
        takeUntil(this.workflowResultService.getResultPushStream())
      );
    });
  }

  /**
   * Reads each operator's result as the computing unit's push carries it. A push is about each
   * operator's first output port, so only those are read here; a view pages any other port itself.
   * A result with no recorded output mode, as one stored before modes were recorded, is left out:
   * nothing tells whether it is a visualization, and result-service sends a visualization whole only
   * when its mode says so. A result that cannot be read is left out too, and the others are still
   * restored. With none read it completes without a value, so an execution that stored no results,
   * or none that can be read, restores nothing.
   */
  private readResults(eid: number, results: ReadonlyArray<StoredResult>): Observable<RestoredResult[]> {
    return forkJoin(
      results
        .filter(result => result.portIndex === 0 && result.outputMode !== null)
        .map(result => this.readResult(eid, result).pipe(catchError(() => of(undefined))))
    ).pipe(
      map(restored => restored.filter(isDefined)),
      filter(restored => restored.length > 0)
    );
  }

  private readResult(eid: number, result: StoredResult): Observable<RestoredResult> {
    const operatorId = result.operatorId;
    // The output mode decides, as it does for the push: a visualization is sent as the row a view
    // draws, and a table as its row count, with its column statistics beside it.
    if (result.outputMode === "SINGLE_SNAPSHOT") {
      return this.readLastRow(eid, operatorId).pipe(
        map((table): RestoredResult => ({ operatorId, update: { mode: { type: "SetSnapshotMode" }, table } }))
      );
    }
    // The row count is read off the stored table, as the push's is: the count recorded beside the
    // result can be behind it, or missing, as for a run that was killed, which records no final one.
    // Only the count is used, so the page asks for no columns.
    return forkJoin([
      this.storedResultService.getPage(eid, operatorId, 0, { ...oneRow(1), columnLimit: 0 }),
      this.storedResultService.getStatistics(eid, operatorId, 0),
    ]).pipe(
      map(
        ([page, tableStats]): RestoredResult => ({
          operatorId,
          update: { mode: { type: "PaginationMode" }, totalNumTuples: page.rowCount, dirtyPageIndices: [] },
          tableStats,
        })
      )
    );
  }

  /**
   * The row of a visualization that a view draws, its last. A visualization can store a row for each
   * of its inputs, so the first read finds how many there are.
   */
  private readLastRow(eid: number, operatorId: string): Observable<ReadonlyArray<object>> {
    return this.storedResultService
      .getPage(eid, operatorId, 0, oneRow(1))
      .pipe(
        switchMap(page =>
          page.rowCount > 1
            ? this.storedResultService.getPage(eid, operatorId, 0, oneRow(page.rowCount)).pipe(map(last => last.table))
            : of(page.table)
        )
      );
  }
}

/** A page of the one row at `rowNumber`, counted from 1, with every column. */
function oneRow(rowNumber: number): StoredResultPageRequest {
  return { pageIndex: rowNumber, pageSize: 1, columnOffset: 0, columnLimit: ALL_COLUMNS, columnSearch: "" };
}
