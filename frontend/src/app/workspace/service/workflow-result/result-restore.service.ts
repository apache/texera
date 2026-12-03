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
import { defer, EMPTY, forkJoin, Observable } from "rxjs";
import { catchError, map, switchMap, takeUntil, tap } from "rxjs/operators";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { ALL_COLUMNS, WorkflowResultService } from "./workflow-result.service";
import { StoredResult, StoredResultService } from "./stored-result.service";
import {
  WebResultUpdate,
  WorkflowResultTableStats,
  WorkflowResultUpdate,
} from "../../types/execute-workflow.interface";

// the most rows result-service sends in a page, which is the whole of a visualization
export const VISUALIZATION_PAGE_SIZE = 1000;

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
  constructor(
    private storedResultService: StoredResultService,
    private workflowActionService: WorkflowActionService,
    private workflowResultService: WorkflowResultService
  ) {}

  /**
   * Reads what the computing unit's push carries for the latest finished execution, which is
   * which operators have results, each table's row count and column statistics, and each
   * visualization, and hands it to WorkflowResultService. A table's rows are read only when a view
   * pages them. Cold: nothing happens until subscribed. Skips silently (restoring is best-effort)
   * when:
   * - the workflow has never been saved (no wid),
   * - the user has no finished execution of it, or a read fails,
   * - the computing unit pushes a result first: its results are the ones shown.
   */
  public restoreLatestResults(): Observable<void> {
    return defer(() => {
      const wid = this.workflowActionService.getWorkflowMetadata()?.wid;
      if (wid === undefined) {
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
        tap(({ eid, restored }) => {
          const updates: WorkflowResultUpdate = {};
          const tableStats: WorkflowResultTableStats = {};
          restored.forEach(result => {
            updates[result.operatorId] = result.update;
            if (result.tableStats) {
              tableStats[result.operatorId] = result.tableStats;
            }
          });
          this.workflowResultService.restoreResults(
            { executionId: eid, storedResultService: this.storedResultService },
            updates,
            tableStats
          );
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
   * With nothing to read it completes without a value, so an execution that stored no results
   * restores nothing.
   */
  private readResults(eid: number, results: ReadonlyArray<StoredResult>): Observable<RestoredResult[]> {
    return forkJoin(results.filter(result => result.portIndex === 0).map(result => this.readResult(eid, result)));
  }

  private readResult(eid: number, result: StoredResult): Observable<RestoredResult> {
    const operatorId = result.operatorId;
    // The output mode decides, as it does for the push: a visualization is sent whole, and a table
    // as its row count, with its column statistics beside it.
    if (result.outputMode === "SINGLE_SNAPSHOT") {
      return this.storedResultService
        .getPage(eid, operatorId, 0, {
          pageIndex: 1,
          pageSize: VISUALIZATION_PAGE_SIZE,
          columnOffset: 0,
          columnLimit: ALL_COLUMNS,
          columnSearch: "",
        })
        .pipe(
          map(
            (page): RestoredResult => ({ operatorId, update: { mode: { type: "SetSnapshotMode" }, table: page.table } })
          )
        );
    }
    return this.storedResultService.getStatistics(eid, operatorId, 0).pipe(
      map(
        (tableStats): RestoredResult => ({
          operatorId,
          update: { mode: { type: "PaginationMode" }, totalNumTuples: result.rowCount ?? 0, dirtyPageIndices: [] },
          tableStats,
        })
      )
    );
  }
}
