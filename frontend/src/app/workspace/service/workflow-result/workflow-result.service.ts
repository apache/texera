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
import {
  isWebDataUpdate,
  isWebPaginationUpdate,
  WebDataUpdate,
  WebPaginationUpdate,
  WebResultUpdate,
  WorkflowResultTableStats,
  WorkflowResultUpdate,
} from "../../types/execute-workflow.interface";
import { WorkflowWebsocketService } from "../workflow-websocket/workflow-websocket.service";
import { PaginatedResultEvent } from "../../types/workflow-websocket.interface";
import { catchError, map, Observable, of, pairwise, ReplaySubject, Subject } from "rxjs";
import { v4 as uuid } from "uuid";
import { IndexableObject } from "../../types/result-table.interface";
import { isDefined } from "../../../common/util/predicate";
import { SchemaAttribute } from "../../types/workflow-compiling.interface";
import { StoredResultPage, StoredResultPageRequest, StoredResultService } from "./stored-result.service";

/** The execution restored results are of, and the service their pages are read from. */
export interface RestoredExecution {
  readonly executionId: number;
  readonly storedResultService: StoredResultService;
}

/**
 * WorkflowResultService manages the result data of a workflow execution.
 */
@Injectable({
  providedIn: "root",
})
export class WorkflowResultService {
  private paginatedResultServices = new Map<string, OperatorPaginationResultService>();
  // the services for an operator's output ports past the first, keyed "operatorID:portIndex"
  private otherPortResultServices = new Map<string, OperatorPaginationResultService>();
  private operatorResultServices = new Map<string, OperatorResultService>();

  // event stream of operator result update, undefined indicates the operator result is cleared
  private resultUpdateStream = new Subject<Record<string, WebResultUpdate | undefined>>();
  private resultTableStats = new ReplaySubject<Record<string, Record<string, Record<string, number>>>>(1);
  private resultInitiateStream = new Subject<string>();
  // emits when clearResults() drops cached results, so the UI can drop stale frames
  private resultClearedStream = new Subject<void>();
  // the execution the results on hand were restored from, while they are restored ones
  private restoredFrom: RestoredExecution | undefined;
  // whether the computing unit has pushed a result since the results were last cleared
  private resultPushed = false;
  private resultPushStream = new Subject<void>();

  constructor(private wsService: WorkflowWebsocketService) {
    this.wsService.subscribeToEvent("WebResultUpdateEvent").subscribe(event => {
      if (Object.keys(event.updates).length > 0) {
        this.handleResultPushed();
      }
      this.handleResultUpdate(event.updates);
      this.handleTableStatsUpdate(event.tableStats);
    });
    this.resultTableStats.next({});
  }

  /**
   * Shows the results of an execution read from result-service, as if the computing unit had
   * pushed them: `updates` and `tableStats` carry what its push carries, and each table is paged
   * from result-service. Results the computing unit pushes always win: this does nothing once it
   * has pushed one, and the first one it pushes later replaces all of these.
   */
  public restoreResults(
    restoredFrom: RestoredExecution,
    updates: WorkflowResultUpdate,
    tableStats: WorkflowResultTableStats
  ): void {
    if (this.resultPushed) {
      return;
    }
    this.clearResults();
    this.restoredFrom = restoredFrom;
    this.handleResultUpdate(updates);
    this.handleTableStatsUpdate(tableStats);
  }

  /** Whether the results on hand were restored from result-service rather than pushed. */
  public hasRestoredResults(): boolean {
    return isDefined(this.restoredFrom);
  }

  /** Emits each time the computing unit pushes a result. */
  public getResultPushStream(): Observable<void> {
    return this.resultPushStream.asObservable();
  }

  public hasAnyResult(operatorID: string): boolean {
    return this.hasResult(operatorID) || this.hasPaginatedResult(operatorID);
  }

  /**
   * Whether the operator produced an actual, non-empty result. A step marked view-result still
   * registers a (paginated) result service with zero tuples -- e.g. a UDF that only writes a file
   * or logs -- so hasAnyResult alone is true for those. This checks the tuple count / snapshot
   * length so an empty result reads as "no result".
   */
  public hasNonEmptyResult(operatorID: string): boolean {
    const paginated = this.getPaginatedResultService(operatorID);
    if (paginated) {
      return paginated.getCurrentTotalNumTuples() > 0;
    }
    return (this.getResultService(operatorID)?.getCurrentResultSnapshot()?.length ?? 0) > 0;
  }

  public hasResult(operatorID: string): boolean {
    return isDefined(this.getResultService(operatorID));
  }

  public hasPaginatedResult(operatorID: string): boolean {
    return isDefined(this.getPaginatedResultService(operatorID));
  }

  public getResultUpdateStream(): Observable<Record<string, WebResultUpdate | undefined>> {
    return this.resultUpdateStream;
  }

  public getResultTableStats(): Observable<
    [Record<string, Record<string, Record<string, number>>>, Record<string, Record<string, Record<string, number>>>]
  > {
    return this.resultTableStats.pipe(pairwise());
  }

  public getResultInitiateStream(): Observable<string> {
    return this.resultInitiateStream.asObservable();
  }

  /**
   * Emits when clearResults() drops cached results, so consumers can tear down
   * stale frames (clearing the caches alone won't re-render a displayed operator).
   */
  public getResultClearedStream(): Observable<void> {
    return this.resultClearedStream.asObservable();
  }

  public getPaginatedResultService(operatorID: string): OperatorPaginationResultService | undefined {
    return this.paginatedResultServices.get(operatorID);
  }

  /**
   * The service that pages one of the operator's output ports. The first port's is the one the
   * running execution keeps up to date. Any other port is read only when asked, so its service is
   * made on the first ask, for an operator whose result is a table.
   */
  public getPortPaginatedResultService(
    operatorID: string,
    portIndex: number
  ): OperatorPaginationResultService | undefined {
    const firstPort = this.getPaginatedResultService(operatorID);
    if (portIndex === 0 || !firstPort) return firstPort;
    const key = `${operatorID}:${portIndex}`;
    let service = this.otherPortResultServices.get(key);
    if (!service) {
      service = new OperatorPaginationResultService(operatorID, this.wsService, portIndex, this.restoredFrom);
      this.otherPortResultServices.set(key, service);
    }
    return service;
  }

  public getResultService(operatorID: string): OperatorResultService | undefined {
    return this.operatorResultServices.get(operatorID);
  }

  /**
   * Drop cached results and reset table stats so a re-entered workflow doesn't show
   * stale results (resultTableStats is a ReplaySubject, so push an empty snapshot).
   * Emits resultClearedStream so subscribers tear down already-displayed frames.
   */
  public clearResults(): void {
    this.operatorResultServices.clear();
    this.paginatedResultServices.clear();
    this.otherPortResultServices.clear();
    this.restoredFrom = undefined;
    this.resultPushed = false;
    this.resultTableStats.next({});
    this.resultClearedStream.next();
  }

  private handleResultPushed(): void {
    // Restored results are of an earlier execution, and a push names only the operators whose
    // results changed, so the first one replaces them all rather than mixing in among them.
    if (this.hasRestoredResults()) {
      this.clearResults();
    }
    this.resultPushed = true;
    this.resultPushStream.next();
  }

  private handleResultUpdate(event: WorkflowResultUpdate): void {
    Object.keys(event).forEach(operatorID => {
      const update = event[operatorID];
      if (isWebPaginationUpdate(update)) {
        const paginatedResultService = this.getOrInitPaginatedResultService(operatorID);
        paginatedResultService.handleResultUpdate(update);
        // clear previously saved result service
        this.operatorResultServices.delete(operatorID);
      } else if (isWebDataUpdate(update)) {
        const resultService = this.getOrInitResultService(operatorID);
        resultService.handleResultUpdate(update);
        // clear previously saved paginated result service
        this.paginatedResultServices.delete(operatorID);
      }
    });
    this.resultUpdateStream.next(event);
  }

  private handleTableStatsUpdate(event: WorkflowResultTableStats): void {
    Object.keys(event).forEach(operatorID => {
      const paginatedResultService = this.getOrInitPaginatedResultService(operatorID);
      paginatedResultService.handleStatsUpdate(event[operatorID]);
    });
    this.resultTableStats.next(event);
  }

  private getOrInitPaginatedResultService(operatorID: string): OperatorPaginationResultService {
    let service = this.getPaginatedResultService(operatorID);
    if (!service) {
      service = new OperatorPaginationResultService(operatorID, this.wsService, 0, this.restoredFrom);
      this.paginatedResultServices.set(operatorID, service);
      this.resultInitiateStream.next(operatorID);
    }
    return service;
  }

  private getOrInitResultService(operatorID: string): OperatorResultService {
    let service = this.getResultService(operatorID);
    if (!service) {
      service = new OperatorResultService(operatorID);
      this.operatorResultServices.set(operatorID, service);
      this.resultInitiateStream.next(operatorID);
    }
    return service;
  }

  public determineOutputTypes(operatorId: string): {
    hasAnyResult: boolean;
    isTableOutput: boolean;
    isVisualizationOutput: boolean;
    containsBinaryData: boolean;
  } {
    const resultService = this.getResultService(operatorId);
    const paginatedResultService = this.getPaginatedResultService(operatorId);

    return {
      hasAnyResult: this.hasAnyResult(operatorId),
      isTableOutput: this.hasTableOutput(paginatedResultService),
      containsBinaryData: this.hasBinaryData(paginatedResultService),
      isVisualizationOutput: this.hasVisualizationOutput(resultService, paginatedResultService),
    };
  }

  public determineOutputExtension(operatorId: string, defaultExtension: string = "csv"): string {
    if (defaultExtension === "data") return defaultExtension;
    var outputType = this.determineOutputTypes(operatorId);

    if (outputType.isVisualizationOutput) return "html";
    if (outputType.isTableOutput && defaultExtension === "csv") return "csv";
    return defaultExtension;
  }

  private hasTableOutput(paginatedResultService?: OperatorPaginationResultService): boolean {
    return paginatedResultService !== undefined;
  }

  private hasBinaryData(paginatedResultService?: OperatorPaginationResultService): boolean {
    return paginatedResultService?.getSchema().some(attribute => attribute.attributeType === "binary") ?? false;
  }

  private hasVisualizationOutput(
    resultService?: OperatorResultService,
    paginatedResultService?: OperatorPaginationResultService
  ): boolean {
    return resultService !== undefined && paginatedResultService === undefined;
  }
}

export class OperatorResultService {
  private resultSnapshot: ReadonlyArray<object> | undefined;

  constructor(public operatorID: string) {}

  public getCurrentResultSnapshot(): ReadonlyArray<object> | undefined {
    return this.resultSnapshot;
  }

  public reset(): void {
    this.resultSnapshot = undefined;
  }

  public handleResultUpdate(update: WebDataUpdate): void {
    if (update.mode.type === "SetSnapshotMode") {
      // update the result snapshot with latest update
      this.resultSnapshot = update.table;
    } else if (update.mode.type === "SetDeltaMode") {
      // intentionally do nothing, frontend does not accumulate delta results
    }
  }
}

/**
 * A column limit that asks for every column. The server reads the limit as a 32-bit Int, so it is
 * Int.MaxValue there; Number.MAX_SAFE_INTEGER fails to parse and the request is never answered.
 */
export const ALL_COLUMNS = 2147483647;

export class OperatorPaginationResultService {
  private pendingRequests: Map<string, Subject<PaginatedResultEvent>> = new Map();
  private resultCache: Map<number, ReadonlyArray<object>> = new Map();
  private statsCache: Record<string, Record<string, number>> = {};
  private currentPageIndex: number = 1;
  private currentTotalNumTuples: number = 0;
  private schema: ReadonlyArray<SchemaAttribute> = [];

  constructor(
    public operatorID: string,
    private workflowWebsocketService: WorkflowWebsocketService,
    // which output port it pages. The running execution reports only on the first, so any other
    // port keeps no page cache and takes its row count from each reply.
    public readonly portIndex: number = 0,
    // the execution of a restored result, whose pages are read from result-service rather than
    // asked of the computing unit
    private readonly restoredFrom?: RestoredExecution
  ) {
    this.workflowWebsocketService.subscribeToEvent("PaginatedResultEvent").subscribe(event => {
      this.handlePaginationResult(event);
    });
  }

  public getStats(): Record<string, Record<string, number>> {
    return this.statsCache;
  }

  public getCurrentPageIndex(): number {
    return this.currentPageIndex;
  }

  public getCurrentTotalNumTuples(): number {
    return this.currentTotalNumTuples;
  }

  public getSchema(): ReadonlyArray<SchemaAttribute> {
    return this.schema;
  }

  public selectTuple(
    tupleIndex: number,
    pageSize: number
  ): Observable<{ tuple: IndexableObject; schema: ReadonlyArray<SchemaAttribute> }> {
    // calculate the page index
    // remember that page index starts from 1
    const pageIndex = Math.floor(tupleIndex / pageSize) + 1;
    return this.selectPage(pageIndex, pageSize).pipe(
      map(p => ({
        tuple: p.table[tupleIndex % pageSize],
        schema: this.schema,
      }))
    );
  }

  public selectPage(
    pageIndex: number,
    pageSize: number,
    columnOffset: number = 0,
    columnLimit: number = ALL_COLUMNS,
    columnSearch: string = ""
  ): Observable<PaginatedResultEvent> {
    // update currently selected page
    this.currentPageIndex = pageIndex;
    if (this.restoredFrom) {
      return this.readRestoredPage(this.restoredFrom, { pageIndex, pageSize, columnOffset, columnLimit, columnSearch });
    }
    // first fetch from frontend result cache
    const useCache = this.portIndex === 0 && columnOffset === 0 && columnLimit === ALL_COLUMNS && columnSearch === "";
    const pageCache = useCache ? this.resultCache.get(pageIndex) : undefined;
    if (pageCache) {
      return of(<PaginatedResultEvent>{
        requestID: "",
        operatorID: this.operatorID,
        pageIndex: pageIndex,
        table: pageCache,
        schema: this.schema,
        portIndex: this.portIndex,
        totalTuples: this.currentTotalNumTuples,
      });
    } else {
      // fetch result data from server
      const requestID = uuid();
      const operatorID = this.operatorID;
      this.workflowWebsocketService.send("ResultPaginationRequest", {
        requestID,
        operatorID,
        pageIndex,
        pageSize,
        columnOffset,
        columnLimit,
        columnSearch,
        ...this.portField(),
      });
      const pendingRequestSubject = new Subject<PaginatedResultEvent>();
      this.pendingRequests.set(requestID, pendingRequestSubject);
      return pendingRequestSubject;
    }
  }

  /**
   * The first rows of the result, for a glance at it. Unlike selectPage this leaves the page the
   * result table is on alone and never touches its cache, so a preview cannot move the table.
   * Every column is asked for, so the schema the reply carries is the whole one, as a table
   * page's would be.
   */
  public peekFirstRows(rowCount: number): Observable<PaginatedResultEvent> {
    if (this.restoredFrom) {
      return this.readRestoredPage(this.restoredFrom, {
        pageIndex: 1,
        pageSize: rowCount,
        columnOffset: 0,
        columnLimit: ALL_COLUMNS,
        columnSearch: "",
      });
    }
    const requestID = uuid();
    this.workflowWebsocketService.send("ResultPaginationRequest", {
      requestID,
      operatorID: this.operatorID,
      pageIndex: 1,
      pageSize: rowCount,
      columnOffset: 0,
      columnLimit: ALL_COLUMNS,
      columnSearch: "",
      ...this.portField(),
    });
    const pendingRequestSubject = new Subject<PaginatedResultEvent>();
    this.pendingRequests.set(requestID, pendingRequestSubject);
    return pendingRequestSubject;
  }

  public reset(): void {
    this.pendingRequests.clear();
    this.resultCache.clear();
    this.currentPageIndex = 1;
    this.currentTotalNumTuples = 0;
  }

  public handleResultUpdate(update: WebPaginationUpdate): void {
    this.currentTotalNumTuples = update.totalNumTuples;
    update.dirtyPageIndices.forEach(dirtyPage => {
      this.resultCache.delete(dirtyPage);
    });
  }

  public handleStatsUpdate(statsUpdate: Record<string, Record<string, number>>): void {
    this.statsCache = statsUpdate;
  }

  // the first port is the server's default, so a request for it leaves the field out
  private portField(): { portIndex?: number } {
    return this.portIndex === 0 ? {} : { portIndex: this.portIndex };
  }

  /**
   * A page of a restored result, read from result-service. A read that fails is an empty page, as
   * the computing unit answers for a result it no longer has, so a table waiting on it stops loading.
   */
  private readRestoredPage(
    restoredFrom: RestoredExecution,
    request: StoredResultPageRequest
  ): Observable<PaginatedResultEvent> {
    return restoredFrom.storedResultService
      .getPage(restoredFrom.executionId, this.operatorID, this.portIndex, request)
      .pipe(
        map(page => {
          this.schema = page.schema;
          this.currentTotalNumTuples = page.rowCount;
          return page;
        }),
        catchError(() => of<StoredResultPage>({ table: [], schema: [], rowCount: this.currentTotalNumTuples })),
        map(page => ({
          requestID: "",
          operatorID: this.operatorID,
          pageIndex: request.pageIndex,
          table: page.table,
          schema: page.schema,
          portIndex: this.portIndex,
          totalTuples: page.rowCount,
        }))
      );
  }

  private handlePaginationResult(res: PaginatedResultEvent): void {
    const pendingRequestSubject = this.pendingRequests.get(res.requestID);
    if (!pendingRequestSubject) {
      return;
    }
    // Every operator's and every port's replies arrive on one stream, so only a reply to this
    // service's own request may set its schema.
    this.schema = res.schema;
    if (this.portIndex !== 0) {
      this.currentTotalNumTuples = res.totalTuples;
    }
    pendingRequestSubject.next(res);
    pendingRequestSubject.complete();
    this.pendingRequests.delete(res.requestID);
  }
}
