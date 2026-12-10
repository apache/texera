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
import { HttpErrorResponse } from "@angular/common/http";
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
import { catchError, map, Observable, of, pairwise, ReplaySubject, Subject, switchMap } from "rxjs";
import { IndexableObject } from "../../types/result-table.interface";
import { isDefined } from "../../../common/util/predicate";
import { SchemaAttribute } from "../../types/workflow-compiling.interface";
import { StoredResultPage, StoredResultPageRequest, StoredResultService } from "./stored-result.service";

/**
 * A result whose rows a table shows may be out of date, so the table reads its page again. One
 * with no operator stands for every result, as when an update names another execution.
 */
export interface ResultChange {
  readonly operatorID?: string;
  readonly portIndex?: number;
}

/**
 * What the paging services of a workflow share: the execution they read, and what result-service
 * said of it. A refusal is the whole execution's, and a result found gone is gone for every view.
 */
export interface ResultReadContext {
  // the execution the latest pushed update named, whose pages are read
  executionId(): number | undefined;
  // an execution whose pages result-service refused this user, so they are not asked for again
  refusedExecutionId(): number | undefined;
  refuse(executionId: number): void;
  // a read found an operator port's result gone while it was shown
  resultGone(operatorID: string, portIndex: number): void;
}

/** One page of an operator port's result, as read from result-service. */
export interface ResultPage {
  readonly operatorID: string;
  readonly pageIndex: number;
  readonly table: ReadonlyArray<IndexableObject>;
  readonly schema: ReadonlyArray<SchemaAttribute>;
  readonly portIndex: number;
  // the port's whole row count, for a port the running execution does not report on
  readonly totalTuples: number;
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
  // emits when the rows a table shows may be out of date, so the table reads its page again
  private resultChangedStream = new Subject<ResultChange>();
  // whether the results on hand were restored from result-service rather than pushed
  private restored = false;
  // whether the computing unit has pushed a result since the results were last cleared
  private resultPushed = false;
  private resultPushStream = new Subject<void>();
  // the execution the latest pushed update belongs to, whose pages are read from result-service
  private executionId: number | undefined;
  // an execution whose pages result-service refused this user. The refusal is the execution's, so
  // no operator or port of it is asked for again.
  private refusedExecutionId: number | undefined;
  private readContext: ResultReadContext = {
    executionId: () => this.executionId,
    refusedExecutionId: () => this.refusedExecutionId,
    refuse: executionId => {
      if (this.refusedExecutionId === executionId) return;
      this.refusedExecutionId = executionId;
      this.resultChangedStream.next({});
    },
    resultGone: (operatorID, portIndex) => this.resultChangedStream.next({ operatorID, portIndex }),
  };

  constructor(
    private wsService: WorkflowWebsocketService,
    private storedResultService: StoredResultService
  ) {
    this.wsService.subscribeToEvent("WebResultUpdateEvent").subscribe(event => {
      const pushed = Object.keys(event.updates).length > 0;
      // Restored results stay until the computing unit pushes a result of its own. An update with
      // none, as on connecting to a unit that holds no results, has nothing to show instead.
      if (this.restored && !pushed) {
        return;
      }
      if (pushed) {
        this.handleResultPushed(event.executionId);
      }
      const executionChanged = event.executionId !== this.executionId;
      this.executionId = event.executionId;
      if (executionChanged) {
        this.paginatedResultServices.forEach(service => service.reset());
        this.otherPortResultServices.forEach(service => service.reset());
      }
      this.handleResultUpdate(event.updates);
      this.handleTableStatsUpdate(event.tableStats);
      // A table reads its page again on an update only when the page is marked changed, and a
      // result with no rows has none marked, so a table could keep the rows, or the refusal, of the
      // execution before.
      if (executionChanged) this.resultChangedStream.next({});
    });
    this.resultTableStats.next({});
  }

  /**
   * Shows the results of an execution read from result-service, as if the computing unit had
   * pushed them: `updates` and `tableStats` carry what its push carries, and each table pages the
   * execution from result-service, as a pushed one does. Results the computing unit pushes always
   * win: this does nothing once it has pushed one, and the first one it pushes later replaces all
   * of these, unless it is of the same execution.
   */
  public restoreResults(
    executionId: number,
    updates: WorkflowResultUpdate,
    tableStats: WorkflowResultTableStats
  ): void {
    if (this.resultPushed) {
      return;
    }
    this.clearResults();
    this.restored = true;
    this.executionId = executionId;
    this.handleResultUpdate(updates);
    this.handleTableStatsUpdate(tableStats);
    // as for an update that names another execution, a table shown reads its page again
    this.resultChangedStream.next({});
  }

  /** Whether the results on hand were restored from result-service rather than pushed. */
  public hasRestoredResults(): boolean {
    return this.restored;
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

  /**
   * Emits when the rows a table shows may be out of date, so the table reads its page again: for
   * every result when an update names another execution or a read is first refused, or for one
   * operator port when a read finds its result gone. None marks a page changed.
   */
  public getResultChangedStream(): Observable<ResultChange> {
    return this.resultChangedStream.asObservable();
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
      service = new OperatorPaginationResultService(operatorID, this.storedResultService, this.readContext, portIndex);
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
    this.executionId = undefined;
    this.refusedExecutionId = undefined;
    this.restored = false;
    this.resultPushed = false;
    this.resultTableStats.next({});
    this.resultClearedStream.next();
  }

  private handleResultPushed(executionId: number): void {
    // Restored results of another execution are replaced, since a push names only the operators
    // whose results changed. A push of the restored execution itself carries the same rows.
    if (this.restored && executionId !== this.executionId) {
      this.clearResults();
    }
    this.restored = false;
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
      service = new OperatorPaginationResultService(operatorID, this.storedResultService, this.readContext);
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
 * Int.MaxValue there; Number.MAX_SAFE_INTEGER fails to parse there and the page is not read.
 */
export const ALL_COLUMNS = 2147483647;

export class OperatorPaginationResultService {
  private resultCache: Map<number, ReadonlyArray<object>> = new Map();
  private statsCache: Record<string, Record<string, number>> = {};
  private currentPageIndex: number = 1;
  private currentTotalNumTuples: number = 0;
  // how many updates were pushed for the result, so a read can tell whether one came meanwhile
  private updateCount: number = 0;
  private schema: ReadonlyArray<SchemaAttribute> = [];

  constructor(
    public operatorID: string,
    private storedResultService: StoredResultService,
    // the execution whose pages it reads, the one the latest pushed update named, and what
    // result-service said of it, which the workflow's other paging services share
    private context: ResultReadContext,
    // which output port it pages. The running execution reports only on the first, so any other
    // port keeps no page cache and takes its row count from each page it reads.
    public readonly portIndex: number = 0
  ) {}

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

  /**
   * Whether result-service refuses this user the pages of the execution the latest update named,
   * as it does when another user started the execution on a computing unit this user cannot use,
   * or when the execution was deleted.
   */
  public isReadRefused(): boolean {
    const executionId = this.context.executionId();
    return executionId !== undefined && executionId === this.context.refusedExecutionId();
  }

  /**
   * The row Row Details shows. It renders the row's image, audio and video data URLs, which decode
   * only whole, while a page cuts them to a preview like any long value. So the row is read alone,
   * with its media whole, rather than picked out of the table's page. The page the row is on, with
   * the table's `pageSize`, becomes the current one.
   */
  public selectTuple(tupleIndex: number, pageSize: number): Observable<{ tuple: IndexableObject }> {
    // remember that page index starts from 1
    this.currentPageIndex = Math.floor(tupleIndex / pageSize) + 1;
    return this.readPage({
      pageIndex: tupleIndex + 1,
      pageSize: 1,
      columnOffset: 0,
      columnLimit: ALL_COLUMNS,
      columnSearch: "",
      wholeMedia: true,
    }).pipe(map(p => ({ tuple: p.table[0] })));
  }

  public selectPage(
    pageIndex: number,
    pageSize: number,
    columnOffset: number = 0,
    columnLimit: number = ALL_COLUMNS,
    columnSearch: string = ""
  ): Observable<ResultPage> {
    // update currently selected page
    this.currentPageIndex = pageIndex;
    // first fetch from frontend result cache
    const useCache = this.portIndex === 0 && columnOffset === 0 && columnLimit === ALL_COLUMNS && columnSearch === "";
    const pageCache = useCache ? this.resultCache.get(pageIndex) : undefined;
    if (pageCache) {
      return of(<ResultPage>{
        operatorID: this.operatorID,
        pageIndex: pageIndex,
        table: pageCache,
        schema: this.schema,
        portIndex: this.portIndex,
        totalTuples: this.currentTotalNumTuples,
      });
    } else {
      // fetch result data from server
      return this.readPage({ pageIndex, pageSize, columnOffset, columnLimit, columnSearch });
    }
  }

  /**
   * The first rows of the result, for a glance at it. Unlike selectPage this leaves the page the
   * result table is on alone and never touches its cache, so a preview cannot move the table.
   * Every column is asked for, so the schema the page carries is the whole one, as a table
   * page's would be.
   */
  public peekFirstRows(rowCount: number): Observable<ResultPage> {
    return this.readPage({
      pageIndex: 1,
      pageSize: rowCount,
      columnOffset: 0,
      columnLimit: ALL_COLUMNS,
      columnSearch: "",
    });
  }

  public reset(): void {
    this.resultCache.clear();
    this.currentPageIndex = 1;
    this.currentTotalNumTuples = 0;
  }

  public handleResultUpdate(update: WebPaginationUpdate): void {
    this.updateCount++;
    this.currentTotalNumTuples = update.totalNumTuples;
    update.dirtyPageIndices.forEach(dirtyPage => {
      this.resultCache.delete(dirtyPage);
    });
  }

  public handleStatsUpdate(statsUpdate: Record<string, Record<string, number>>): void {
    this.statsCache = statsUpdate;
  }

  /** Reads a page from result-service, of the execution the latest pushed update named. */
  private readPage(request: StoredResultPageRequest): Observable<ResultPage> {
    const executionId = this.context.executionId();
    // No update names an execution, as once the results are cleared, so there is nothing to read;
    // or result-service refused this execution's pages, and asking again would be refused again.
    if (executionId === undefined || executionId === this.context.refusedExecutionId()) {
      return of(this.emptyPage(request.pageIndex));
    }
    const updateCount = this.updateCount;
    return this.storedResultService.getPage(executionId, this.operatorID, this.portIndex, request).pipe(
      map((page): { page: StoredResultPage } | { error: unknown } => ({ page })),
      catchError((error: unknown) => of({ error })),
      switchMap(reply => {
        // An update named another execution while the page was read, so neither the page nor a
        // failure is this result's any more: the page of the execution named now is read instead.
        if (this.context.executionId() !== executionId) return this.readPage(request);
        if ("page" in reply) return of(this.takePage(request, reply.page));
        // An update for the result came while it was read, so a 404 can be older than the result.
        const notFound = reply.error instanceof HttpErrorResponse && reply.error.status === 404;
        if (notFound && this.updateCount !== updateCount) return this.readPage(request);
        return of(this.takeFailure(request, executionId, reply.error));
      })
    );
  }

  private takePage(request: StoredResultPageRequest, page: StoredResultPage): ResultPage {
    this.schema = page.schema;
    if (this.portIndex !== 0) {
      this.currentTotalNumTuples = page.rowCount;
    }
    return {
      operatorID: this.operatorID,
      pageIndex: request.pageIndex,
      table: page.table,
      schema: page.schema,
      portIndex: this.portIndex,
      totalTuples: page.rowCount,
    };
  }

  /**
   * A 404 means the execution's results are gone, as when a new run on the same computing unit
   * deletes the previous run's, so the result is emptied until an update names the new execution,
   * and the tables showing it read it again. A 403 means this user may not read them, so the
   * execution is not asked for again. Any other failure gives an empty page and leaves the result
   * as it was.
   */
  private takeFailure(request: StoredResultPageRequest, executionId: number, error: unknown): ResultPage {
    if (error instanceof HttpErrorResponse && error.status === 404) {
      const shown = this.currentTotalNumTuples > 0 || this.schema.length > 0;
      this.currentTotalNumTuples = 0;
      this.schema = [];
      // Told only as the result goes from shown to gone, so a table reading it again ends there.
      if (shown) this.context.resultGone(this.operatorID, this.portIndex);
    } else if (error instanceof HttpErrorResponse && error.status === 403) {
      this.context.refuse(executionId);
    }
    return this.emptyPage(request.pageIndex);
  }

  private emptyPage(pageIndex: number): ResultPage {
    return {
      operatorID: this.operatorID,
      pageIndex,
      table: [],
      schema: this.schema,
      portIndex: this.portIndex,
      totalTuples: this.currentTotalNumTuples,
    };
  }
}
