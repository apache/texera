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

import {
  NEVER,
  filter,
  firstValueFrom,
  fromEvent,
  last,
  map,
  merge,
  of,
  pairwise,
  skipWhile,
  take,
  takeWhile,
  timeout,
  timer,
  type Observable,
} from "rxjs";
import {
  OperatorState,
  WorkflowExecutionState,
  WorkflowFatalErrorType,
  type ConsoleMessageSummary,
  type IndexedTuple,
  type OperatorExecutionSummary,
  type OperatorResultSummary,
  type Tuple,
  type WorkflowExecutionSummary,
  type WorkflowFatalError,
} from "../types/execution";
import type { LogicalPlan } from "../types/workflow";
import { createLogger } from "../logger";
import {
  SINGLE_SNAPSHOT_OUTPUT_MODE,
  retrieveStoredResultPage,
  retrieveStoredResults,
  type ResultRow,
  type StoredResult,
  type StoredResultPage,
} from "./result-api";
import {
  WorkflowWebsocket,
  isTerminalState,
  withRequestTimeout,
  type ExecutionStateInfo,
  type WorkflowExecuteRequest,
  type WorkflowWebsocketAddress,
} from "./workflow-websocket";

const log = createLogger("WorkflowExecution");

/**
 * Executes a workflow on its computing unit the way the canvas does: the canvas's request starts
 * the execution over the unit's workflow websocket, the canvas's events tell how it goes, and
 * the rows are read from the Result Service, where the canvas reads them.
 *
 * The unit does not wait for an execution on a caller's behalf, so this side does: an execution
 * that outlasts its time, one in which an operator fails, and one whose caller gives up are
 * each killed here, with the canvas's kill request.
 */

/**
 * How long the unit gets to answer one request: to open, to kill an execution, to send a failed
 * one's errors, to name the one that ended.
 */
const REQUEST_TIMEOUT_MS = 15_000;

// The limit SyncExecutionResource applied to every request, whatever the settings asked for.
const MAX_OPERATOR_RESULT_CHARS = 100_000;
// Kept free in the back half of a sampled result for the marker of the rows left out.
const TRUNCATION_NOTICE_SIZE = 50;
const RESULT_PAGE_SIZE = 100;

/** The unit did not start the execution it was asked for. */
export class ExecutionStartError extends Error {
  constructor(reason: string) {
    super(`The computing unit did not start the execution: ${reason}`);
    this.name = "ExecutionStartError";
  }
}

/** Another execution of the workflow started on the unit, which ends the one before it. */
export class ExecutionReplacedError extends Error {
  constructor() {
    super("Another execution of this workflow started on the computing unit and replaced this one");
    this.name = "ExecutionReplacedError";
  }
}

export interface ExecuteWorkflowOptions {
  /**
   * How long the execution may take, from the request to start it, the time it spends in the
   * unit's queue included. One that takes longer is killed.
   */
  readonly timeoutMs: number;
  readonly maxOperatorResultCharLimit: number;
  readonly maxOperatorResultCellCharLimit: number;
  readonly abortSignal?: AbortSignal;
  /** How long the unit gets to answer one request. */
  readonly requestTimeoutMs?: number;
}

export function makeExecutionFailure(message: string, operatorId: string): WorkflowFatalError {
  const now = Date.now();
  return {
    type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
    timestamp: { seconds: Math.floor(now / 1000), nanos: (now % 1000) * 1_000_000 },
    message,
    details: "",
    operatorId,
    workerId: "",
  };
}

/**
 * Executes the plan and reports on the operators in its `opsToViewResult`: how the execution
 * ended, and for each of them its state, its console messages and a sample of its result.
 */
export async function executeWorkflow(
  address: WorkflowWebsocketAddress,
  request: WorkflowExecuteRequest,
  options: ExecuteWorkflowOptions
): Promise<WorkflowExecutionSummary> {
  options.abortSignal?.throwIfAborted();
  const requestTimeoutMs = options.requestTimeoutMs ?? REQUEST_TIMEOUT_MS;
  const targetOperatorIds = request.logicalPlan.opsToViewResult ?? [];

  const connection = await WorkflowWebsocket.open(address, requestTimeoutMs);
  try {
    // The request replaces the execution the unit holds, so none is sent for a caller that gave up meanwhile.
    options.abortSignal?.throwIfAborted();
    // The time the unit takes to start the execution is part of the execution's time.
    const deadline = Date.now() + options.timeoutMs;

    const started = await startExecution(connection, request, whenGivenUp(deadline, options.abortSignal));
    const termination =
      started === "started" ? await waitForExecution(connection, whenGivenUp(deadline, options.abortSignal)) : started;
    // Read before the request to kill, which takes a queued execution out of the queue.
    const timedOutInQueue =
      termination === "timeout" && connection.getExecutionState().state === WorkflowExecutionState.QUEUED;
    if (termination !== "terminalState") {
      await killExecution(connection, requestTimeoutMs);
    }
    options.abortSignal?.throwIfAborted();
    if (timedOutInQueue) {
      throw new ExecutionStartError(
        `after ${wholeSeconds(options.timeoutMs)} seconds it was still waiting for other executions in the computing unit to finish`
      );
    }

    // The state the execution ended in by itself, if it did.
    const terminalState = termination === "terminalState" ? connection.getExecutionState().state : undefined;
    if (terminalState === WorkflowExecutionState.FAILED) {
      await awaitFatalErrors(connection, requestTimeoutMs);
    }
    let results: Record<string, OperatorResultSummary> = {};
    const operatorsWithResult =
      terminalState === WorkflowExecutionState.COMPLETED ? targetsWithOutputPort(request.logicalPlan) : [];
    if (operatorsWithResult.length > 0) {
      const executionId = await awaitExecutionId(connection, requestTimeoutMs);
      results = await collectResults(address.userToken, executionId, operatorsWithResult, options);
    }
    return summarizeExecution(
      connection.getExecutionState(),
      termination,
      targetOperatorIds,
      results,
      options.timeoutMs
    );
  } finally {
    connection.close();
  }
}

// ---------------------------------------------------------------------------------------------
// Start, wait, kill: each as the canvas does it.
// ---------------------------------------------------------------------------------------------

/** Why waiting for an execution stopped. */
type TerminationReason =
  /** The unit reported a terminal state. */
  | "terminalState"
  /** An operator printed an error. Such an operator pauses, and the execution stays "Running". */
  | "consoleError"
  /** Neither happened in the time the execution may take. */
  | "timeout"
  /** The caller gave up. */
  | "abort";

function wholeSeconds(ms: number): number {
  return Math.ceil(ms / 1000);
}

function whenAborted(abortSignal?: AbortSignal): Observable<"abort"> {
  if (!abortSignal) return NEVER;
  if (abortSignal.aborted) return of("abort" as const);
  return fromEvent(abortSignal, "abort").pipe(
    take(1),
    map(() => "abort" as const)
  );
}

/**
 * The two reasons to stop waiting that do not come from the unit: the execution's time has
 * passed, or the caller gave up.
 */
function whenGivenUp(deadline: number, abortSignal?: AbortSignal): Observable<"timeout" | "abort"> {
  const timedOut = timer(Math.max(0, deadline - Date.now())).pipe(map(() => "timeout" as const));
  return merge(timedOut, whenAborted(abortSignal));
}

/**
 * Sends the canvas's execute request and waits until the unit holds the new execution, or until
 * the caller stops waiting for it.
 *
 * The unit reports READY as it starts the execution (WorkflowService.submitExecution in amber),
 * then the execution's own first state. A unit that holds as many executions as it may keeps
 * this one in its queue until then. An execution it refuses, or cannot start, is answered with
 * an error in place of either state.
 */
function startExecution(
  connection: WorkflowWebsocket,
  request: WorkflowExecuteRequest,
  givenUp: Observable<"timeout" | "abort">
): Promise<"started" | "timeout" | "abort"> {
  connection.send({ type: "WorkflowExecuteRequest", ...request });
  const started = connection.getEventStream().pipe(
    filter(event => event.type === "WorkflowStateEvent" || event.type === "WorkflowErrorEvent"),
    // An execution the unit already holds may report once more before the unit starts this one.
    skipWhile(event => event.type === "WorkflowStateEvent" && event.state !== WorkflowExecutionState.READY),
    // READY and the new execution's first state, or an error in place of either.
    take(2),
    takeWhile(event => event.type === "WorkflowStateEvent", true),
    last(),
    map(answer => {
      if (answer.type === "WorkflowErrorEvent") {
        // The unit adds the refusal after the errors it already holds.
        throw new ExecutionStartError(answer.fatalErrors.at(-1)?.message ?? "no reason given");
      }
      return "started" as const;
    })
  );
  return firstValueFrom(merge(started, whenStoppedInQueue(connection), givenUp));
}

/**
 * Fails once the execution is stopped while it is in the unit's queue, from a canvas for
 * example. The unit reports it killed then, and never starts it.
 */
function whenStoppedInQueue(connection: WorkflowWebsocket): Observable<never> {
  return connection.getExecutionStateStream().pipe(
    pairwise(),
    filter(
      ([before, now]) => before.state === WorkflowExecutionState.QUEUED && now.state === WorkflowExecutionState.KILLED
    ),
    map((): never => {
      throw new ExecutionStartError(
        "it was stopped while waiting for other executions in the computing unit to finish"
      );
    })
  );
}

function reportedTermination(stateInfo: ExecutionStateInfo): TerminationReason | undefined {
  if (isTerminalState(stateInfo.state)) {
    return "terminalState";
  }
  return Object.keys(stateInfo.consoleErrors).length > 0 ? "consoleError" : undefined;
}

/**
 * Fails once another execution of the workflow starts on the unit. A state event names no
 * execution, and the unit reports READY again only when another one starts.
 */
function whenReplaced(connection: WorkflowWebsocket): Observable<never> {
  return connection.getExecutionStateStream().pipe(
    pairwise(),
    filter(
      ([before, now]) => now.state === WorkflowExecutionState.READY && before.state !== WorkflowExecutionState.READY
    ),
    map((): never => {
      throw new ExecutionReplacedError();
    })
  );
}

/** Follows the execution through the unit's events until one of the reasons to stop waiting holds. */
function waitForExecution(
  connection: WorkflowWebsocket,
  givenUp: Observable<"timeout" | "abort">
): Promise<TerminationReason> {
  const reported = connection.getExecutionStateStream().pipe(
    map(reportedTermination),
    filter(reason => reason !== undefined)
  );
  return firstValueFrom(merge(whenReplaced(connection), reported, givenUp));
}

/**
 * Waits for the errors of a failed execution, which the unit sends right after its state, in an
 * event of their own (the diff handler of WorkflowExecutionService in amber).
 */
async function awaitFatalErrors(connection: WorkflowWebsocket, requestTimeoutMs: number): Promise<void> {
  await firstValueFrom(
    connection.getExecutionStateStream().pipe(
      filter(stateInfo => stateInfo.fatalErrors.length > 0),
      // A failure the unit gives no error for is still reported, as a failure without one.
      timeout({ first: requestTimeoutMs, with: () => of(undefined) })
    )
  );
}

/**
 * Sends the canvas's kill request and waits for the unit to report that the execution is over.
 * When the unit does not, the caller is still told what ended the wait for the execution: its
 * time, an operator's error, or the caller's own giving up.
 */
async function killExecution(connection: WorkflowWebsocket, requestTimeoutMs: number): Promise<void> {
  try {
    connection.send({ type: "WorkflowKillRequest" });
    await firstValueFrom(
      connection.getExecutionStateStream().pipe(
        filter(stateInfo => isTerminalState(stateInfo.state)),
        withRequestTimeout(requestTimeoutMs, "the request to kill the execution")
      )
    );
  } catch (error) {
    log.warn({ err: error }, "the computing unit did not confirm that the execution was killed");
  }
}

// ---------------------------------------------------------------------------------------------
// Results: read from the Result Service, as the canvas reads them. A table is sampled from its
// pages, a visualization is taken whole.
// ---------------------------------------------------------------------------------------------

/**
 * The id of the execution that ended, by which the Result Service names it. The unit gives it
 * with each update on the execution's results and sends one when the execution ends, so it is
 * known by then or comes right after.
 */
function awaitExecutionId(connection: WorkflowWebsocket, requestTimeoutMs: number): Promise<number> {
  const executionId = connection.getExecutionStateStream().pipe(
    map(stateInfo => stateInfo.executionId),
    filter(id => id !== undefined)
  );
  return firstValueFrom(
    merge(whenReplaced(connection), executionId).pipe(
      withRequestTimeout(requestTimeoutMs, "with an update on the execution's results")
    )
  );
}

/** Reads one page of one stored result. Pages are counted from 1. */
type ReadPage = (pageIndex: number, pageSize: number) => Promise<StoredResultPage>;

/**
 * The targets that can have a result: those with an output port. One without, such as a UDF
 * that only writes somewhere, stores nothing, and the unit sends no result update for it.
 */
function targetsWithOutputPort(logicalPlan: LogicalPlan): string[] {
  const withoutOutputPort = new Set(
    logicalPlan.operators
      .filter(operator => Array.isArray(operator.outputPorts) && operator.outputPorts.length === 0)
      .map(operator => operator.operatorID)
  );
  return (logicalPlan.opsToViewResult ?? []).filter(operatorId => !withoutOutputPort.has(operatorId));
}

/** A sample of the result of each of these operators that stored one. */
async function collectResults(
  userToken: string,
  executionId: number,
  operatorIds: ReadonlyArray<string>,
  options: ExecuteWorkflowOptions
): Promise<Record<string, OperatorResultSummary>> {
  const storedResults = await retrieveStoredResults(userToken, executionId, options.abortSignal);

  const results: Record<string, OperatorResultSummary> = {};
  for (const operatorId of operatorIds) {
    // An operator's result is that of its first output port, the one the unit's result updates follow.
    const storedResult = storedResults.find(result => result.operatorId === operatorId && result.portIndex === 0);
    if (storedResult) {
      const readPage: ReadPage = (pageIndex, pageSize) =>
        retrieveStoredResultPage(userToken, executionId, storedResult, pageIndex, pageSize, options.abortSignal);
      results[operatorId] = await collectOperatorResult(storedResult, readPage, options);
    }
  }
  return results;
}

function normalizeCellValue(value: unknown): unknown {
  if (value === null) return null;
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);

  const serialized = JSON.stringify(value);
  return serialized === undefined ? String(value) : serialized;
}

/** The names of a page's columns, in the order of the result's schema. */
function columnsOf(page: StoredResultPage): string[] {
  return page.schema.map(attribute => attribute.attributeName);
}

// Every cell is passed on as text under a column typed "string", which is how the tools and the
// agent panel have received results so far. The columns are given because a row's own keys are
// not in their order when one is named like a number.
function toTuple(row: ResultRow, columns: ReadonlyArray<string>): Tuple {
  return {
    schema: { attributes: columns.map(attributeName => ({ attributeName, attributeType: "string" })) },
    fields: columns.map(attributeName => normalizeCellValue(row[attributeName] ?? null)),
  };
}

function symmetricTruncateCellValue(text: string, maxChars: number): string {
  const notice = "...[truncated]...";
  const availableChars = maxChars - notice.length;
  if (availableChars <= 0) {
    return text.substring(0, maxChars);
  }
  const halfChars = Math.floor(availableChars / 2);
  return text.substring(0, halfChars) + notice + text.substring(text.length - halfChars);
}

// The Result Service has already cut a long text to a preview of 100 characters, so this cuts
// further only when the limit asked for is lower.
function truncateRowCells(row: ResultRow, maxCellChars: number): ResultRow {
  return Object.fromEntries(
    Object.entries(row).map(([name, value]) => [
      name,
      typeof value === "string" && value.length > maxCellChars
        ? symmetricTruncateCellValue(value, maxCellChars)
        : value,
    ])
  );
}

// What a row takes of the character limit: the length of its JSON text with its index, and one
// for the separator. SyncExecutionResource measured a row this way, so the same rows are kept.
function estimateRowSize(row: ResultRow, rowIndex: number): number {
  return JSON.stringify({ ...row, __row_index__: rowIndex }).length + 1;
}

interface SampledRow {
  readonly rowIndex: number;
  readonly row: ResultRow;
  readonly size: number;
}

/**
 * The rows of a table the agent is shown: those at its start that fit half of the character
 * limit, and those at its end that fit the other half. The first and the last row are always
 * among them, and the first row alone when it takes the whole limit.
 */
async function sampleRows(
  rowAt: (rowIndex: number) => Promise<SampledRow | undefined>,
  totalRows: number,
  maxResultChars: number
): Promise<SampledRow[]> {
  const first = await rowAt(0);
  if (!first) {
    return [];
  }
  if (first.size >= maxResultChars) {
    return [first];
  }
  const halfLimit = Math.floor(maxResultChars / 2);

  const front = [first];
  let frontSize = first.size;
  for (let rowIndex = 1; rowIndex < totalRows; rowIndex++) {
    const row = await rowAt(rowIndex);
    if (!row || frontSize + row.size > halfLimit) break;
    front.push(row);
    frontSize += row.size;
  }

  const back: SampledRow[] = [];
  let backSize = 0;
  for (let rowIndex = totalRows - 1; rowIndex >= front.length; rowIndex--) {
    const row = await rowAt(rowIndex);
    if (!row || (back.length > 0 && backSize + row.size > halfLimit - TRUNCATION_NOTICE_SIZE)) break;
    back.unshift(row);
    backSize += row.size;
  }
  return [...front, ...back];
}

/**
 * A visualization, which the Result Service sends whole. It is the last row of its result: a
 * visualization can store a row for each of its inputs, of which a view draws the last
 * (ResultRestoreService in the frontend).
 */
async function collectVisualization(readPage: ReadPage): Promise<OperatorResultSummary> {
  const firstRow = await readPage(1, 1);
  const lastRowIndex = firstRow.rowCount - 1;
  const lastRow = lastRowIndex > 0 ? await readPage(firstRow.rowCount, 1) : firstRow;
  const columns = columnsOf(lastRow);
  return {
    resultMode: { type: "SetSnapshotMode" },
    sampleTuples: lastRow.table.map((row): IndexedTuple => [lastRowIndex, toTuple(row, columns)]),
    totalTuplesCount: firstRow.rowCount,
  };
}

async function collectTable(
  readPage: ReadPage,
  limits: Pick<ExecuteWorkflowOptions, "maxOperatorResultCharLimit" | "maxOperatorResultCellCharLimit">
): Promise<OperatorResultSummary> {
  const firstPage = await readPage(1, RESULT_PAGE_SIZE);
  const columns = columnsOf(firstPage);
  const pages = new Map<number, ReadonlyArray<ResultRow>>([[1, firstPage.table]]);
  const rowAt = async (rowIndex: number): Promise<SampledRow | undefined> => {
    const pageIndex = Math.floor(rowIndex / RESULT_PAGE_SIZE) + 1;
    if (!pages.has(pageIndex)) {
      pages.set(pageIndex, (await readPage(pageIndex, RESULT_PAGE_SIZE)).table);
    }
    const row = pages.get(pageIndex)?.[rowIndex % RESULT_PAGE_SIZE];
    if (!row) {
      return undefined;
    }
    const truncated = truncateRowCells(row, limits.maxOperatorResultCellCharLimit);
    return { rowIndex, row: truncated, size: estimateRowSize(truncated, rowIndex) };
  };
  const rows = await sampleRows(
    rowAt,
    firstPage.rowCount,
    Math.min(limits.maxOperatorResultCharLimit, MAX_OPERATOR_RESULT_CHARS)
  );
  return {
    resultMode: { type: "PaginationMode" },
    sampleTuples: rows.map(({ rowIndex, row }): IndexedTuple => [rowIndex, toTuple(row, columns)]),
    totalTuplesCount: firstPage.rowCount,
  };
}

/** The sample of a stored result the agent is shown. Its recorded output mode tells a visualization from a table. */
function collectOperatorResult(
  storedResult: StoredResult,
  readPage: ReadPage,
  limits: Pick<ExecuteWorkflowOptions, "maxOperatorResultCharLimit" | "maxOperatorResultCellCharLimit">
): Promise<OperatorResultSummary> {
  return storedResult.outputMode === SINGLE_SNAPSHOT_OUTPUT_MODE
    ? collectVisualization(readPage)
    : collectTable(readPage, limits);
}

// ---------------------------------------------------------------------------------------------
// From what the events told to the agent service's own execution model (types/execution).
// ---------------------------------------------------------------------------------------------

// A Python operator puts the whole error in `message`, its last line in `title` too. A Scala
// operator puts the error in `title`, and only its stack trace in `message`. So the title leads,
// unless the message already holds it. A title that the unit cut ends in "...".
function consoleErrorText({ title, message }: ConsoleMessageSummary): string {
  if (!message) return title;
  return message.includes(title.replace(/\.\.\.$/, "")) ? message : `${title}\n${message}`;
}

function summarizeOperator(
  stateInfo: ExecutionStateInfo,
  operatorId: string,
  resultSummary: OperatorResultSummary | undefined
): OperatorExecutionSummary {
  const consoleMessages = stateInfo.consoleMessages[operatorId] ?? [];
  const error = stateInfo.consoleErrors[operatorId];
  return {
    state: stateInfo.operatorStates[operatorId] ?? OperatorState.UNKNOWN,
    errorMessages: error ? [makeExecutionFailure(consoleErrorText(error), operatorId)] : [],
    ...(resultSummary ? { resultSummary } : {}),
    ...(consoleMessages.length > 0 ? { consoleMessages } : {}),
  };
}

function summarizeExecution(
  stateInfo: ExecutionStateInfo,
  termination: TerminationReason,
  targetOperatorIds: ReadonlyArray<string>,
  results: Readonly<Record<string, OperatorResultSummary>>,
  timeoutMs: number
): WorkflowExecutionSummary {
  if (termination === "timeout") {
    return {
      state: WorkflowExecutionState.KILLED,
      operators: {},
      errors: [makeExecutionFailure(`Timeout after ${wholeSeconds(timeoutMs)} seconds`, "")],
    };
  }

  // When an operator's error ended the execution, every operator that printed is reported, so
  // that a failure upstream of the operators asked about can be seen.
  const printingOperatorIds = termination === "consoleError" ? Object.keys(stateInfo.consoleMessages) : [];
  const operators = Object.fromEntries(
    [...new Set([...targetOperatorIds, ...printingOperatorIds])].map(operatorId => [
      operatorId,
      summarizeOperator(stateInfo, operatorId, results[operatorId]),
    ])
  );
  const operatorFailed = Object.values(operators).some(operator => operator.errorMessages.length > 0);
  const failed =
    termination === "consoleError" || (stateInfo.state === WorkflowExecutionState.COMPLETED && operatorFailed);
  return {
    state: failed ? WorkflowExecutionState.FAILED : stateInfo.state,
    operators,
    errors: stateInfo.fatalErrors,
  };
}
