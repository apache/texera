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

import { filter, firstValueFrom, map, merge, of, timeout, timer, type Observable } from "rxjs";
import {
  OperatorState,
  WorkflowExecutionState,
  WorkflowFatalErrorType,
  type IndexedTuple,
  type OperatorExecutionSummary,
  type OperatorResultSummary,
  type Tuple,
  type WorkflowExecutionSummary,
  type WorkflowFatalError,
} from "../types/execution";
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
  whenAborted,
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
 * each killed here, with the canvas's kill request. The unit only gets a time limit with the
 * request, for an execution this side can no longer kill.
 */

/** How long the unit gets to answer one request: to kill an execution, or to send a failed one's errors. */
const REQUEST_TIMEOUT_MS = 15_000;

// A timer set for longer than this, about 25 days, fires at once.
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

// The sample of a table never takes more, whatever the settings ask for.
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
  const timeoutMs = Math.min(options.timeoutMs, MAX_TIMEOUT_MS);
  const requestTimeoutMs = options.requestTimeoutMs ?? REQUEST_TIMEOUT_MS;
  const targetOperatorIds = request.logicalPlan.opsToViewResult ?? [];

  // The unit first sends what it holds of the last execution, for which it reads all its results.
  // That can take longer than the answer to one request, so this wait gets the execution's time.
  const connection = await WorkflowWebsocket.open(address, timeoutMs, options.abortSignal);
  try {
    // The time the unit takes to start the execution is part of the execution's time.
    const deadline = Date.now() + timeoutMs;
    // The unit's own limit is the longer one: while this side is connected, it kills the execution
    // itself and can tell why.
    const timeoutSeconds = wholeSeconds(timeoutMs + requestTimeoutMs);

    const started = await startExecution(
      connection,
      { ...request, timeoutSeconds },
      whenGivenUp(deadline, options.abortSignal)
    );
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
        `after ${wholeSeconds(timeoutMs)} seconds it was still waiting for other executions in the computing unit to finish`
      );
    }

    let results: Record<string, OperatorResultSummary> = {};
    if (termination === "terminalState") {
      const { state, executionId } = connection.getExecutionState();
      if (state === WorkflowExecutionState.COMPLETED && executionId !== undefined) {
        results = await collectResults(connection, address.userToken, executionId, targetOperatorIds, options);
      }
      // Asked for again: the unit reports an execution failed after it completed when it cannot
      // read the execution's results.
      if (connection.getExecutionState().state === WorkflowExecutionState.FAILED) {
        await awaitExecutionFailures(connection, requestTimeoutMs, options.abortSignal);
      }
    }
    return summarizeExecution(connection.getExecutionState(), termination, targetOperatorIds, results, timeoutMs);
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

/**
 * The two reasons to stop waiting that do not come from the unit: the execution's time has
 * passed, or the caller gave up.
 */
function whenGivenUp(deadline: number, abortSignal?: AbortSignal): Observable<"timeout" | "abort"> {
  const timedOut = timer(Math.max(0, deadline - Date.now())).pipe(map(() => "timeout" as const));
  return merge(timedOut, whenAborted(abortSignal));
}

/**
 * Sends the canvas's execute request and waits for the unit's answer, unless the caller stops
 * waiting first. The unit answers when it has started the execution, which can wait in its queue
 * until then. It also answers when the execution will never start: when it refused the request,
 * when the start failed, and when the execution lost its place in the queue.
 */
function startExecution(
  connection: WorkflowWebsocket,
  request: WorkflowExecuteRequest,
  givenUp: Observable<"timeout" | "abort">
): Promise<"started" | "timeout" | "abort"> {
  connection.send({ type: "WorkflowExecuteRequest", ...request });
  const started = connection.getEventStream().pipe(
    filter(event => event.type === "WorkflowExecuteResponse"),
    map(({ executionId, errorMessage }) => {
      if (executionId === undefined) {
        throw new ExecutionStartError(errorMessage);
      }
      return "started" as const;
    })
  );
  return firstValueFrom(merge(started, givenUp));
}

function reportedTermination(stateInfo: ExecutionStateInfo): TerminationReason | undefined {
  if (isTerminalState(stateInfo.state)) {
    return "terminalState";
  }
  return Object.keys(stateInfo.consoleErrors).length > 0 ? "consoleError" : undefined;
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
  return firstValueFrom(merge(reported, givenUp));
}

/**
 * The errors that made the execution fail. The unit keeps each request it refused beside them, as
 * a compilation error, whichever client sent it.
 */
function executionFailures(stateInfo: ExecutionStateInfo): WorkflowFatalError[] {
  return stateInfo.fatalErrors.filter(error => error.type.name === WorkflowFatalErrorType.EXECUTION_FAILURE);
}

/**
 * Waits for the errors of a failed execution, which the unit sends right after its state, in an
 * event of their own (the diff handler of WorkflowExecutionService in amber).
 */
async function awaitExecutionFailures(
  connection: WorkflowWebsocket,
  requestTimeoutMs: number,
  abortSignal?: AbortSignal
): Promise<void> {
  if (executionFailures(connection.getExecutionState()).length > 0) return;
  const failures = connection
    .getExecutionStateStream()
    .pipe(filter(stateInfo => executionFailures(stateInfo).length > 0));
  await firstValueFrom(
    merge(failures, whenAborted(abortSignal)).pipe(
      // A failure the unit gives no error for is still reported, as a failure without one.
      timeout({ first: requestTimeoutMs, with: () => of(undefined) })
    )
  );
  abortSignal?.throwIfAborted();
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

/** Reads one page of one stored result. Pages are counted from 1. */
type ReadPage = (pageIndex: number, pageSize: number) => Promise<StoredResultPage>;

/**
 * A sample of the result of each of these operators that stored one. Another execution deletes
 * these results when it starts. So when one has started, that is the reason given for a result that
 * is missing or cannot be read.
 */
async function collectResults(
  connection: WorkflowWebsocket,
  userToken: string,
  executionId: number,
  operatorIds: ReadonlyArray<string>,
  options: ExecuteWorkflowOptions
): Promise<Record<string, OperatorResultSummary>> {
  const results: Record<string, OperatorResultSummary> = {};
  try {
    const storedResults = await retrieveStoredResults(userToken, executionId, options.abortSignal);
    connection.throwIfReplaced();
    for (const operatorId of operatorIds) {
      // An operator's result is that of its first output port, the one the canvas shows.
      const storedResult = storedResults.find(result => result.operatorId === operatorId && result.portIndex === 0);
      if (storedResult) {
        const readPage: ReadPage = (pageIndex, pageSize) =>
          retrieveStoredResultPage(userToken, executionId, storedResult, pageIndex, pageSize, options.abortSignal);
        results[operatorId] = await collectOperatorResult(storedResult, readPage, options);
      }
    }
  } catch (error) {
    options.abortSignal?.throwIfAborted();
    connection.throwIfReplaced();
    throw error;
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
// further only when the limit asked for is lower. Either cut can split an emoji, and half of one is
// no valid text, for which the model's API refuses the whole request.
function truncateRowCells(row: ResultRow, maxCellChars: number): ResultRow {
  const truncate = (text: string) =>
    text.length > maxCellChars ? symmetricTruncateCellValue(text, maxCellChars) : text;
  return Object.fromEntries(
    Object.entries(row).map(([name, value]) => [
      name,
      typeof value === "string" ? truncate(value).toWellFormed() : value,
    ])
  );
}

// What a row takes of the character limit: the length of its JSON text with its index, and one
// for the separator.
function estimateRowSize(row: ResultRow, rowIndex: number): number {
  return JSON.stringify({ ...row, __row_index__: rowIndex }).length + 1;
}

interface SampledRow {
  readonly rowIndex: number;
  readonly row: ResultRow;
  readonly size: number;
}

/** The row at this index. If it has not been read yet, the page of `pageSize` rows that holds it is read. */
type RowAt = (rowIndex: number, pageSize: number) => Promise<SampledRow | undefined>;

/**
 * The rows of a table the agent is shown: those at its start that fit half of the character
 * limit, and those at its end that fit the other half. The first and the last row are always
 * among them, and the first row alone when it takes the whole limit.
 *
 * With thousands of columns one row fills a half, and a page of such rows takes many megabytes. So
 * the first row is read alone, the last one too when the first filled its half, and a page only
 * while a half has room.
 */
async function sampleRows(rowAt: RowAt, totalRows: number, maxResultChars: number): Promise<SampledRow[]> {
  const first = totalRows > 0 ? await rowAt(0, 1) : undefined;
  if (!first) {
    return [];
  }
  if (first.size >= maxResultChars) {
    return [first];
  }
  const frontLimit = Math.floor(maxResultChars / 2);
  const backLimit = frontLimit - TRUNCATION_NOTICE_SIZE;

  const front = [first];
  let frontSize = first.size;
  for (let rowIndex = 1; rowIndex < totalRows && frontSize < frontLimit; rowIndex++) {
    const row = await rowAt(rowIndex, RESULT_PAGE_SIZE);
    if (!row || frontSize + row.size > frontLimit) break;
    front.push(row);
    frontSize += row.size;
  }
  if (front.length === totalRows) {
    return front;
  }

  const last = await rowAt(totalRows - 1, first.size < frontLimit ? RESULT_PAGE_SIZE : 1);
  if (!last) {
    return front;
  }
  const back = [last];
  let backSize = last.size;
  for (let rowIndex = totalRows - 2; rowIndex >= front.length && backSize < backLimit; rowIndex--) {
    const row = await rowAt(rowIndex, RESULT_PAGE_SIZE);
    if (!row || backSize + row.size > backLimit) break;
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
  const firstRow = await readPage(1, 1);
  const columns = columnsOf(firstRow);
  const rowsRead = new Map<number, ResultRow>(firstRow.table.entries());
  const rowAt: RowAt = async (rowIndex, pageSize) => {
    if (!rowsRead.has(rowIndex)) {
      const pageIndex = Math.floor(rowIndex / pageSize) + 1;
      const page = await readPage(pageIndex, pageSize);
      page.table.forEach((row, index) => rowsRead.set((pageIndex - 1) * pageSize + index, row));
    }
    const row = rowsRead.get(rowIndex);
    if (!row) {
      return undefined;
    }
    const truncated = truncateRowCells(row, limits.maxOperatorResultCellCharLimit);
    return { rowIndex, row: truncated, size: estimateRowSize(truncated, rowIndex) };
  };
  const rows = await sampleRows(
    rowAt,
    firstRow.rowCount,
    Math.min(limits.maxOperatorResultCharLimit, MAX_OPERATOR_RESULT_CHARS)
  );
  return {
    resultMode: { type: "PaginationMode" },
    sampleTuples: rows.map(({ rowIndex, row }): IndexedTuple => [rowIndex, toTuple(row, columns)]),
    totalTuplesCount: firstRow.rowCount,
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

function summarizeOperator(
  stateInfo: ExecutionStateInfo,
  operatorId: string,
  resultSummary: OperatorResultSummary | undefined
): OperatorExecutionSummary {
  const consoleMessages = stateInfo.consoleMessages[operatorId] ?? [];
  const error = stateInfo.consoleErrors[operatorId];
  return {
    state: stateInfo.operatorStates[operatorId] ?? OperatorState.UNKNOWN,
    errorMessages: error ? [makeExecutionFailure(error.message || error.title, operatorId)] : [],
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
    errors: executionFailures(stateInfo),
  };
}
