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

import { afterEach, beforeEach, describe, expect, mock, spyOn, test } from "bun:test";
import { ExecutionStartError, executeWorkflow, type ExecuteWorkflowOptions } from "./workflow-execution";
import { ExecutionReplacedError, WorkflowWebsocketError, type WorkflowExecuteRequest } from "./workflow-websocket";
import {
  FakeComputingUnit,
  consoleEvent,
  consoleMessage,
  errorEvent,
  executeResponse,
  fatalError,
  queuedEvent,
  stateEvent,
  statisticsEvent,
} from "./computing-unit.test-utils";
import { FakeResultService } from "./result-service.test-utils";
import { getBackendConfig } from "./backend-api";
import { ConsoleMessageType, OperatorState, WorkflowExecutionState, WorkflowFatalErrorType } from "../types/execution";

let unit: FakeComputingUnit;
let resultService: FakeResultService;

beforeEach(() => {
  unit = new FakeComputingUnit();
  resultService = new FakeResultService();
  spyOn(globalThis, "fetch").mockImplementation(resultService.fetch as typeof fetch);
});

afterEach(() => {
  unit.stop();
  mock.restore();
});

function executeRequest(...targetOperatorIds: string[]): WorkflowExecuteRequest {
  return {
    executionName: "agent-execution",
    engineVersion: "1.0",
    logicalPlan: {
      operators: targetOperatorIds.map(operatorID => ({ operatorID, operatorType: "TestOp" })),
      links: [],
      opsToViewResult: targetOperatorIds,
      opsToReuseResult: [],
    },
    workflowSettings: { dataTransferBatchSize: 400 },
    emailNotificationEnabled: false,
    computingUnitId: 3,
  };
}

// Executes a plan whose one target is `op`, with limits no test reaches unless it sets its own.
function execute(options: Partial<ExecuteWorkflowOptions> = {}, request = executeRequest("op")) {
  return executeWorkflow(
    { executionEndpoint: unit.endpoint, workflowId: 7, computingUnitId: 3, userToken: "tok en" },
    request,
    {
      timeoutMs: 2000,
      maxOperatorResultCharLimit: 2000,
      maxOperatorResultCellCharLimit: 2000,
      requestTimeoutMs: 200,
      ...options,
    }
  );
}

// A table of `count` rows, each `{ v: "aaaa" }`. With its index a row is 30 characters of JSON,
// so it takes 31 of the character limit, and 32 from row 10 on.
function tableOf(count: number) {
  return { columns: ["v"], rows: Array.from({ length: count }, () => ({ v: "aaaa" })) };
}

async function sampledRowIndices(maxOperatorResultCharLimit: number): Promise<number[]> {
  const summary = await execute({ maxOperatorResultCharLimit });
  return summary.operators.op.resultSummary!.sampleTuples.map(([rowIndex]) => rowIndex);
}

// The pages asked for so far, in order, each as its index and its size.
function pagesRead(): [number, number][] {
  return resultService.pagesRead.map(page => [page.pageIndex, page.pageSize]);
}

// Calls `callback` once, right before the Result Service answers the first request whose address has `part` in it.
function beforeResultServiceAnswers(part: string, callback: () => void | Promise<void>): void {
  let called = false;
  spyOn(globalThis, "fetch").mockImplementation((async (input: string, init?: RequestInit) => {
    if (!called && String(input).includes(part)) {
      called = true;
      await callback();
    }
    return resultService.fetch(input, init);
  }) as typeof fetch);
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

describe("executeWorkflow - an execution that completes", () => {
  test("opens the unit's workflow websocket for the workflow, the unit and the user", async () => {
    unit.executes(stateEvent("Completed"));

    await execute();

    const url = new URL(unit.urls[0]);
    expect(url.pathname).toBe("/wsapi/workflow-websocket");
    expect(Object.fromEntries(url.searchParams)).toEqual({ wid: "7", cuid: "3", "access-token": "tok en" });
  });

  test("sends the canvas's execute request with everything it was given, and a time limit for the unit", async () => {
    unit.executes(stateEvent("Completed"));
    const request = { ...executeRequest("op"), warehouseId: 42 };

    await execute({ timeoutMs: 4000, requestTimeoutMs: 1500 }, request);

    // Longer than its own limit by the time of one request, in whole seconds, rounded up.
    expect(unit.requestsOfType("WorkflowExecuteRequest")).toEqual([
      { type: "WorkflowExecuteRequest", ...request, timeoutSeconds: 6 },
    ]);
  });

  test("reports the target's state, its console messages and its rows", async () => {
    resultService.results.op = {
      columns: ["name", "count", "ok", "missing", "nested"],
      rows: [{ name: "apple", count: 3, ok: true, missing: null, nested: { k: 1 } }],
    };
    unit.executes(
      stateEvent("Running"),
      consoleEvent("op", consoleMessage("PRINT", "WARNING: slow", "details")),
      statisticsEvent({ op: "Completed", upstream: "Completed" }),
      stateEvent("Completed")
    );

    const summary = await execute();

    expect(summary).toEqual({
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        op: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          consoleMessages: [{ msgType: ConsoleMessageType.PRINT, title: "WARNING: slow", message: "details" }],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            // Every cell arrives as text under a column typed "string".
            sampleTuples: [
              [
                0,
                {
                  schema: {
                    attributes: ["name", "count", "ok", "missing", "nested"].map(attributeName => ({
                      attributeName,
                      attributeType: "string",
                    })),
                  },
                  fields: ["apple", "3", "true", null, '{"k":1}'],
                },
              ],
            ],
            totalTuplesCount: 1,
          },
        },
      },
      errors: [],
    });
  });

  test("reads the rows from the Result Service, for the execution the unit started and for the user", async () => {
    unit.executionId = 57;
    resultService.executionId = 57;
    resultService.results.op = tableOf(1);
    unit.executes(stateEvent("Completed"));

    await execute();

    expect(resultService.urls.map(url => url.origin)).toEqual(Array(2).fill(getBackendConfig().resultEndpoint));
    expect(resultService.urls.map(url => url.pathname + url.search)).toEqual([
      "/api/results/executions/57",
      "/api/results/executions/57/operators/op/pages?port=0&pageIndex=1&pageSize=1",
    ]);
    expect(resultService.authorizations).toEqual(["Bearer tok en", "Bearer tok en"]);
  });

  test("reports an execution that ended before the unit answered the request that started it", async () => {
    resultService.results.op = tableOf(2);
    // The engine runs on while the unit still finishes the start.
    unit.onExecute = () => {
      unit.send(stateEvent("Initializing"));
      unit.send(stateEvent("Initializing"));
      unit.send(stateEvent("Running"));
      unit.send(stateEvent("Completed"));
      unit.send(executeResponse({ executionId: 1 }));
    };

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(2);
  });

  test("reads the result of a target's first output port", async () => {
    resultService.results.op = { ...tableOf(4), portIndex: 1 };
    unit.executes(stateEvent("Completed"));

    const summary = await execute();

    expect(summary.operators.op.resultSummary).toBeUndefined();
    expect(resultService.pagesRead).toEqual([]);
  });

  test("does not kill an execution that ended by itself", async () => {
    unit.executes(stateEvent("Running"), stateEvent("Completed"));

    await execute();

    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("reports a target that stored no result without a result", async () => {
    unit.executes(statisticsEvent({ op: "Completed" }), stateEvent("Completed"));

    const summary = await execute();

    expect(summary.operators.op).toEqual({ state: OperatorState.COMPLETED, errorMessages: [] });
  });

  test("reports a table without rows as a result with no sample", async () => {
    resultService.results.op = tableOf(0);
    unit.executes(stateEvent("Completed"));

    const summary = await execute();

    expect(summary.operators.op.resultSummary).toEqual({
      resultMode: { type: "PaginationMode" },
      sampleTuples: [],
      totalTuplesCount: 0,
    });
  });

  test("reports every target of the plan, and no other operator", async () => {
    resultService.results.a = tableOf(1);
    resultService.results.b = tableOf(2);
    unit.executes(
      consoleEvent("upstream", consoleMessage("PRINT", "hello")),
      statisticsEvent({ a: "Completed", b: "Completed", upstream: "Completed" }),
      stateEvent("Completed")
    );

    const summary = await execute({}, executeRequest("a", "b"));

    expect(Object.keys(summary.operators)).toEqual(["a", "b"]);
    expect(summary.operators.a.resultSummary?.totalTuplesCount).toBe(1);
    expect(summary.operators.b.resultSummary?.totalTuplesCount).toBe(2);
  });

  test("does not take the execution the unit held before for the one it started", async () => {
    unit.replay = [
      stateEvent("Failed"),
      errorEvent(fatalError("an earlier failure")),
      consoleEvent("op", consoleMessage("ERROR", "an earlier error")),
      statisticsEvent({ op: "Failed" }),
    ];
    unit.executionId = 41;
    resultService.executionId = 41;
    resultService.results.op = tableOf(1);
    unit.executes(statisticsEvent({ op: "Completed" }), stateEvent("Completed"));

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.errors).toEqual([]);
    expect(summary.operators.op.errorMessages).toEqual([]);
    expect(summary.operators.op.consoleMessages).toBeUndefined();
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(1);
  });

  test("reads the unit's READY state, which it writes as Initializing, and any state it does not know", async () => {
    unit.executes(statisticsEvent({ a: "Initializing", b: "Sleeping" }), stateEvent("Completed"));

    const summary = await execute({}, executeRequest("a", "b", "c"));

    expect(summary.operators.a.state).toBe(OperatorState.READY);
    expect(summary.operators.b.state).toBe(OperatorState.UNKNOWN);
    // The unit reported nothing on c.
    expect(summary.operators.c.state).toBe(OperatorState.UNKNOWN);
  });

  test("ignores the events it has no use for", async () => {
    unit.executes(
      { type: "RegionUpdateEvent", regions: [] },
      { type: "ExecutionDurationUpdateEvent", duration: 12, isRunning: true },
      { anything: "without a type" } as never,
      stateEvent("Completed")
    );

    expect((await execute()).state).toBe(WorkflowExecutionState.COMPLETED);
  });
});

describe("executeWorkflow - the sample of a table", () => {
  beforeEach(() => {
    unit.executes(stateEvent("Completed"));
  });

  test("keeps every row when they fit half of the character limit", async () => {
    resultService.results.op = tableOf(3);

    expect(await sampledRowIndices(2000)).toEqual([0, 1, 2]);
  });

  test("keeps the rows at the start that fit half the limit and those at the end that fit the rest", async () => {
    resultService.results.op = tableOf(20);

    // Half of 200 is 100: rows 0 to 2 take 93, and row 3 would make it 124. The back half keeps
    // 50 free, which leaves 50: row 19 takes 32, and row 18 would make it 64.
    expect(await sampledRowIndices(200)).toEqual([0, 1, 2, 19]);
  });

  test("keeps a row that fills the front half exactly, and not one that passes it by a character", async () => {
    resultService.results.op = tableOf(5);

    // Rows 0 and 1 take 62.
    expect(await sampledRowIndices(124)).toEqual([0, 1, 4]);
    expect(await sampledRowIndices(123)).toEqual([0, 4]);
  });

  test("leaves a gap only where rows do not fit: the back half takes what the front half left", async () => {
    resultService.results.op = tableOf(6);

    // Half of 240 is 120: rows 0 to 2 take 93. The back half has 70: rows 5 and 4 take 62.
    expect(await sampledRowIndices(240)).toEqual([0, 1, 2, 4, 5]);
  });

  test("always keeps the last row, however little is left for it", async () => {
    resultService.results.op = tableOf(5);

    // Half of 32 is 16, less than the first row takes, and nothing is left for the back half.
    expect(await sampledRowIndices(32)).toEqual([0, 4]);
  });

  test("keeps the first row alone when it takes the whole limit", async () => {
    resultService.results.op = tableOf(5);

    expect(await sampledRowIndices(31)).toEqual([0]);
  });

  test("reads the first row alone, and then only the pages its sample needs", async () => {
    resultService.results.op = tableOf(250);

    expect(await sampledRowIndices(200)).toEqual([0, 1, 2, 249]);
    expect(pagesRead()).toEqual([
      [1, 1],
      [1, 100],
      [3, 100],
    ]);
  });

  test("reads page after page while the rows fit", async () => {
    resultService.results.op = tableOf(250);

    expect(await sampledRowIndices(100_000)).toEqual(Array.from({ length: 250 }, (_, rowIndex) => rowIndex));
    expect(pagesRead()).toEqual([
      [1, 1],
      [1, 100],
      [2, 100],
      [3, 100],
    ]);
  });

  test("reads no page of a table whose first row takes the whole limit, and none of one with a single row", async () => {
    resultService.results.op = tableOf(250);
    expect(await sampledRowIndices(31)).toEqual([0]);
    expect(pagesRead()).toEqual([[1, 1]]);

    resultService.results.op = tableOf(1);
    expect(await sampledRowIndices(2000)).toEqual([0]);
    expect(pagesRead().slice(1)).toEqual([[1, 1]]);
  });

  test("reads the last row alone as well when the first one fills its half", async () => {
    resultService.results.op = tableOf(250);

    // Half of 62 is 31, which the first row takes.
    expect(await sampledRowIndices(62)).toEqual([0, 249]);
    expect(pagesRead()).toEqual([
      [1, 1],
      [250, 1],
    ]);
  });

  test("reads the last page after a first row that fills its half when the rows at the end are short", async () => {
    const table = tableOf(250);
    resultService.results.op = { ...table, rows: [{ v: "a".repeat(150) }, ...table.rows.slice(1)] };

    // Half of 240 is 120, less than the first row takes. The back half has 70: rows 249 and 248 take 66.
    expect(await sampledRowIndices(240)).toEqual([0, 248, 249]);
    expect(pagesRead()).toEqual([
      [1, 1],
      [250, 1],
      [3, 100],
    ]);
  });

  test("keeps the rows it got when the Result Service has fewer than it counted", async () => {
    resultService.results.op = { ...tableOf(3), rowCount: 5 };

    expect(await sampledRowIndices(2000)).toEqual([0, 1, 2]);
  });

  test("never takes more than 100,000 characters, whatever limit is asked for", async () => {
    resultService.results.op = tableOf(5000);

    // 5000 rows take about 170,000 characters, so without the cap a limit this large keeps them all.
    const rowIndices = await sampledRowIndices(10_000_000);

    expect(rowIndices.length).toBeGreaterThan(2500);
    expect(rowIndices.length).toBeLessThan(3200);
    expect(rowIndices[0]).toBe(0);
    expect(rowIndices.at(-1)).toBe(4999);
  });

  test("reports the table's whole row count beside the sample", async () => {
    resultService.results.op = tableOf(20);

    const summary = await execute({ maxOperatorResultCharLimit: 200 });

    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(20);
  });

  test("keeps the columns in the order of the result's schema, also one that is named like a number", async () => {
    resultService.results.op = { columns: ["name", "2019"], rows: [{ name: "a", "2019": 5 }] };

    const summary = await execute();

    const [, tuple] = summary.operators.op.resultSummary!.sampleTuples[0];
    expect(tuple.schema.attributes.map(attribute => attribute.attributeName)).toEqual(["name", "2019"]);
    expect(tuple.fields).toEqual(["a", "5"]);
  });

  test("gives a column the row has no value for as null", async () => {
    resultService.results.op = { columns: ["a", "b"], rows: [{ a: "x" }] };

    const summary = await execute();

    expect(summary.operators.op.resultSummary?.sampleTuples[0][1].fields).toEqual(["x", null]);
  });

  test("cuts a text cell longer than the cell limit from its middle", async () => {
    resultService.results.op = { columns: ["text", "n"], rows: [{ text: "abcdefghij".repeat(6), n: 1234567890123 }] };

    const summary = await execute({ maxOperatorResultCellCharLimit: 30 });

    // 30 characters less the 17 of the notice leave 13, so 6 from each end. A number is left whole.
    expect(summary.operators.op.resultSummary?.sampleTuples[0][1].fields).toEqual([
      "abcdef...[truncated]...efghij",
      "1234567890123",
    ]);
  });

  test("leaves no half of an emoji where a text cell was cut, here or by the Result Service", async () => {
    // An emoji is two characters here, of which the preview has the first only.
    const preview = "abc\u{1F600}".slice(0, 4);
    resultService.results.op = { columns: ["cut", "preview"], rows: [{ cut: "abc\u{1F600}defghij", preview }] };

    const summary = await execute({ maxOperatorResultCellCharLimit: 4 });

    expect(summary.operators.op.resultSummary?.sampleTuples[0][1].fields).toEqual(["abc\uFFFD", "abc\uFFFD"]);
  });

  test("cuts a text cell at the cell limit when the limit has no room for the notice", async () => {
    resultService.results.op = { columns: ["text"], rows: [{ text: "abcdefghij".repeat(6) }] };

    const summary = await execute({ maxOperatorResultCellCharLimit: 10 });

    expect(summary.operators.op.resultSummary?.sampleTuples[0][1].fields).toEqual(["abcdefghij"]);
  });
});

describe("executeWorkflow - a visualization", () => {
  const html = `<div>${"x".repeat(300)}</div>`;
  // A visualization's port is recorded with the single snapshot mode, and the Result Service sends its rows whole.
  const visualizationOf = (...contents: string[]) => ({
    columns: ["html-content"],
    rows: contents.map(content => ({ "html-content": content })),
    outputMode: "SINGLE_SNAPSHOT",
  });

  beforeEach(() => {
    unit.executes(stateEvent("Completed"));
  });

  test("reports a result recorded as a single snapshot as a visualization, with its content whole", async () => {
    resultService.results.op = visualizationOf(html);

    const summary = await execute();

    expect(summary.operators.op.resultSummary).toEqual({
      resultMode: { type: "SetSnapshotMode" },
      sampleTuples: [
        [0, { schema: { attributes: [{ attributeName: "html-content", attributeType: "string" }] }, fields: [html] }],
      ],
      totalTuplesCount: 1,
    });
  });

  test("does not limit a visualization's content by the character limits", async () => {
    resultService.results.op = visualizationOf(html);

    const summary = await execute({ maxOperatorResultCharLimit: 40, maxOperatorResultCellCharLimit: 20 });

    expect(summary.operators.op.resultSummary?.sampleTuples[0][1].fields).toEqual([html]);
  });

  test("takes the last row of a visualization that stored several, the one a view draws", async () => {
    resultService.results.op = visualizationOf("first", "second", html);

    const summary = await execute();

    expect(
      summary.operators.op.resultSummary?.sampleTuples.map(([rowIndex, tuple]) => [rowIndex, tuple.fields])
    ).toEqual([[2, [html]]]);
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(3);
    expect(pagesRead()).toEqual([
      [1, 1],
      [3, 1],
    ]);
  });

  test("reports a visualization that stored no row as a result with no sample", async () => {
    resultService.results.op = visualizationOf();

    const summary = await execute();

    expect(summary.operators.op.resultSummary).toEqual({
      resultMode: { type: "SetSnapshotMode" },
      sampleTuples: [],
      totalTuplesCount: 0,
    });
  });

  test("keeps a table with a visualization's column a table: the recorded mode decides, not the column", async () => {
    resultService.results.op = { columns: ["html-content"], rows: [{ "html-content": html }] };

    const summary = await execute({ maxOperatorResultCellCharLimit: 30 });

    expect(summary.operators.op.resultSummary?.resultMode).toEqual({ type: "PaginationMode" });
    expect(summary.operators.op.resultSummary?.sampleTuples[0][1].fields).toEqual(["<div>x...[truncated]...</div>"]);
  });

  test("takes a result with no recorded mode for a table", async () => {
    resultService.results.op = { ...tableOf(2), outputMode: null };

    const summary = await execute();

    expect(summary.operators.op.resultSummary?.resultMode).toEqual({ type: "PaginationMode" });
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(2);
  });
});

describe("executeWorkflow - an execution that fails", () => {
  test("kills an execution in which an operator printed an error, and reports it failed", async () => {
    unit.executes(
      stateEvent("Running"),
      consoleEvent("upstream", consoleMessage("PRINT", "reading")),
      consoleEvent("udf", consoleMessage("ERROR", "ValueError: no bananas", "Traceback ...\nValueError: no bananas")),
      statisticsEvent({ op: "Running", udf: "Paused", upstream: "Completed" })
    );

    const summary = await execute();

    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.errors).toEqual([]);
    // The target, and every operator that printed.
    expect(Object.keys(summary.operators).sort()).toEqual(["op", "udf", "upstream"]);
    expect(summary.operators.op.errorMessages).toEqual([]);
    expect(summary.operators.upstream.errorMessages).toEqual([]);
    // A Python operator puts the whole error in the message.
    expect(summary.operators.udf.errorMessages).toMatchObject([
      {
        type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
        message: "Traceback ...\nValueError: no bananas",
        operatorId: "udf",
      },
    ]);
  });

  test("takes an operator's error from the message, for the unit cuts a long title", async () => {
    const error = `ValueError: ${"x".repeat(150)}`;
    const traceback = `Traceback (most recent call last):\n  File "udf.py", line 7\n${error}`;
    unit.executes(consoleEvent("op", consoleMessage("ERROR", `${error.slice(0, 97)}...`, traceback)));

    const summary = await execute();

    expect(summary.operators.op.errorMessages[0].message).toBe(traceback);
  });

  test("reports the first of an operator's errors, also when the operator printed on until it was killed", async () => {
    unit.executes(consoleEvent("op", consoleMessage("ERROR", "", "first")));
    // The operator's other workers print on until the request to kill reaches them.
    unit.onKill = () => {
      unit.send(consoleEvent("op", consoleMessage("ERROR", "", "second")));
      for (let index = 0; index < 100; index++) {
        unit.send(consoleEvent("op", consoleMessage("PRINT", `line ${index}`)));
      }
      unit.send(stateEvent("Killed"));
    };

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.operators.op.errorMessages.map(error => error.message)).toEqual(["first"]);
    expect(summary.operators.op.consoleMessages).toHaveLength(100);
  });

  test("does not read results of an execution that did not complete", async () => {
    resultService.results.op = tableOf(3);
    unit.executes(consoleEvent("op", consoleMessage("ERROR", "boom")));

    const summary = await execute();

    expect(resultService.urls).toEqual([]);
    expect(summary.operators.op.resultSummary).toBeUndefined();
  });

  test("reports the errors of an execution the unit reports failed, which follow its state", async () => {
    // A plan that does not compile: the unit starts the execution, which has failed by then.
    unit.onExecute = () => {
      unit.send(stateEvent("Initializing"));
      unit.send(stateEvent("Failed"));
      unit.send(executeResponse({ executionId: 1 }));
      setTimeout(() => unit.send(errorEvent(fatalError("nope is not contained in the schema"))), 30);
    };

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.errors).toMatchObject([
      {
        type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
        timestamp: { seconds: 1797644128, nanos: 878000000 },
        message: "nope is not contained in the schema",
      },
    ]);
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("reports an execution the unit reports failed without an error, once the error did not come in time", async () => {
    unit.executes(stateEvent("Failed"));

    const summary = await execute({ requestTimeoutMs: 50 });

    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.errors).toEqual([]);
  });

  test("waits for the execution's own failure, and leaves out a request of another client that the unit refused", async () => {
    const refused = fatalError("User does not have write access", "COMPILATION_ERROR");
    unit.onExecute = () => {
      unit.startExecution();
      unit.send(errorEvent(refused));
      unit.send(stateEvent("Failed"));
      setTimeout(() => unit.send(errorEvent(refused, fatalError("division by zero"))), 30);
    };

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.errors.map(error => error.message)).toEqual(["division by zero"]);
  });

  test("takes an error of a type it does not know for an execution failure", async () => {
    unit.executes(stateEvent("Failed"), errorEvent(fatalError("odd", "SOMETHING_NEW")));

    const summary = await execute();

    expect(summary.errors.map(error => [error.message, error.type.name])).toEqual([
      ["odd", WorkflowFatalErrorType.EXECUTION_FAILURE],
    ]);
  });

  test("reports the failure of an execution that the unit reports failed after it completed", async () => {
    resultService.results.op = tableOf(1);
    unit.executes(stateEvent("Completed"));
    // The unit reads the results once more when an execution completes, which is what fails here.
    beforeResultServiceAnswers("/pages", async () => {
      unit.send(stateEvent("Failed"));
      unit.send(errorEvent(fatalError("the results cannot be read")));
      await sleep(30);
    });

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.errors.map(error => error.message)).toEqual(["the results cannot be read"]);
  });

  test("does not take an error of the execution before it for its own", async () => {
    unit.replay = [stateEvent("Running")];
    unit.onExecute = () => {
      unit.send(stateEvent("Initializing"));
      // The unit tears the execution before down only now, and its operator prints until then.
      unit.send(consoleEvent("op", consoleMessage("ERROR", "of the execution before")));
      unit.send(stateEvent("Initializing"));
      unit.send(executeResponse({ executionId: 1 }));
      unit.send(stateEvent("Completed"));
    };

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("reports an execution that completed although a target printed an error as failed", async () => {
    resultService.results.op = tableOf(1);
    unit.executes(stateEvent("Completed"));
    // After the terminal state, so that the error is not what ends the wait.
    beforeResultServiceAnswers("/pages", async () => {
      unit.send(consoleEvent("op", consoleMessage("ERROR", "late error")));
      await sleep(30);
    });

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.operators.op.errorMessages[0].message).toBe("late error");
  });

  test("leaves out console messages of a type it does not know", async () => {
    unit.executes(
      consoleEvent("op", consoleMessage("SOMETHING_NEW", "x"), consoleMessage("PRINT", "kept")),
      stateEvent("Completed")
    );

    const summary = await execute();

    expect(summary.operators.op.consoleMessages).toEqual([
      { msgType: ConsoleMessageType.PRINT, title: "kept", message: "" },
    ]);
  });
});

describe("executeWorkflow - time and cancellation", () => {
  test("kills an execution that outlasts its time and reports the timeout in whole seconds, rounded up", async () => {
    unit.executes(stateEvent("Running"), statisticsEvent({ op: "Running" }));

    const summary = await execute({ timeoutMs: 1100 });

    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
    expect(summary.state).toBe(WorkflowExecutionState.KILLED);
    expect(summary.operators).toEqual({});
    expect(summary.errors.map(error => error.message)).toEqual(["Timeout after 2 seconds"]);
  });

  test("kills the execution when the caller gives up, and fails with the caller's reason", async () => {
    unit.executes(stateEvent("Running"));
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 50);

    const failure = await execute({ abortSignal: controller.signal }).catch(error => error);

    expect(failure.name).toBe("AbortError");
    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
  });

  test("fails with the caller's reason although the unit does not confirm that it killed the execution", async () => {
    unit.executes(stateEvent("Running"));
    unit.onKill = () => {};
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 50);

    const failure = await execute({ abortSignal: controller.signal, requestTimeoutMs: 50 }).catch(error => error);

    expect(failure.name).toBe("AbortError");
    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
  });

  test("takes a limit longer than a timer can hold for the longest one", async () => {
    unit.executes(stateEvent("Running"));
    setTimeout(() => unit.send(stateEvent("Completed")), 50);

    const summary = await execute({ timeoutMs: 2 ** 40 });

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(unit.requestsOfType("WorkflowExecuteRequest")[0].timeoutSeconds).toBe(Math.ceil((2 ** 31 - 1 + 200) / 1000));
  });

  test("stops waiting for a failed execution's errors when the caller gives up", async () => {
    unit.executes(stateEvent("Failed"));
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 50);

    const failure = await execute({ abortSignal: controller.signal, requestTimeoutMs: 1500 }).catch(error => error);

    expect(failure.name).toBe("AbortError");
  });

  test("stops waiting for the unit to start the execution when the caller gives up, and kills it", async () => {
    // The unit takes the request and reports nothing more: it is still starting the execution.
    unit.onExecute = () => unit.send(stateEvent("Initializing"));
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 50);

    const failure = await execute({ abortSignal: controller.signal }).catch(error => error);

    expect(failure.name).toBe("AbortError");
    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
  });

  test("stops at once when the caller gives up while the connection opens, and sends no request", async () => {
    // The unit still sends what it holds. A request to execute would replace the execution it holds.
    unit.endsReplay = false;
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 50);

    const failure = await execute({ abortSignal: controller.signal }).catch(error => error);

    expect(failure.name).toBe("AbortError");
    await sleep(50);
    expect(unit.urls).toHaveLength(1);
    expect(unit.requests).toEqual([]);
    expect(unit.connectionCount).toBe(0);
  });

  test("kills the execution when its time passes while the unit is still starting it", async () => {
    unit.onExecute = () => unit.send(stateEvent("Initializing"));

    const summary = await execute({ timeoutMs: 100 });

    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
    expect(summary.state).toBe(WorkflowExecutionState.KILLED);
    expect(summary.errors.map(error => error.message)).toEqual(["Timeout after 1 seconds"]);
  });

  test("stops reading results when the caller gives up, and kills nothing: the execution is over", async () => {
    resultService.results.op = tableOf(1);
    unit.executes(stateEvent("Completed"));
    const controller = new AbortController();
    spyOn(globalThis, "fetch").mockImplementation((async (input: string, init?: RequestInit) => {
      controller.abort();
      return resultService.fetch(input, init);
    }) as typeof fetch);

    const failure = await execute({ abortSignal: controller.signal }).catch(error => error);

    expect(failure.name).toBe("AbortError");
    expect(resultService.urls).toHaveLength(1);
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("starts nothing when the caller has already given up", async () => {
    const controller = new AbortController();
    controller.abort();

    const failure = await execute({ abortSignal: controller.signal }).catch(error => error);

    expect(failure.name).toBe("AbortError");
    expect(unit.urls).toEqual([]);
  });

  test("closes its connection when it is done, and when it fails", async () => {
    unit.executes(stateEvent("Completed"));
    await execute();
    unit.onExecute = () => unit.send(executeResponse({ errorMessage: "refused" }));
    await execute().catch(() => {});
    await sleep(50);

    expect(unit.urls).toHaveLength(2);
    expect(unit.connectionCount).toBe(0);
  });
});

describe("executeWorkflow - a unit that keeps the execution in its queue", () => {
  test("waits for the unit to start the execution, for longer than one request may take", async () => {
    resultService.results.op = tableOf(1);
    const busyUnit = unit;
    busyUnit.onExecute = () => {
      busyUnit.send(queuedEvent(2));
      busyUnit.send(queuedEvent(1));
      setTimeout(() => {
        busyUnit.startExecution();
        busyUnit.send(stateEvent("Completed"));
      }, 150);
    };

    const summary = await execute({ requestTimeoutMs: 50 });

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(1);
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("does not take the end of the execution before it for its own", async () => {
    unit.replay = [stateEvent("Running")];
    unit.onExecute = () => {
      unit.send(stateEvent("Killed"));
      unit.send(queuedEvent(1));
      unit.startExecution();
      unit.send(stateEvent("Completed"));
    };

    expect((await execute()).state).toBe(WorkflowExecutionState.COMPLETED);
  });

  test("fails at once when the execution is stopped in the queue, and has nothing to kill", async () => {
    unit.onExecute = () => {
      unit.send(queuedEvent(1));
      // Stop was pressed on a canvas: the unit takes the execution out of its queue.
      unit.send(stateEvent("Killed"));
      unit.send(executeResponse({ errorMessage: "the run was stopped while it waited in the queue" }));
    };

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(ExecutionStartError);
    expect(failure.message).toBe(
      "The computing unit did not start the execution: the run was stopped while it waited in the queue"
    );
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("fails at once when a newer execution takes its place in the queue, and leaves that one alone", async () => {
    unit.onExecute = () => {
      unit.send(queuedEvent(1));
      // Run was pressed on a canvas: the newer execution is in the queue now, at the same place.
      unit.send(executeResponse({ errorMessage: "a newer run took this run's place" }));
      unit.send(queuedEvent(1));
    };

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(ExecutionStartError);
    expect(failure.message).toBe("The computing unit did not start the execution: a newer run took this run's place");
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("takes the execution out of the queue when its time passes there, and tells that it never started", async () => {
    unit.onExecute = () => unit.send(queuedEvent(1));

    const failure = await execute({ timeoutMs: 100 }).catch(error => error);

    expect(failure).toBeInstanceOf(ExecutionStartError);
    expect(failure.message).toBe(
      "The computing unit did not start the execution: " +
        "after 1 seconds it was still waiting for other executions in the computing unit to finish"
    );
    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
  });

  test("takes the execution out of the queue when the caller gives up", async () => {
    unit.onExecute = () => unit.send(queuedEvent(1));
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 50);

    const failure = await execute({ abortSignal: controller.signal }).catch(error => error);

    expect(failure.name).toBe("AbortError");
    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
  });
});

describe("executeWorkflow - a unit that does not answer as expected", () => {
  test("fails when the unit cannot be reached", async () => {
    unit.stop();

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe("The connection to the computing unit failed");
  });

  test("fails when the unit does not send the state it holds in the time of an execution", async () => {
    unit.endsReplay = false;

    const failure = await execute({ timeoutMs: 50 }).catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe("The computing unit did not answer the new connection in time");
  });

  test("gives a unit that is slow to send what it holds the time of an execution, not that of one request", async () => {
    // The unit reads all results it holds before it ends the replay.
    unit.endsReplay = false;
    setTimeout(() => unit.send({ type: "ClusterStatusUpdateEvent", numWorkers: 1 }), 150);
    unit.executes(stateEvent("Completed"));

    expect((await execute({ requestTimeoutMs: 50 })).state).toBe(WorkflowExecutionState.COMPLETED);
  });

  test("fails with the unit's reason when it refuses the request", async () => {
    const reason = "java.lang.IllegalStateException: User does not have write access";
    unit.onExecute = () => {
      unit.send(errorEvent(fatalError("an error the unit already held"), fatalError(reason, "COMPILATION_ERROR")));
      unit.send(executeResponse({ errorMessage: reason }));
    };

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(ExecutionStartError);
    expect(failure.message).toBe(
      "The computing unit did not start the execution: java.lang.IllegalStateException: User does not have write access"
    );
  });

  test("fails with the unit's reason when it takes the request and then cannot start the execution", async () => {
    unit.onExecute = () => {
      unit.send(stateEvent("Initializing"));
      unit.send(errorEvent(fatalError("the warehouse is not available", "COMPILATION_ERROR")));
      unit.send(executeResponse({ errorMessage: "the warehouse is not available" }));
    };

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(ExecutionStartError);
    expect(failure.message).toBe("The computing unit did not start the execution: the warehouse is not available");
    // There is no execution of this request to kill, and the one before it is not this request's.
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("starts although an execution the unit already held reports once more first", async () => {
    unit.onExecute = () => {
      unit.send(stateEvent("Paused"));
      unit.startExecution();
      unit.send(stateEvent("Completed"));
    };

    expect((await execute()).state).toBe(WorkflowExecutionState.COMPLETED);
  });

  test("does not take the failure of the execution it replaces for a refusal of its own", async () => {
    unit.replay = [stateEvent("Running")];
    unit.onExecute = () => {
      unit.send(stateEvent("Failed"));
      unit.send(errorEvent(fatalError("the execution before failed")));
      unit.startExecution();
      unit.send(stateEvent("Completed"));
    };

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.errors).toEqual([]);
  });

  test("gives a unit that is slow to start the execution the execution's time, not that of one request", async () => {
    resultService.results.op = tableOf(1);
    // The unit takes the request, and holds the new execution only after longer than a request may take.
    const slowUnit = unit;
    slowUnit.onExecute = () => {
      slowUnit.send(stateEvent("Initializing"));
      setTimeout(() => {
        slowUnit.send(stateEvent("Initializing"));
        slowUnit.send(executeResponse({ executionId: 1 }));
        slowUnit.send(stateEvent("Completed"));
      }, 150);
    };

    const summary = await execute({ requestTimeoutMs: 50 });

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(1);
  });

  test("reports the timeout when the unit answers neither the request to execute nor the one to kill", async () => {
    unit.onKill = () => {};

    const summary = await execute({ timeoutMs: 100, requestTimeoutMs: 50 });

    // The request to execute may still be taken, so the one to kill follows it.
    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
    expect(summary.state).toBe(WorkflowExecutionState.KILLED);
    expect(summary.errors.map(error => error.message)).toEqual(["Timeout after 1 seconds"]);
  });

  test("fails when the unit closes the connection while the execution is going", async () => {
    unit.executes(stateEvent("Running"));
    setTimeout(() => unit.closeConnections(), 50);

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe("The computing unit closed the connection");
  });

  test("fails when the unit sends an event it cannot read", async () => {
    unit.executes(stateEvent("Running"), { type: "WorkflowErrorEvent", fatalErrors: "not a list" });

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe(
      "The computing unit sent an event that cannot be read (fatalErrors: Expected array, received string)"
    );
  });

  test("fails when the unit sends something that is not JSON", async () => {
    unit.onExecute = () => unit.send("<html>502 Bad Gateway</html>");

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toStartWith("The computing unit sent an event that cannot be read (");
  });

  test("fails when another execution of the workflow starts and replaces the one it started", async () => {
    resultService.results.op = tableOf(1);
    // The second execution goes on to complete: its result is not this request's.
    unit.executes(stateEvent("Running"), stateEvent("Initializing"), stateEvent("Running"), stateEvent("Completed"));

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(ExecutionReplacedError);
    expect(failure.message).toBe(
      "Another execution of this workflow started on the computing unit and replaced this one"
    );
    // Killing now would kill the other execution.
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });

  test("reports the operator's error although the unit does not confirm that it killed the execution", async () => {
    unit.executes(consoleEvent("op", consoleMessage("ERROR", "boom")));
    unit.onKill = () => {};

    const summary = await execute({ requestTimeoutMs: 50 });

    expect(unit.requestsOfType("WorkflowKillRequest")).toHaveLength(1);
    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.operators.op.errorMessages.map(error => error.message)).toEqual(["boom"]);
  });

  test("fails when another execution starts before the one it started has reported that it runs", async () => {
    // Without the unit's answer to the request, the other execution would pass for this one.
    unit.executes(stateEvent("Initializing"), stateEvent("Initializing"), stateEvent("Completed"));

    const failure = await execute().catch(error => error);

    expect(failure).toBeInstanceOf(ExecutionReplacedError);
    expect(resultService.urls).toEqual([]);
    expect(unit.requestsOfType("WorkflowKillRequest")).toEqual([]);
  });
});

describe("executeWorkflow - another execution that starts while the results are read", () => {
  // The other execution, as every connection of the workflow is told of it.
  const startsAnother = async () => {
    unit.send(stateEvent("Initializing"));
    unit.send(stateEvent("Running"));
    await sleep(30);
  };

  beforeEach(() => {
    unit.executes(stateEvent("Completed"));
    resultService.results.op = tableOf(1);
  });

  test("reports the execution completed, with its rows, when they could still be read", async () => {
    beforeResultServiceAnswers("/pages", startsAnother);

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(1);
  });

  test("reports the execution completed, with its rows, when the other one is stopped in the unit's queue", async () => {
    beforeResultServiceAnswers("/pages", async () => {
      unit.send(queuedEvent(1));
      unit.send(stateEvent("Killed"));
      await sleep(30);
    });

    const summary = await execute();

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.operators.op.resultSummary?.totalTuplesCount).toBe(1);
  });

  test("fails with that reason when the rows are gone, for the other execution deletes them", async () => {
    beforeResultServiceAnswers("/pages", async () => {
      await startsAnother();
      resultService.results = {};
    });

    expect(await execute().catch(error => error)).toBeInstanceOf(ExecutionReplacedError);
  });

  test("fails with that reason when the results are no longer listed, and does not report them missing", async () => {
    beforeResultServiceAnswers("/executions/1", async () => {
      await startsAnother();
      resultService.results = {};
    });

    expect(await execute().catch(error => error)).toBeInstanceOf(ExecutionReplacedError);
  });
});

describe("executeWorkflow - a Result Service that does not answer as expected", () => {
  test("fails with the service's reason when it refuses to give the execution's results", async () => {
    // The service holds another execution's results, so it refuses the one the unit started.
    resultService.executionId = 2;
    unit.executes(stateEvent("Completed"));

    const failure = await execute().catch(error => error);

    expect(failure.message).toStartWith("Failed to retrieve the results of execution 1: 403");
    expect(failure.message).toEndWith('you cannot read the results of execution 1"}');
  });

  test("fails when a page of a result cannot be read", async () => {
    resultService.results.op = tableOf(1);
    unit.executes(stateEvent("Completed"));
    spyOn(globalThis, "fetch").mockImplementation((async (input: string, init?: RequestInit) =>
      String(input).includes("/pages")
        ? new Response("the result of operator op is no longer stored", { status: 404, statusText: "Not Found" })
        : resultService.fetch(input, init)) as typeof fetch);

    const failure = await execute().catch(error => error);

    expect(failure.message).toBe(
      "Failed to retrieve page 1 of the result of op: 404 Not Found - the result of operator op is no longer stored"
    );
  });
});
