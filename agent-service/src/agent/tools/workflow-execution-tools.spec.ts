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
import { executeOperatorAndFormat, createExecuteOperatorTool, type ExecutionConfig } from "./workflow-execution-tools";
import { WorkflowState } from "../workflow-state";
import { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import * as workflowExecutionModule from "../../api/workflow-execution";
import { WorkflowWebsocketError } from "../../api/workflow-websocket";
import { env } from "../../config/env";
import {
  ConsoleMessageType,
  OperatorState,
  WorkflowExecutionState,
  WorkflowFatalErrorType,
  type OperatorExecutionSummary,
  type Tuple,
  type WorkflowExecutionSummary,
  type WorkflowFatalError,
} from "../../types/execution";
import type { OperatorLink, OperatorPredicate } from "../../types/workflow";

// --- fixtures -------------------------------------------------------------

// Build a Tuple as an execution reports it (every column typed "string", every cell text or null)
// from a column->value record.
function recordToTuple(row: Record<string, unknown>): Tuple {
  return {
    schema: { attributes: Object.keys(row).map(name => ({ attributeName: name, attributeType: "string" })) },
    fields: Object.values(row),
  };
}

function makeOperator(id: string, overrides: Partial<OperatorPredicate> = {}): OperatorPredicate {
  return {
    operatorID: id,
    operatorType: "TestOp",
    operatorVersion: "1",
    operatorProperties: {},
    inputPorts: [],
    outputPorts: [{ portID: "out-0" }],
    showAdvanced: false,
    ...overrides,
  };
}

function makeLink(source: string, sourcePort: string, target: string, targetPort: string): OperatorLink {
  return {
    linkID: `${source}.${sourcePort}->${target}.${targetPort}`,
    source: { operatorID: source, portID: sourcePort },
    target: { operatorID: target, portID: targetPort },
  };
}

function makeState(...operators: OperatorPredicate[]): WorkflowState {
  const state = new WorkflowState();
  for (const op of operators) state.addOperator(op);
  return state;
}

// A valid two-operator DAG: src (no inputs) --> tgt (one required input).
function makeLinearState(): { state: WorkflowState; source: string; target: string } {
  const source = "src";
  const target = "tgt";
  const state = makeState(
    makeOperator(source),
    makeOperator(target, { inputPorts: [{ portID: "in-0", disallowMultiInputs: true }] })
  );
  state.addLink(makeLink(source, "out-0", target, "in-0"));
  return { state, source, target };
}

function makeConfig(overrides: Partial<ExecutionConfig> = {}): ExecutionConfig {
  return { userToken: "tok", workflowId: 1, ...overrides };
}

function makeFatal(message: string, type = WorkflowFatalErrorType.EXECUTION_FAILURE): WorkflowFatalError {
  return {
    type: { name: type },
    timestamp: { seconds: 0, nanos: 0 },
    message,
    details: "",
    operatorId: "",
    workerId: "",
  };
}

// --- execution / metadata stubbing ----------------------------------------

// `executeWorkflow` is what reaches the computing unit, so it is what these tests replace:
// they cover what the tool asks for and what it makes of the answer.
let executeWorkflowSpy: ReturnType<typeof spyOn<typeof workflowExecutionModule, "executeWorkflow">>;
let validateSpy: ReturnType<typeof spyOn>;

function setExecutionResolving(summary: WorkflowExecutionSummary): void {
  executeWorkflowSpy.mockResolvedValue(summary);
}

function setExecutionRejecting(error: unknown): void {
  executeWorkflowSpy.mockRejectedValue(error);
}

// What the nth execution was asked with: where the unit is, the request, and the limits.
function executeCall(callIndex = 0) {
  const [address, request, options] = executeWorkflowSpy.mock.calls[callIndex];
  return { address, request, options };
}

// A completed execution that reports on no operator, for tests that only look at the request.
const completedWithoutOperators: WorkflowExecutionSummary = {
  state: WorkflowExecutionState.COMPLETED,
  operators: {},
  errors: [],
};

// Invoke the AI-SDK tool's execute without constructing full ToolCallOptions.
function runTool(executeTool: ReturnType<typeof createExecuteOperatorTool>, operatorId: string): Promise<string> {
  return (executeTool.execute as (a: { operatorId: string }, o: object) => Promise<string>)({ operatorId }, {});
}

beforeEach(() => {
  // Default: any unexpected execution fails loudly instead of reaching for a computing unit.
  executeWorkflowSpy = spyOn(workflowExecutionModule, "executeWorkflow").mockRejectedValue(
    new Error("unexpected execution")
  );
  // Default: every operator's schema validates as it stands, so validation never short-circuits.
  validateSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockImplementation(
    (_operatorType: string, properties: Record<string, any>) => ({ isValid: true, properties })
  );
});

afterEach(() => {
  executeWorkflowSpy.mockRestore();
  validateSpy.mockRestore();
});

// --- tests ----------------------------------------------------------------

describe("executeOperatorAndFormat - pre-flight guards", () => {
  test("returns an error when the workflow is empty", async () => {
    const out = await executeOperatorAndFormat(new WorkflowState(), makeConfig(), "missing");
    expect(out).toBe("[ERROR] Cannot execute: workflow has no operators.");
    expect(executeWorkflowSpy).not.toHaveBeenCalled();
  });

  test("returns an error when the target operator is absent from a non-empty workflow", async () => {
    // The sub-DAG built for a non-existent target contains no operators.
    const out = await executeOperatorAndFormat(makeState(makeOperator("other")), makeConfig(), "missing");
    expect(out).toBe("[ERROR] Cannot execute: workflow has no operators.");
    expect(executeWorkflowSpy).not.toHaveBeenCalled();
  });

  test("blocks on the target operator's schema validation errors", async () => {
    const { state, target } = makeLinearState();
    validateSpy.mockReturnValue({ isValid: false, messages: { attributeName: "must not be empty" } });

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toBe(`[ERROR] Operator ${target}:\n  - attributeName: must not be empty`);
    expect(executeWorkflowSpy).not.toHaveBeenCalled();
  });

  test("merges schema and connection violations into one blocking message", async () => {
    validateSpy.mockReturnValue({ isValid: false, messages: { limit: "must be a number" } });
    const state = makeState(makeOperator("solo", { inputPorts: [{ portID: "in-0" }] }));

    const out = await executeOperatorAndFormat(state, makeConfig(), "solo");
    expect(out).toBe(
      "[ERROR] Operator solo:\n  - limit: must be a number\n  - inputs: in-0 requires at least 1 input, has 0."
    );
    expect(executeWorkflowSpy).not.toHaveBeenCalled();
  });

  test("blocks when a disallow-multi-input port has no incoming link", async () => {
    const state = makeState(makeOperator("solo", { inputPorts: [{ portID: "in-0", disallowMultiInputs: true }] }));

    const out = await executeOperatorAndFormat(state, makeConfig(), "solo");
    expect(out).toBe("[ERROR] Operator solo:\n  - inputs: in-0 requires 1 input, has 0.");
    expect(executeWorkflowSpy).not.toHaveBeenCalled();
  });

  test("blocks when a regular input port has no incoming link", async () => {
    const state = makeState(makeOperator("solo", { inputPorts: [{ portID: "in-0" }] }));

    const out = await executeOperatorAndFormat(state, makeConfig(), "solo");
    expect(out).toBe("[ERROR] Operator solo:\n  - inputs: in-0 requires at least 1 input, has 0.");
    expect(executeWorkflowSpy).not.toHaveBeenCalled();
  });

  test("rejects a single-input port that has more than one incoming link, naming it by display name", async () => {
    const dst = makeOperator("dst", {
      inputPorts: [{ portID: "in-0", displayName: "Left", disallowMultiInputs: true }],
    });
    const state = makeState(makeOperator("a"), makeOperator("b"), dst);
    state.addLink(makeLink("a", "out-0", "dst", "in-0"));
    state.addLink(makeLink("b", "out-0", "dst", "in-0"));

    const out = await executeOperatorAndFormat(state, makeConfig(), "dst");
    expect(out).toBe("[ERROR] Operator dst:\n  - inputs: Left requires 1 input, has 2.");
    expect(executeWorkflowSpy).not.toHaveBeenCalled();
  });
});

describe("executeOperatorAndFormat - successful runs", () => {
  test("renders the shape, warnings, gaps, and cells", async () => {
    const { state, source, target } = makeLinearState();

    const sampleTuples: [number, Tuple][] = [
      [
        0,
        recordToTuple({
          num: "1",
          bool: "true",
          str: "hello",
          nil: null,
          nullstr: "NULL",
          escaped: "a\tb\nc",
          obj: '{"k":1}',
        }),
      ],
      [
        3, // gap after 0 -> a "..." separator row is inserted
        recordToTuple({
          num: "2",
          bool: "false",
          str: "world",
          nil: null,
          nullstr: "kept",
          escaped: "plain",
          obj: "[1,2]",
        }),
      ],
    ];

    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: { resultMode: { type: "PaginationMode" }, sampleTuples, totalTuplesCount: 10 },
          consoleMessages: [
            { msgType: ConsoleMessageType.PRINT, title: "WARNING: truncated output", message: "" },
            { msgType: ConsoleMessageType.PRINT, title: "just info, not a warning", message: "" },
          ],
        },
        [source]: { state: OperatorState.COMPLETED, errorMessages: [] },
        // An errored sibling: the notify loop must skip it (covers the false branch).
        ghost: { state: OperatorState.FAILED, errorMessages: [makeFatal("ignored")] },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const onResult = mock(() => {});
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });

    expect(out).toContain(`Executed operator ${target}`);
    expect(out).toContain("Output table shape: (10, 7)");
    expect(out).toContain("WARNING: truncated output");
    expect(out).not.toContain("just info");
    expect(out).toContain("NaN"); // null cell
    expect(out).toContain("a\\tb\\nc"); // tab/newline escaped
    expect(out).toContain('{"k":1}'); // a cell that holds JSON text is printed as it is
    expect(out).toContain("...\t"); // gap separator

    // Notified for the two clean operators only.
    const notified = onResult.mock.calls.map(c => (c as unknown as [string])[0]);
    expect(notified.sort()).toEqual([source, target]);
  });

  test("renders the rows' own indices, inserting an ellipsis row where they skip", async () => {
    const state = makeState(makeOperator("op1"));
    setExecutionResolving({
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        op1: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            sampleTuples: [
              [0, recordToTuple({ a: "1", b: "x" })],
              [1, recordToTuple({ a: null, b: "NULL" })],
              [10, recordToTuple({ a: "true", b: "has\ttab\nand newline" })],
              [11, recordToTuple({ a: '{"k":1}' })], // a column missing from the row renders as an empty cell
            ],
            totalTuplesCount: 4,
          },
        },
      },
      errors: [],
    });

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(out.split("\n")).toEqual([
      "Executed operator op1",
      "Output table shape: (4, 2)",
      "\ta\tb",
      "0\t1\tx",
      "1\tNaN\tNaN",
      "...\t...\t...",
      "10\ttrue\thas\\ttab\\nand newline",
      '11\t{"k":1}\t',
    ]);
  });

  test("renders only the output shape, with the result's whole row count; input-port shapes are not rendered", async () => {
    const dst = makeOperator("dst", { inputPorts: [{ portID: "in-0" }, { portID: "in-1" }] });
    const state = makeState(makeOperator("a"), makeOperator("b"), dst);
    state.addLink(makeLink("a", "out-0", "dst", "in-0"));
    state.addLink(makeLink("b", "out-0", "dst", "in-1"));
    setExecutionResolving({
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        dst: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            sampleTuples: [[0, recordToTuple({ x: "1" })]],
            totalTuplesCount: 4,
          },
        },
      },
      errors: [],
    });

    const out = await executeOperatorAndFormat(state, makeConfig(), "dst");

    expect(out).toBe("Executed operator dst\nOutput table shape: (4, 1)\n\tx\n0\t1");
    expect(out).not.toContain("Input operator");
  });

  test("lists the WARNING-titled console messages after the shape, and no other console message", async () => {
    const state = makeState(makeOperator("op1"));
    setExecutionResolving({
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        op1: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            sampleTuples: [[0, recordToTuple({ x: "1" })]],
            totalTuplesCount: 3,
          },
          consoleMessages: [
            { msgType: ConsoleMessageType.PRINT, title: "WARNING: result truncated", message: "" },
            { msgType: ConsoleMessageType.PRINT, title: "just info", message: "" },
          ],
        },
      },
      errors: [],
    });

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(out.split("\n").slice(0, 3)).toEqual([
      "Executed operator op1",
      "Output table shape: (3, 1)",
      "WARNING: result truncated",
    ]);
    expect(out).not.toContain("just info");
  });

  test("returns a placeholder when the operator produced no result summary", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: { [target]: { state: OperatorState.COMPLETED, errorMessages: [] } },
      errors: [],
    };
    setExecutionResolving(summary);

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toBe("(no result data)");
  });

  test("emits only the summary and shape line when the result has zero sample tuples", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: { resultMode: { type: "PaginationMode" }, sampleTuples: [], totalTuplesCount: 0 },
        },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toBe(`Executed operator ${target}\nOutput table shape: (0, 0)`);
  });

  test("truncates output that exceeds the character budget, keeping the header plus head and tail rows", async () => {
    const { state, target } = makeLinearState();
    const sampleTuples: [number, Tuple][] = Array.from({ length: 12 }, (_, i) => [
      i,
      recordToTuple({ col: `value-${i}` }),
    ]);
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: { resultMode: { type: "PaginationMode" }, sampleTuples, totalTuplesCount: 12 },
        },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const out = await executeOperatorAndFormat(state, makeConfig({ maxOperatorResultCharLimit: 40 }), target);

    // A 40-char budget minus the header leaves room for one head row and one tail row.
    expect(out.split("\n")).toEqual([
      `Executed operator ${target}`,
      "Output table shape: (12, 1)",
      "\tcol",
      "0\tvalue-0",
      "11\tvalue-11",
    ]);
  });

  test("redacts visualization payloads from tool text without mutating the stored result", async () => {
    const { state, target } = makeLinearState();
    const html = `<div>${"x".repeat(200)}</div>`;
    const json = JSON.stringify({ points: "y".repeat(200) });
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "SetSnapshotMode" },
            sampleTuples: [[0, recordToTuple({ "html-content": html, "json-content": json, label: "chart" })]],
            totalTuplesCount: 1,
          },
        },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const onResult = mock((_operatorId: string, _info: OperatorExecutionSummary) => {});
    const out = await executeOperatorAndFormat(state, makeConfig({ maxOperatorResultCharLimit: 80 }), target, {
      onResult,
    });

    expect(out).toContain("<skipped: visualization content>");
    expect(out).not.toContain(html);
    expect(out).not.toContain(json);

    const notified = onResult.mock.calls.find(([operatorId]) => operatorId === target)?.[1];
    expect(notified?.resultSummary?.sampleTuples[0][1].fields).toContain(html);
    expect(notified?.resultSummary?.sampleTuples[0][1].fields).toContain(json);
  });
});

describe("executeOperatorAndFormat - execution failures", () => {
  test("formats per-operator errors and notifies with a synthetic failure summary (FAILED)", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.FAILED,
      operators: {
        [target]: { state: OperatorState.FAILED, errorMessages: [makeFatal("kaboom")] },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const onResult = mock(() => {});
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });

    expect(out).toContain("[ERROR]");
    expect(out).toContain("Execution error:");
    expect(out).toContain(`${target}: kaboom`);

    expect(onResult).toHaveBeenCalledTimes(1);
    const [, info] = onResult.mock.calls[0] as unknown as [string, OperatorExecutionSummary];
    expect(info.state).toBe(OperatorState.FAILED);
    expect(info.errorMessages[0].type.name).toBe(WorkflowFatalErrorType.EXECUTION_FAILURE);
    expect(info.errorMessages[0].message).toContain("kaboom");
  });

  test("formats compilation errors under their own heading", async () => {
    const state = makeState(makeOperator("op1"));
    setExecutionResolving({
      state: WorkflowExecutionState.FAILED,
      operators: {},
      errors: [makeFatal("type mismatch", WorkflowFatalErrorType.COMPILATION_ERROR)],
    });

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(out).toBe("[ERROR] Execution failed due to the following error:\nCompilation error:\n  type mismatch");
  });

  test("keeps compilation errors apart from other workflow-level errors", async () => {
    const state = makeState(makeOperator("op1"));
    setExecutionResolving({
      state: WorkflowExecutionState.FAILED,
      operators: {},
      errors: [makeFatal("worker crashed"), makeFatal("type mismatch", WorkflowFatalErrorType.COMPILATION_ERROR)],
    });

    const out = await executeOperatorAndFormat(state, makeConfig(), "op1");

    expect(out).toBe(
      "[ERROR] Execution failed due to the following error:\nCompilation error:\n  type mismatch\nError:\n  worker crashed"
    );
  });

  test("reports a timeout when the workflow was KILLED, ignoring any accompanying errors", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.KILLED,
      operators: {},
      errors: [makeFatal("ignored")],
    };
    setExecutionResolving(summary);

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toContain("[ERROR]");
    expect(out).toContain("Workflow execution was killed (timeout).");
    expect(out).not.toContain("ignored");
  });

  test("reports an execution the unit could not be asked for as an error, and as the operator's failed result", async () => {
    const { state, target } = makeLinearState();
    setExecutionRejecting(new WorkflowWebsocketError("The connection to the computing unit failed"));

    const onResult = mock(() => {});
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });

    const errorText =
      "Execution failed due to the following error:\nError:\n  The connection to the computing unit failed";
    expect(out).toBe(`[ERROR] ${errorText}`);
    expect(onResult).toHaveBeenCalledTimes(1);
    const [notifiedId, info] = onResult.mock.calls[0] as unknown as [string, OperatorExecutionSummary];
    expect(notifiedId).toBe(target);
    expect(info.state).toBe(OperatorState.FAILED);
    expect(info.errorMessages.map(error => error.message)).toEqual([errorText]);
  });

  test("reports a rejection that is not an Error as an unknown error", async () => {
    const { state, target } = makeLinearState();
    setExecutionRejecting("network down");

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toBe("[ERROR] Execution failed due to the following error:\nError:\n  Unknown error");
  });

  test("returns a 'no result' error when the operator is missing from a completed run", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {},
      errors: [],
    };
    setExecutionResolving(summary);

    const out = await executeOperatorAndFormat(state, makeConfig(), target);
    expect(out).toContain("[ERROR]");
    expect(out).toContain(`No result found for operator: ${target}`);
  });

  test("joins operator error messages when a completed run still reports operator errors", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: { state: OperatorState.FAILED, errorMessages: [makeFatal("e1"), makeFatal("e2")] },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const onResult = mock(() => {});
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });
    expect(out).toContain("[ERROR]");
    expect(out).toContain("Execution error:");
    expect(out).toContain(`${target}: e1; e2`);

    // The operator's own summary (not a synthetic one) is what gets notified.
    expect(onResult).toHaveBeenCalledTimes(1);
    const [notifiedId, info] = onResult.mock.calls[0] as unknown as [string, OperatorExecutionSummary];
    expect(notifiedId).toBe(target);
    expect(info.errorMessages.map(e => e.message)).toEqual(["e1", "e2"]);
  });
});

describe("executeOperatorAndFormat - request construction", () => {
  test("sends the upstream sub-DAG with port ordinals resolved from each operator's port list", async () => {
    const src = makeOperator("src", {
      operatorProperties: { limit: 3 },
      outputPorts: [{ portID: "output-0" }, { portID: "output-1" }],
    });
    const dst = makeOperator("dst", { inputPorts: [{ portID: "input-0" }, { portID: "input-1" }] });
    const state = makeState(src, dst);
    state.addLink(makeLink("src", "output-1", "dst", "input-0"));
    // An unknown source port falls back to ordinal 0 rather than -1.
    state.addLink(makeLink("src", "output-9", "dst", "input-1"));
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(state, makeConfig({ workflowId: 7, computingUnitId: 3 }), "dst");

    const { address, request } = executeCall();
    expect(address).toEqual({
      executionEndpoint: "http://localhost:8085",
      workflowId: 7,
      computingUnitId: 3,
      userToken: "tok",
    });
    // What the canvas's execute request holds, beside the plan.
    expect(request.executionName).toBe("agent-execution");
    expect(request.engineVersion).toBe("1.0");
    expect(request.emailNotificationEnabled).toBe(false);
    expect(request.computingUnitId).toBe(3);
    expect(request.logicalPlan.opsToViewResult).toEqual(["dst"]);
    expect(request.logicalPlan.opsToReuseResult).toEqual([]);
    expect(request.logicalPlan.links).toEqual([
      {
        fromOpId: "src",
        fromPortId: { id: 1, internal: false },
        toOpId: "dst",
        toPortId: { id: 0, internal: false },
      },
      {
        fromOpId: "src",
        fromPortId: { id: 0, internal: false },
        toOpId: "dst",
        toPortId: { id: 1, internal: false },
      },
    ]);
    // Operator properties are flattened into the wire operator alongside its ports.
    expect(request.logicalPlan.operators).toContainEqual(
      expect.objectContaining({ operatorID: "src", operatorType: "TestOp", limit: 3 })
    );
  });

  test("sends each operator's properties with the schema defaults validation filled, leaving the workflow unchanged", async () => {
    // Shaped like PythonUDFV2, whose schema default for retainInputColumns (true) differs from the
    // engine's field initializer (false): a run that omitted the field would drop the input columns.
    const store = new WorkflowSystemMetadata();
    store.loadFromMetadata({
      operators: [
        {
          operatorType: "TestOp",
          jsonSchema: {
            type: "object",
            properties: { code: { type: "string" }, retainInputColumns: { type: "boolean", default: true } },
            required: ["code", "retainInputColumns"],
          },
          operatorVersion: "1",
          additionalMetadata: {
            userFriendlyName: "Test",
            operatorGroupName: "Test",
            inputPorts: [],
            outputPorts: [],
          },
        },
      ],
      groups: [],
    });
    validateSpy.mockImplementation((type: string, properties: Record<string, any>) =>
      store.validateOperatorProperties(type, properties)
    );
    // An untouched upstream operator and the target, both saved without the defaulted field.
    const state = makeState(
      makeOperator("src", { operatorProperties: { code: "a" } }),
      makeOperator("dst", { operatorProperties: { code: "b" }, inputPorts: [{ portID: "in-0" }] })
    );
    state.addLink(makeLink("src", "out-0", "dst", "in-0"));
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(state, makeConfig(), "dst");

    const operators = executeCall().request.logicalPlan.operators;
    expect(operators).toContainEqual(
      expect.objectContaining({ operatorID: "src", code: "a", retainInputColumns: true })
    );
    expect(operators).toContainEqual(
      expect.objectContaining({ operatorID: "dst", code: "b", retainInputColumns: true })
    );
    // Execution is read-only: the stored workflow keeps what was saved.
    expect(state.getOperator("src")!.operatorProperties).toEqual({ code: "a" });
    expect(state.getOperator("dst")!.operatorProperties).toEqual({ code: "b" });
  });

  test("executes with the workflow's own settings, as the canvas does", async () => {
    const state = makeState(makeOperator("dst"));
    state.setWorkflowContent({ ...state.getWorkflowContent(), settings: { dataTransferBatchSize: 77 } });
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(state, makeConfig(), "dst");

    expect(executeCall().request.workflowSettings).toEqual({ dataTransferBatchSize: 77 });
  });

  test("passes on the configured time limit, result limits and abort signal", async () => {
    const state = makeState(makeOperator("dst"));
    const abortSignal = new AbortController().signal;
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(
      state,
      makeConfig({ executionTimeoutMs: 4200, maxOperatorResultCharLimit: 900, maxOperatorResultCellCharLimit: 90 }),
      "dst",
      { abortSignal }
    );

    expect(executeCall().options).toEqual({
      timeoutMs: 4200,
      maxOperatorResultCharLimit: 900,
      maxOperatorResultCellCharLimit: 90,
      abortSignal,
    });
  });

  test("falls back to the default time limit and result limits, and to unit 0, when none are configured", async () => {
    const state = makeState(makeOperator("dst"));
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(state, makeConfig(), "dst");

    expect(executeCall().options).toEqual({
      timeoutMs: 240000,
      maxOperatorResultCharLimit: 2000,
      maxOperatorResultCellCharLimit: 2000,
      abortSignal: undefined,
    });
    expect(executeCall().address.computingUnitId).toBe(0);
    expect(executeCall().request.computingUnitId).toBe(0);
  });

  test("counts a configured time limit of 0 as none", async () => {
    const state = makeState(makeOperator("dst"));
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(state, makeConfig({ executionTimeoutMs: 0 }), "dst");

    expect(executeCall().options.timeoutMs).toBe(240000);
  });

  test("addresses the unit's own endpoint when the deployment gives one per unit", async () => {
    const state = makeState(makeOperator("dst"));
    setExecutionResolving(completedWithoutOperators);
    const saved = env.EXECUTION_ENDPOINT_TEMPLATE;
    env.EXECUTION_ENDPOINT_TEMPLATE = "http://computing-unit-{cuid}.pool.svc.cluster.local:8085";
    try {
      await executeOperatorAndFormat(state, makeConfig({ computingUnitId: 12 }), "dst");
    } finally {
      env.EXECUTION_ENDPOINT_TEMPLATE = saved;
    }

    expect(executeCall().address.executionEndpoint).toBe("http://computing-unit-12.pool.svc.cluster.local:8085");
  });

  test("the execute request carries the picked warehouse, and omits it when none is picked", async () => {
    // The last hop of the chain: the id has travelled request -> agent ->
    // delegate config -> here, and the backend refuses a run without it while
    // the feature is enabled (#7751).
    const state = makeState(makeOperator("dst"));
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(state, makeConfig({ workflowId: 7, computingUnitId: 3, warehouseId: 42 }), "dst");
    expect(executeCall().request.warehouseId).toBe(42);

    executeWorkflowSpy.mockClear();

    await executeOperatorAndFormat(state, makeConfig({ workflowId: 7, computingUnitId: 3 }), "dst");
    expect("warehouseId" in executeCall().request).toBe(false);
  });

  test("sends the whole workflow, not an upstream slice, when the operator id is empty", async () => {
    // The plan builder only takes the sub-DAG path for a *truthy* target id, so an empty
    // operator id falls through to the "every operator" branch. `sink` and `orphan` are the
    // tell: neither is upstream of `mid`, so a sub-DAG walk would have dropped them.
    const src = makeOperator("src", {
      operatorProperties: { limit: 3 },
      outputPorts: [{ portID: "output-0" }, { portID: "output-1" }],
    });
    const mid = makeOperator("mid", { inputPorts: [{ portID: "input-0" }], outputPorts: [{ portID: "output-0" }] });
    const sink = makeOperator("sink", { inputPorts: [{ portID: "input-0" }, { portID: "input-1" }] });
    const orphan = makeOperator("orphan");
    const off = makeOperator("off", { isDisabled: true });
    const state = makeState(src, mid, sink, orphan, off);
    state.addLink(makeLink("src", "output-1", "mid", "input-0"));
    state.addLink(makeLink("mid", "output-0", "sink", "input-1"));
    setExecutionResolving(completedWithoutOperators);

    await executeOperatorAndFormat(state, makeConfig(), "");

    const { logicalPlan } = executeCall().request;
    expect(logicalPlan.operators.map(op => op.operatorID).sort()).toEqual([
      // getAllEnabledOperators() does not filter on isDisabled, so `off` is sent too.
      "mid",
      "off",
      "orphan",
      "sink",
      "src",
    ]);
    expect(logicalPlan.operators).toContainEqual(
      expect.objectContaining({ operatorID: "src", operatorType: "TestOp", limit: 3, outputPorts: src.outputPorts })
    );
    expect(logicalPlan.links).toEqual([
      { fromOpId: "src", fromPortId: { id: 1, internal: false }, toOpId: "mid", toPortId: { id: 0, internal: false } },
      { fromOpId: "mid", fromPortId: { id: 0, internal: false }, toOpId: "sink", toPortId: { id: 1, internal: false } },
    ]);
    // The empty id matches no operator, so nothing is requested back.
    expect(logicalPlan.opsToViewResult).toEqual([]);

    // Contrast: a real id takes the sub-DAG path and keeps only what feeds it.
    executeWorkflowSpy.mockClear();
    await executeOperatorAndFormat(state, makeConfig(), "mid");
    expect(
      executeCall()
        .request.logicalPlan.operators.map(op => op.operatorID)
        .sort()
    ).toEqual(["mid", "src"]);
  });
});

describe("executeOperatorAndFormat - abort and callback failures", () => {
  test("re-throws the AbortError of an execution its caller gave up", async () => {
    const { state, target } = makeLinearState();
    const abortErr = new Error("aborted");
    abortErr.name = "AbortError";
    setExecutionRejecting(abortErr);

    await expect(
      executeOperatorAndFormat(state, makeConfig(), target, { abortSignal: new AbortController().signal })
    ).rejects.toThrow("aborted");
  });

  test("wraps a throwing onResult callback into an error result", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            sampleTuples: [[0, recordToTuple({ col: "v" })]],
            totalTuplesCount: 1,
          },
        },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const onResult = () => {
      throw new Error("cb boom");
    };
    const out = await executeOperatorAndFormat(state, makeConfig(), target, { onResult });
    expect(out).toContain("[ERROR] Execution failed: cb boom");
  });
});

describe("createExecuteOperatorTool", () => {
  test("resolves the config per invocation and forwards the operator id and onResult hook", async () => {
    const { state, target } = makeLinearState();
    const summary: WorkflowExecutionSummary = {
      state: WorkflowExecutionState.COMPLETED,
      operators: {
        [target]: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            sampleTuples: [[0, recordToTuple({ col: "v" })]],
            totalTuplesCount: 1,
          },
        },
      },
      errors: [],
    };
    setExecutionResolving(summary);

    const onResult = mock(() => {});
    let workflowId = 42;
    const getConfig = mock(() => makeConfig({ workflowId, computingUnitId: 2 }));

    const executeTool = createExecuteOperatorTool(state, getConfig, onResult);
    expect(typeof executeTool.execute).toBe("function");

    const out = await runTool(executeTool, target);
    // Invoked twice, with the workflow id changing in between. One invocation cannot tell
    // per-invocation resolution from a config captured once when the tool was built: the call
    // count is 1 either way. The second address is what proves the later config is the one used.
    workflowId = 43;
    await runTool(executeTool, target);

    expect(getConfig).toHaveBeenCalledTimes(2);
    expect(out).toContain(`Executed operator ${target}`);
    expect(executeCall(0).address).toMatchObject({ workflowId: 42, computingUnitId: 2 });
    expect(executeCall(1).address).toMatchObject({ workflowId: 43, computingUnitId: 2 });
    expect(onResult).toHaveBeenCalledTimes(2);
    expect(onResult).toHaveBeenCalledWith(target, expect.anything());
  });
});
