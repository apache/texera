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

import { afterEach, describe, expect, mock, spyOn, test } from "bun:test";
import type { ExecutionSnapshot } from "../../types/execution";
import { createGetExecutionTool, describeExecution, TOOL_NAME_GET_EXECUTION } from "./execution-read-tools";
import { AGENT_EXECUTION_NAME } from "./workflow-execution-tools";

function snapshot(overrides: Partial<ExecutionSnapshot> = {}): ExecutionSnapshot {
  return {
    executionId: 12,
    executionName: "Untitled Execution",
    state: "Running",
    inMemory: true,
    startedBy: { uid: 7, name: "grace" },
    operators: {},
    errors: [],
    ...overrides,
  };
}

describe("describeExecution", () => {
  test("says so when the workflow has never been executed on the computing unit", () => {
    expect(describeExecution(null, 7)).toBe("The workflow has not been executed on this computing unit.");
  });

  test("lists the state, the operators in a stable order, and the errors", () => {
    const text = describeExecution(
      snapshot({
        state: "Failed",
        operators: {
          udf: { state: "Failed", inputTuples: 5000, outputTuples: 0, consoleErrors: ["ValueError: bad row"] },
          scan: { state: "Completed", inputTuples: 0, outputTuples: 5000, consoleErrors: [] },
        },
        errors: [
          { type: "EXECUTION_FAILURE", message: "worker lost", operatorId: "udf" },
          { type: "COMPILATION_ERROR", message: "no file selected", operatorId: "" },
          { type: "EXECUTION_FAILURE", message: "node lost", operatorId: "" },
        ],
      }),
      7
    );

    expect(text).toBe(
      [
        'Execution 12 ("Untitled Execution")',
        "Started by: grace (the user you work for)",
        "State: Failed",
        "",
        "## Operators",
        "- `scan`: Completed, 0 rows in, 5000 rows out",
        "- `udf`: Failed, 5000 rows in, 0 rows out",
        "  Console error: ValueError: bad row",
        "",
        "## Errors",
        "- EXECUTION_FAILURE (operator `udf`): worker lost",
        "- COMPILATION_ERROR: no file selected",
        "- EXECUTION_FAILURE: node lost",
      ].join("\n")
    );
  });

  test("tells the user's execution from another user's, and an agent's from one started on the canvas", () => {
    const starter = (s: ExecutionSnapshot, userId?: number) => describeExecution(s, userId).split("\n")[1];

    expect(starter(snapshot(), 7)).toBe("Started by: grace (the user you work for)");
    expect(starter(snapshot(), 8)).toBe("Started by: grace (another user)");
    // Without knowing who the agent works for, it claims neither.
    expect(starter(snapshot())).toBe("Started by: grace");
    expect(starter(snapshot({ executionName: AGENT_EXECUTION_NAME }), 7)).toBe(
      "Started by: grace (the user you work for), through an agent"
    );
    expect(starter(snapshot({ executionName: AGENT_EXECUTION_NAME }), 8)).toBe(
      "Started by: grace (another user), through an agent"
    );
  });

  test("says that only the recorded state is left once the computing unit let go of the execution", () => {
    const text = describeExecution(snapshot({ state: "Completed", inMemory: false }), 7);

    expect(text).toBe(
      [
        'Execution 12 ("Untitled Execution")',
        "Started by: grace (the user you work for)",
        "State: Completed",
        "",
        "The computing unit no longer holds this execution: the state is the last one recorded, and its " +
          "operators and errors can no longer be read.",
      ].join("\n")
    );
    expect(text).not.toContain("## Operators");
  });

  test("says that no operator has reported yet, rather than listing nothing", () => {
    const text = describeExecution(snapshot({ state: "Initializing" }), 7);

    expect(text).toContain("## Operators\nNo operator has reported yet.");
    expect(text).not.toContain("## Errors");
  });

  test("shows an operator's newest console errors and says that earlier ones are left out, without a count", () => {
    const errors = ["first", "second", "third", "fourth", "fifth"];
    const text = describeExecution(
      snapshot({ operators: { udf: { state: "Running", inputTuples: 9, outputTuples: 4, consoleErrors: errors } } }),
      7
    );

    expect(text).toContain(
      [
        "- `udf`: Running, 9 rows in, 4 rows out",
        "  (earlier console errors not shown)",
        "  Console error: third",
        "  Console error: fourth",
        "  Console error: fifth",
      ].join("\n")
    );
    expect(text).not.toContain("second");

    const three = describeExecution(
      snapshot({
        operators: { udf: { state: "Running", inputTuples: 9, outputTuples: 4, consoleErrors: errors.slice(2) } },
      }),
      7
    );
    expect(three).not.toContain("not shown");
  });

  test("keeps a multi-line error inside its list item", () => {
    const traceback = 'Traceback (most recent call last):\n  File "udf.py", line 3\nValueError: bad row';
    const text = describeExecution(
      snapshot({
        operators: { udf: { state: "Failed", inputTuples: 1, outputTuples: 0, consoleErrors: [traceback] } },
        errors: [{ type: "EXECUTION_FAILURE", message: "first line\nsecond line", operatorId: "udf" }],
      }),
      7
    );

    expect(text).toContain(
      '  Console error: Traceback (most recent call last):\n    File "udf.py", line 3\n  ValueError: bad row'
    );
    expect(text).toContain("- EXECUTION_FAILURE (operator `udf`): first line\n  second line");
  });

  test("keeps both ends of an oversized error, and leaves one at the limit alone", () => {
    const atLimit = "a".repeat(2000);
    const over = `${"H".repeat(1500)}MIDDLE${"T".repeat(500)}`;
    const text = describeExecution(
      snapshot({
        operators: { udf: { state: "Failed", inputTuples: 1, outputTuples: 0, consoleErrors: [atLimit, over] } },
      }),
      7
    );

    expect(text).toContain(`  Console error: ${atLimit}\n`);
    expect(text).toContain(`${"H".repeat(1500)}\n  ... (middle omitted) ...\n  ${"T".repeat(500)}`);
    expect(text).not.toContain("MIDDLE");
  });
});

describe("get_execution tool", () => {
  afterEach(() => {
    mock.restore();
  });

  const wire = {
    executionId: 12,
    executionName: "Untitled Execution",
    state: "Completed",
    inMemory: true,
    startedBy: { uid: 7, name: "grace" },
    operators: { scan: { state: "Completed", inputTuples: 0, outputTuples: 3, consoleErrors: [] } },
    errors: [],
  };

  function makeTool(userId: number | undefined = 7) {
    return createGetExecutionTool({
      getRequest: () => ({ userToken: "tok", workflowId: 42, computingUnitId: 3 }),
      getUserId: () => userId,
    });
  }

  const call = (tool: ReturnType<typeof makeTool>, options: { abortSignal?: AbortSignal } = {}) =>
    (tool as any).execute({}, options) as Promise<string>;

  test("is named in snake case like the other read tools, and takes no input", () => {
    expect(TOOL_NAME_GET_EXECUTION).toBe("get_execution");
    expect((makeTool() as any).inputSchema.safeParse({}).success).toBe(true);
  });

  test("reads the execution of the agent's workflow on its computing unit", async () => {
    const fetchSpy = spyOn(globalThis, "fetch").mockResolvedValue(new Response(JSON.stringify(wire), { status: 200 }));

    const text = await call(makeTool());

    expect((fetchSpy.mock.calls[0] as [string])[0]).toMatch(/\/api\/execution\/42\/3$/);
    expect(text).toContain("Started by: grace (the user you work for)");
    expect(text).toContain("- `scan`: Completed, 0 rows in, 3 rows out");
  });

  test("reads the request each call, so the computing unit a later prompt carries is followed", async () => {
    const fetchSpy = spyOn(globalThis, "fetch").mockImplementation(
      (async () => new Response(JSON.stringify(wire), { status: 200 })) as any
    );
    let computingUnitId = 3;
    const tool = createGetExecutionTool({
      getRequest: () => ({ userToken: "tok", workflowId: 42, computingUnitId }),
      getUserId: () => 7,
    });

    await call(tool);
    computingUnitId = 4;
    await call(tool);

    expect(fetchSpy.mock.calls.map(c => String(c[0]).split("/api/execution/")[1])).toEqual(["42/3", "42/4"]);
  });

  test("reports a workflow never executed as a plain answer, not an error", async () => {
    spyOn(globalThis, "fetch").mockResolvedValue(new Response(null, { status: 204 }));

    expect(await call(makeTool())).toBe("The workflow has not been executed on this computing unit.");
  });

  test("does not take a computing unit without the route for a workflow never executed", async () => {
    spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}", { status: 404, statusText: "Not Found" }));

    expect(await call(makeTool())).toBe(
      "[ERROR] Could not read the execution: Reading the execution failed: 404 Not Found"
    );
  });

  test("says when to call it in its own description, which the model gets only with the tool", () => {
    expect((makeTool() as any).description).toContain(
      "Call it when the user asks about an execution you did not start in this conversation"
    );
  });

  test("reports a failed read as a tool error the model can read", async () => {
    spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}", { status: 403, statusText: "Forbidden" }));
    expect(await call(makeTool())).toBe(
      "[ERROR] Could not read the execution: Reading the execution failed: 403 Forbidden"
    );

    mock.restore();
    spyOn(globalThis, "fetch").mockRejectedValue(new Error("connect ECONNREFUSED"));
    expect(await call(makeTool())).toBe("[ERROR] Could not read the execution: connect ECONNREFUSED");
  });

  test("lets a stop reach the agent instead of turning it into a tool error", async () => {
    const abort = Object.assign(new Error("aborted"), { name: "AbortError" });
    spyOn(globalThis, "fetch").mockRejectedValue(abort);

    await expect(call(makeTool(), { abortSignal: new AbortController().signal })).rejects.toBe(abort);
  });
});
