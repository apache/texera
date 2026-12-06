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

import { describe, expect, test } from "bun:test";
import { adaptExecutionNotCreated, adaptLegacySyncExecutionResult, parseExecutionCreated } from "./execution-api";
import { ConsoleMessageType, OperatorState, WorkflowExecutionState, WorkflowFatalErrorType } from "../types/execution";

describe("parseExecutionCreated", () => {
  test("reads the id of the execution", () => {
    expect(parseExecutionCreated({ eid: 12 })).toBe(12);
  });

  test("rejects an answer without one", () => {
    for (const answer of [{}, { eid: "12" }, { eid: null }, null, "12"]) {
      expect(() => parseExecutionCreated(answer)).toThrow("Invalid create-execution response");
    }
  });
});

describe("adaptExecutionNotCreated", () => {
  test("turns the error of each operator into a compilation error", () => {
    const summary = adaptExecutionNotCreated(
      400,
      JSON.stringify({
        code: 400,
        message: "2 operators have an error.",
        operatorErrors: {
          scan: { message: "no file selected", details: "stack", operatorId: "scan" },
          filter: { message: "no input" },
        },
      })
    );

    expect(summary.state).toBe(WorkflowExecutionState.COMPILATION_FAILED);
    expect(summary.operators).toEqual({});
    expect(summary.errors.map(error => [error.type.name, error.operatorId, error.message])).toEqual([
      [WorkflowFatalErrorType.COMPILATION_ERROR, "scan", "no file selected"],
      [WorkflowFatalErrorType.COMPILATION_ERROR, "filter", "no input"],
    ]);
  });

  test("keeps the reason of the Dashboard Service when no operator has an error", () => {
    const answers = [
      { code: 400, message: "The links form a cycle.", operatorErrors: {} },
      { code: 503, message: "The computing unit could not be reached." },
      { code: 503, message: "The computing unit could not be reached.", operatorErrors: null },
    ];
    for (const answer of answers) {
      const summary = adaptExecutionNotCreated(answer.code, JSON.stringify(answer));

      expect(summary.state).toBe(WorkflowExecutionState.ERROR);
      expect(summary.errors).toHaveLength(1);
      expect(summary.errors[0]).toMatchObject({
        type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
        message: answer.message,
        operatorId: "",
      });
    }
  });

  test("gives the status and the body of an answer that is not one of the Dashboard Service", () => {
    for (const body of ["<html>Bad Gateway</html>", "[]", "{}", ""]) {
      expect(adaptExecutionNotCreated(502, body).errors[0].message).toBe(`502 - ${body}`);
    }
  });
});

describe("adaptLegacySyncExecutionResult", () => {
  test("normalizes sampled table rows, row gaps, counts, and console messages", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: true,
      state: "Completed",
      operators: {
        target: {
          state: "Completed",
          inputTuples: 10,
          outputTuples: 10,
          resultMode: "table",
          result: [
            { __row_index__: 2, name: "alice", score: 1, active: true },
            { __row_index__: 9, name: null, score: { nested: "value" }, active: false },
          ],
          totalRowCount: 10,
          displayedRows: 2,
          truncated: true,
          consoleLogs: [{ msgType: "PRINT", title: "WARNING: sampled", message: "sampled" }],
          warnings: ["WARNING: sampled"],
        },
      },
    });

    expect(summary).not.toHaveProperty("success");
    expect(summary).toMatchObject({
      state: WorkflowExecutionState.COMPLETED,
      errors: [],
      operators: {
        target: {
          state: OperatorState.COMPLETED,
          errorMessages: [],
          consoleMessages: [{ msgType: ConsoleMessageType.PRINT, title: "WARNING: sampled", message: "sampled" }],
          resultSummary: {
            resultMode: { type: "PaginationMode" },
            totalTuplesCount: 10,
          },
        },
      },
    });
    expect(summary.operators.target.resultSummary?.sampleTuples).toEqual([
      [
        2,
        {
          schema: {
            attributes: [
              { attributeName: "name", attributeType: "string" },
              { attributeName: "score", attributeType: "string" },
              { attributeName: "active", attributeType: "string" },
            ],
          },
          fields: ["alice", "1", "true"],
        },
      ],
      [
        9,
        {
          schema: {
            attributes: [
              { attributeName: "name", attributeType: "string" },
              { attributeName: "score", attributeType: "string" },
              { attributeName: "active", attributeType: "string" },
            ],
          },
          fields: [null, '{"nested":"value"}', "false"],
        },
      ],
    ]);
  });

  test("normalizes visualization markers without exposing backend metadata columns", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: true,
      state: "Completed",
      operators: {
        chart: {
          state: "Completed",
          inputTuples: 1,
          outputTuples: 1,
          resultMode: "visualization",
          result: [{ __is_visualization__: true, "html-content": "<p>chart</p>" }],
          totalRowCount: 1,
        },
      },
    });

    expect(summary.operators.chart.resultSummary).toEqual({
      resultMode: { type: "SetSnapshotMode" },
      sampleTuples: [
        [
          0,
          {
            schema: { attributes: [{ attributeName: "html-content", attributeType: "string" }] },
            fields: ["<p>chart</p>"],
          },
        ],
      ],
      totalTuplesCount: 1,
    });
  });

  test("turns operator and workflow error strings into execution failures", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: false,
      state: "Failed",
      operators: {
        broken: {
          state: "Failed",
          inputTuples: 0,
          outputTuples: 0,
          resultMode: "table",
          error: "operator exploded",
        },
      },
      errors: ["workflow stopped"],
    });

    expect(summary.operators.broken.errorMessages[0]).toMatchObject({
      type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
      message: "operator exploded",
      operatorId: "broken",
    });
    expect(summary.errors).toHaveLength(1);
    expect(summary.errors[0]).toMatchObject({
      type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
      message: "workflow stopped",
      operatorId: "",
    });
  });

  test("normalizes a completed legacy failure to the failed state", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: false,
      state: "Completed",
      operators: {
        target: {
          state: "Completed",
          inputTuples: 1,
          outputTuples: 1,
          resultMode: "table",
          error: "console error",
        },
      },
    });

    expect(summary).not.toHaveProperty("success");
    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
  });

  test("lists an error once that several workers report", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: false,
      state: "Failed",
      operators: {},
      errors: ["out of memory", "out of memory", "connection lost"],
    });

    expect(summary.state).toBe(WorkflowExecutionState.FAILED);
    expect(summary.errors.map(error => error.message)).toEqual(["out of memory", "connection lost"]);
  });

  test("keeps an absent materialized result absent and defaults optional errors to empty", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: true,
      state: "Completed",
      operators: {
        sink: {
          state: "Completed",
          inputTuples: 0,
          outputTuples: 0,
          resultMode: "table",
        },
      },
    });

    expect(summary.errors).toEqual([]);
    expect(summary.operators.sink.resultSummary).toBeUndefined();
    expect(summary.operators.sink.consoleMessages).toBeUndefined();
  });

  test("drops console messages of an unrecognized type instead of rejecting the run", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: true,
      state: "Completed",
      operators: {
        target: {
          state: "Completed",
          outputTuples: 1,
          resultMode: "table",
          result: [{ value: "x" }],
          consoleLogs: [
            { msgType: "UNRECOGNIZED", title: "from a newer engine", message: "" },
            { msgType: "PRINT", title: "WARNING: kept", message: "" },
          ],
        },
      },
    });

    expect(summary.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(summary.operators.target.consoleMessages).toEqual([
      { msgType: ConsoleMessageType.PRINT, title: "WARNING: kept", message: "" },
    ]);
  });

  test("leaves console messages absent when none has a recognized type", () => {
    const summary = adaptLegacySyncExecutionResult({
      success: true,
      state: "Completed",
      operators: {
        target: {
          state: "Completed",
          outputTuples: 0,
          resultMode: "table",
          consoleLogs: [{ msgType: "UNRECOGNIZED", title: "", message: "" }],
        },
      },
    });

    expect(summary.operators.target.consoleMessages).toBeUndefined();
  });

  test("does not require legacy fields the adapter never reads", () => {
    // inputTuples, inputPortShapes, displayedRows, truncated and warnings are not
    // part of the canonical model, so their absence must not fail the run.
    const summary = adaptLegacySyncExecutionResult({
      success: true,
      state: "Completed",
      operators: { target: { state: "Completed", outputTuples: 3, resultMode: "table", result: [] } },
    });

    expect(summary.operators.target.resultSummary?.totalTuplesCount).toBe(3);
  });

  test("rejects a malformed response instead of trusting an unchecked cast", () => {
    expect(() => adaptLegacySyncExecutionResult({ success: "yes", state: "Completed", operators: {} })).toThrow(
      "Invalid legacy sync-execution response"
    );
  });

  test("rejects an unsupported legacy result mode", () => {
    expect(() =>
      adaptLegacySyncExecutionResult({
        success: true,
        state: "Completed",
        operators: {
          target: {
            state: "Completed",
            inputTuples: 1,
            outputTuples: 1,
            resultMode: "delta",
          },
        },
      })
    ).toThrow("Invalid legacy sync-execution response");
  });

  test("rejects malformed row-index metadata", () => {
    expect(() =>
      adaptLegacySyncExecutionResult({
        success: true,
        state: "Completed",
        operators: {
          target: {
            state: "Completed",
            inputTuples: 1,
            outputTuples: 1,
            resultMode: "table",
            result: [{ __row_index__: "first", value: "x" }],
          },
        },
      })
    ).toThrow("Invalid __row_index__ for sampled row 0");
  });
});
