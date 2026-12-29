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
import {
  createToolResult,
  createErrorResult,
  formatAddOperatorResult,
  formatModifyOperatorResult,
  formatExecuteOperatorResult,
  formatOperatorError,
  formatOperatorOutput,
  formatSampleTuplesAsTsv,
  getOperatorErrorText,
  tupleColumns,
  tupleToRecord,
  isErrorResult,
} from "./tools-utility";
import { OperatorState, type Tuple } from "../../types/execution";
import { completedResult, executionError, sampleRows } from "../execution-result.test-utils";

describe("getOperatorErrorText", () => {
  test.each([
    ["joins the messages of every fatal error", OperatorState.FAILED, ["e1", "e2"], "e1; e2"],
    ["ignores errors whose message is empty", OperatorState.FAILED, ["", "real"], "real"],
    ["returns an empty string when every error message is empty", OperatorState.COMPLETED, [""], ""],
    ["returns an empty string when there are no errors", OperatorState.COMPLETED, [], ""],
  ] as const)("%s", (_label, state, messages, expected) => {
    expect(getOperatorErrorText({ state, errorMessages: messages.map(message => executionError(message)) })).toBe(
      expected
    );
  });
});

describe("tupleColumns / tupleToRecord", () => {
  const tuple: Tuple = {
    schema: {
      attributes: [
        { attributeName: "z", attributeType: "string" },
        { attributeName: "a", attributeType: "string" },
      ],
    },
    fields: [1, 2],
  };

  test("tupleColumns returns column names in schema order", () => {
    expect(tupleColumns(tuple)).toEqual(["z", "a"]);
  });

  test("tupleToRecord projects fields back onto their column names", () => {
    expect(tupleToRecord(tuple)).toEqual({ z: 1, a: 2 });
  });

  test("tupleColumns is empty for a schema with no attributes", () => {
    expect(tupleColumns({ schema: { attributes: [] }, fields: [] })).toEqual([]);
  });
});

describe("formatSampleTuplesAsTsv", () => {
  test("returns empty string for no tuples or tuples with no columns", () => {
    expect(formatSampleTuplesAsTsv([])).toBe("");
    expect(formatSampleTuplesAsTsv([[0, { schema: { attributes: [] }, fields: [] }]])).toBe("");
  });

  test("formats tab-separated header and row values with index column", () => {
    const rows = [
      { colA: "val1", colB: 10, colC: null, colD: true },
      { colA: "line\nbreak", colB: 20, colC: "NULL", colD: false },
    ];
    const lines = formatSampleTuplesAsTsv(sampleRows(rows)).split("\n");
    expect(lines[0]).toBe("\tcolA\tcolB\tcolC\tcolD");
    expect(lines[1]).toBe("0\tval1\t10\tNaN\ttrue");
    expect(lines[2]).toBe("1\tline\\nbreak\t20\tNaN\tfalse");
  });
});

describe("formatOperatorOutput - charLimit truncation", () => {
  const rows = Array.from({ length: 100 }, (_, i) => ({ a: i, b: "x".repeat(20) }));
  const opInfo = completedResult(sampleRows(rows));

  test("without charLimit keeps every row", () => {
    const out = formatOperatorOutput("op1", opInfo);
    expect(out).toContain("\n0\t0\t");
    expect(out).toContain("\n50\t50\t");
    expect(out).toContain("\n99\t99\t");
  });

  test("charLimit keeps head and tail rows and drops the middle", () => {
    const out = formatOperatorOutput("op1", opInfo, 300);
    expect(out).toContain("Output table shape: (100, 2)");
    expect(out).toContain("\ta\tb");
    expect(out).toContain("\n0\t0\t");
    expect(out).toContain("\n99\t99\t");
    expect(out).not.toContain("\n50\t50\t");
  });

  test("charLimit larger than the table leaves it untouched", () => {
    expect(formatOperatorOutput("op1", opInfo, 1_000_000)).toBe(formatOperatorOutput("op1", opInfo));
  });

  test("tiny charLimit still keeps at least one row", () => {
    const out = formatOperatorOutput("op1", opInfo, 1);
    expect(out).toContain("\n0\t0\t");
  });

  test("visualization content is skipped even when charLimit is set", () => {
    const html = "<html>" + "y".repeat(5000) + "</html>";
    const vizInfo = completedResult(sampleRows([{ "html-content": html }]), undefined, { type: "SetSnapshotMode" });
    const out = formatOperatorOutput("op1", vizInfo, 100_000);
    expect(out).not.toContain("<html>");
    expect(out).toContain("<skipped: visualization content>");
  });
});

describe("createToolResult", () => {
  test.each([
    ["returns the message unchanged", "ok", "ok"],
    ["preserves an empty string", "", ""],
  ])("%s", (_label, text, expected) => {
    expect(createToolResult(text)).toBe(expected);
  });
});

describe("createErrorResult", () => {
  test.each([
    ["wraps the error with the [ERROR] prefix", "boom", "[ERROR] boom"],
    ["keeps the prefix even for empty error text", "", "[ERROR] "],
  ])("%s", (_label, text, expected) => {
    expect(createErrorResult(text)).toBe(expected);
  });
});

describe("isErrorResult", () => {
  test("recognizes output produced by createErrorResult", () => {
    expect(isErrorResult(createErrorResult("boom"))).toBe(true);
  });

  test("does not classify ordinary strings or non-string output as errors", () => {
    expect(isErrorResult("ok")).toBe(false);
    expect(isErrorResult({ error: "boom" })).toBe(false);
  });
});

describe("formatExecuteOperatorResult", () => {
  test("renders the operator id in the standard executed message", () => {
    expect(formatExecuteOperatorResult("op-1")).toBe("Executed operator op-1");
  });
});

describe("formatOperatorError", () => {
  test.each([
    ["includes both operator id and error text", "bad input", "Error on operator op-1: bad input"],
    ["retains the trailing colon and space when error is empty", "", "Error on operator op-1: "],
  ])("%s", (_label, text, expected) => {
    expect(formatOperatorError("op-1", text)).toBe(expected);
  });
});

type Links = Parameters<typeof formatModifyOperatorResult>[1];

/** The link cases the add and modify summaries share. `placement` only keeps each suite's test names. */
function checkLinkSummaries(render: (created?: Links, deleted?: Links) => string, summary: string, placement = "") {
  const link = (source: string) => ({ source, target: "op-1" });

  test(`appends created links${placement} when only createdLinks is provided`, () => {
    expect(render([link("u")])).toBe(summary + ", created links: [u --> op-1]");
  });

  test(`appends deleted links${placement} when only deletedLinks is provided`, () => {
    expect(render(undefined, [link("u")])).toBe(summary + ", deleted links: [u --> op-1]");
  });

  test("places deleted-links segment before created-links segment when both are provided", () => {
    const out = render([link("new")], [link("old")]);
    expect(out).toBe(summary + ", deleted links: [old --> op-1], created links: [new --> op-1]");
    expect(out.indexOf("deleted links")).toBeLessThan(out.indexOf("created links"));
  });
}

describe("formatAddOperatorResult", () => {
  test("emits only the summary when no links are provided", () => {
    expect(formatAddOperatorResult("op-1", 2, 1)).toBe("Added operator op-1, input ports: 2, output ports: 1");
  });

  checkLinkSummaries(
    (...links) => formatAddOperatorResult("op-1", 1, 1, ...links),
    "Added operator op-1, input ports: 1, output ports: 1",
    " after the summary"
  );

  test("treats empty link arrays as absent (length-0 short-circuit)", () => {
    const out = formatAddOperatorResult("op-1", 0, 0, [], []);
    expect(out).toBe("Added operator op-1, input ports: 0, output ports: 0");
    expect(out).not.toContain("links:");
  });

  test("joins multiple link descriptions with a comma separator", () => {
    const out = formatAddOperatorResult("op-1", 1, 1, [
      { source: "a", target: "op-1" },
      { source: "b", target: "op-1" },
    ]);
    expect(out).toContain("created links: [a --> op-1, b --> op-1]");
  });
});

describe("formatModifyOperatorResult", () => {
  test("emits the bare modified summary when no links are provided", () => {
    expect(formatModifyOperatorResult("op-1")).toBe("Operator op-1 modified");
  });

  checkLinkSummaries((...links) => formatModifyOperatorResult("op-1", ...links), "Operator op-1 modified");

  test("treats empty link arrays as absent", () => {
    const out = formatModifyOperatorResult("op-1", [], []);
    expect(out).toBe("Operator op-1 modified");
    expect(out).not.toContain("links:");
  });
});
