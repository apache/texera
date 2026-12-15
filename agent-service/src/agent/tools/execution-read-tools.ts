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

import { z } from "zod";
import { tool } from "ai";
import { fetchExecutionSnapshot, type ExecutionSnapshotRequest } from "../../api/execution-snapshot-api";
import type { ExecutionSnapshot } from "../../types/execution";
import { createErrorResult } from "./tools-utility";

export const TOOL_NAME_GET_EXECUTION = "get_execution";

/** The name the agent service gives every execution it starts. */
const AGENT_EXECUTION_NAME = "agent-execution";

/** An operator can log an error per tuple; the newest ones are the ones to act on. */
const MAX_CONSOLE_ERRORS_PER_OPERATOR = 3;

// A Python traceback names its cause on its last line, so a long error keeps both ends.
const ERROR_HEAD_CHARS = 1500;
const ERROR_TAIL_CHARS = 500;

/** The engine files an error it cannot place under this name. */
const UNKNOWN_OPERATOR = "unknown operator";

export interface ExecutionReadContext {
  /** Read each call: the workflow's computing unit can change between prompts. */
  getRequest: () => ExecutionSnapshotRequest;
  /** The user the agent works for, to tell their executions from another user's. */
  getUserId: () => number | undefined;
}

export function createGetExecutionTool(context: ExecutionReadContext) {
  return tool({
    description:
      "Get the workflow's current or last execution on the computing unit, whoever started it (the user " +
      "from the canvas, another user, or an agent): its state, each operator's state and row counts, and " +
      "its errors. It executes nothing and returns no records.",
    inputSchema: z.object({}),
    execute: async (_args: Record<string, never>, options: { abortSignal?: AbortSignal }) => {
      try {
        const snapshot = await fetchExecutionSnapshot(context.getRequest(), { abortSignal: options?.abortSignal });
        return describeExecution(snapshot, context.getUserId());
      } catch (error: any) {
        if (error?.name === "AbortError") throw error;
        return createErrorResult(`Could not read the execution: ${error?.message || String(error)}`);
      }
    },
  });
}

/** What get_execution returns. */
export function describeExecution(snapshot: ExecutionSnapshot | null, userId?: number): string {
  if (!snapshot) return "The workflow has not been executed on this computing unit.";

  const lines = describeExecutionHeader(snapshot, userId);

  if (!snapshot.inMemory) {
    lines.push(
      "",
      "The computing unit no longer holds this execution: the state is the last one recorded, and its " +
        "operators and errors can no longer be read."
    );
    return lines.join("\n");
  }

  lines.push("", "## Operators");
  const operatorIds = Object.keys(snapshot.operators).sort();
  if (operatorIds.length === 0) lines.push("No operator has reported yet.");
  for (const operatorId of operatorIds) {
    const operator = snapshot.operators[operatorId]!;
    lines.push(
      `- \`${operatorId}\`: ${operator.state}, ${operator.inputTuples} rows in, ${operator.outputTuples} rows out`
    );
    const shown = operator.consoleErrors.slice(-MAX_CONSOLE_ERRORS_PER_OPERATOR);
    const earlier = operator.consoleErrors.length - shown.length;
    if (earlier > 0) lines.push(`  (${earlier} earlier console ${earlier === 1 ? "error" : "errors"} not shown)`);
    for (const error of shown) lines.push(indent(`Console error: ${shorten(error)}`));
  }

  if (snapshot.errors.length > 0) {
    lines.push("", "## Errors");
    for (const error of snapshot.errors) {
      const placed = error.operatorId !== "" && error.operatorId !== UNKNOWN_OPERATOR;
      const where = placed ? ` (operator \`${error.operatorId}\`)` : "";
      lines.push(indent(`${error.type}${where}: ${shorten(error.message)}`, "- "));
    }
  }

  return lines.join("\n");
}

/** Which execution it is, who started it and its state: one line each. */
export function describeExecutionHeader(snapshot: ExecutionSnapshot, userId?: number): string[] {
  return [
    `Execution ${snapshot.executionId} ("${snapshot.executionName}")`,
    `Started by: ${describeStarter(snapshot, userId)}`,
    `State: ${snapshot.state}`,
  ];
}

function describeStarter(snapshot: ExecutionSnapshot, userId?: number): string {
  const { uid, name } = snapshot.startedBy;
  const who =
    userId === undefined ? name : uid === userId ? `${name} (the user you work for)` : `${name} (another user)`;
  return snapshot.executionName === AGENT_EXECUTION_NAME ? `${who}, through an agent` : who;
}

function shorten(text: string): string {
  if (text.length <= ERROR_HEAD_CHARS + ERROR_TAIL_CHARS) return text;
  const omitted = text.length - ERROR_HEAD_CHARS - ERROR_TAIL_CHARS;
  return `${text.slice(0, ERROR_HEAD_CHARS)}\n... (${omitted} characters omitted) ...\n${text.slice(-ERROR_TAIL_CHARS)}`;
}

/** Keeps a multi-line text inside its list item. */
function indent(text: string, first = "  "): string {
  const [head, ...rest] = text.split("\n");
  return [`${first}${head}`, ...rest.map(line => `  ${line}`)].join("\n");
}
