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
import { executionUrlFor } from "./backend-api";
import type { ExecutionSnapshot } from "../types/execution";

/** Whose execution to read: the workflow, the computing unit, and the user asking. */
export interface ExecutionSnapshotRequest {
  userToken: string;
  workflowId: number;
  computingUnitId?: number;
}

// The response is untrusted JSON, so it is validated before it enters the service. Fields this
// service does not read are stripped, so the backend can add to the response without failing a read.
const operatorSnapshotSchema = z.object({
  state: z.string(),
  inputTuples: z.number().int().nonnegative(),
  outputTuples: z.number().int().nonnegative(),
  consoleErrors: z.array(z.string()),
});

const executionSnapshotSchema = z.object({
  executionId: z.number().int(),
  executionName: z.string(),
  state: z.string(),
  inMemory: z.boolean(),
  startedBy: z.object({ uid: z.number().int(), name: z.string() }),
  operators: z.record(operatorSnapshotSchema),
  errors: z.array(z.object({ type: z.string(), message: z.string(), operatorId: z.string() })),
});

/**
 * The workflow's current or last execution on the computing unit, whoever started it, or null when
 * the workflow has never been executed there. Throws when the computing unit refuses or cannot be
 * read, or answers with something that is not an execution.
 */
export async function fetchExecutionSnapshot(
  request: ExecutionSnapshotRequest,
  options: { abortSignal?: AbortSignal } = {}
): Promise<ExecutionSnapshot | null> {
  const response = await fetch(executionUrlFor(request.workflowId, request.computingUnitId), {
    method: "GET",
    headers: { Authorization: `Bearer ${request.userToken}` },
    signal: options.abortSignal,
  });

  // Only 204 means "never executed". A 404 is a computing unit that does not serve this route, such
  // as one started before the route existed, and is an error like any other.
  if (response.status === 204) return null;
  if (!response.ok) {
    throw new Error(`Reading the execution failed: ${response.status} ${response.statusText}`);
  }

  return executionSnapshotSchema.parse(await response.json());
}
