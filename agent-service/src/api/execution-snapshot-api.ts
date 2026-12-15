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
import { getBackendConfig } from "./backend-api";
import { env } from "../config/env";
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
  startTime: z.number(),
  lastUpdateTime: z.number().nullish(),
  operators: z.record(operatorSnapshotSchema),
  errors: z.array(z.object({ type: z.string(), message: z.string(), operatorId: z.string() })),
});

/** The computing unit's address. In Kubernetes each unit is a pod of its own. */
function executionEndpointFor(computingUnitId: number): string {
  return env.EXECUTION_ENDPOINT_TEMPLATE
    ? env.EXECUTION_ENDPOINT_TEMPLATE.replace("{cuid}", String(computingUnitId))
    : getBackendConfig().executionEndpoint;
}

/**
 * The workflow's current or last execution on the computing unit, whoever started it, or null when
 * the workflow has never been executed there. Throws when the computing unit refuses or cannot be
 * read, or answers with something that is not an execution.
 */
export async function fetchExecutionSnapshot(
  request: ExecutionSnapshotRequest,
  options: { abortSignal?: AbortSignal } = {}
): Promise<ExecutionSnapshot | null> {
  const computingUnitId = request.computingUnitId ?? 0;
  const url = `${executionEndpointFor(computingUnitId)}/api/execution/${request.workflowId}/${computingUnitId}`;

  const response = await fetch(url, {
    method: "GET",
    headers: { Authorization: `Bearer ${request.userToken}` },
    signal: options.abortSignal,
  });

  if (response.status === 404) return null;
  if (!response.ok) {
    throw new Error(`Reading the execution failed: ${response.status} ${response.statusText}`);
  }

  return parseExecutionSnapshot(await response.json());
}

/** Validates an execution as the computing unit serializes it. Throws when it is not one. */
export function parseExecutionSnapshot(body: unknown): ExecutionSnapshot {
  const snapshot = executionSnapshotSchema.parse(body);
  return { ...snapshot, lastUpdateTime: snapshot.lastUpdateTime ?? undefined };
}
