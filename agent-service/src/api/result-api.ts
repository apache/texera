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
import { createAuthHeaders } from "./auth-api";

/**
 * The Result Service's routes for the results an execution stored (ResultResource in
 * result-service), which the canvas reads its result panel from. The frontend's counterpart is
 * StoredResultService. Each answer is validated as it arrives, since it is JSON from another
 * service.
 */

const RESULT_BASE_URL = "results";

/** The output mode a visualization's port is recorded with (OutputModeEnum in amber). */
export const SINGLE_SNAPSHOT_OUTPUT_MODE = "SINGLE_SNAPSHOT";

const storedResultSchema = z.object({
  operatorId: z.string(),
  portIndex: z.number(),
  // The port's output mode, such as "SET_SNAPSHOT". Null where the execution did not record it.
  outputMode: z.string().nullish(),
});

const storedResultPageSchema = z.object({
  table: z.array(z.record(z.unknown())),
  schema: z.array(z.object({ attributeName: z.string() })),
  // The whole result's row count, not the page's.
  rowCount: z.number(),
});

/** A result an execution stored: the table of one output port of one operator. */
export type StoredResult = z.output<typeof storedResultSchema>;
export type StoredResultPage = z.output<typeof storedResultPageSchema>;
export type ResultRow = StoredResultPage["table"][number];

async function retrieve<Output>(
  token: string,
  path: string,
  what: string,
  schema: z.ZodType<Output, z.ZodTypeDef, unknown>,
  signal?: AbortSignal
): Promise<Output> {
  const url = `${getBackendConfig().resultEndpoint}/api/${RESULT_BASE_URL}/${path}`;
  const response = await fetch(url, { headers: createAuthHeaders(token), signal }).catch((error: unknown) => {
    if (signal?.aborted) {
      throw error;
    }
    // The cause alone does not say which service the caller was reading from.
    const cause = error instanceof Error ? error.message : String(error);
    throw new Error(`Failed to retrieve ${what}: the result service cannot be reached (${cause})`);
  });
  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(`Failed to retrieve ${what}: ${response.status} ${response.statusText} - ${errorText}`);
  }

  const answer = schema.safeParse(await response.json());
  if (!answer.success) {
    const reason = answer.error.issues.map(issue => `${issue.path.join(".")}: ${issue.message}`).join("; ");
    throw new Error(`Failed to retrieve ${what}: the result service's answer cannot be read (${reason})`);
  }
  return answer.data;
}

/** The results an execution stored: one for each output port that has a table. */
export function retrieveStoredResults(
  token: string,
  executionId: number,
  signal?: AbortSignal
): Promise<ReadonlyArray<StoredResult>> {
  return retrieve(
    token,
    `executions/${executionId}`,
    `the results of execution ${executionId}`,
    z.array(storedResultSchema),
    signal
  );
}

/**
 * One page of a stored result. `pageIndex` starts from 1. A long value comes as a preview of it,
 * except in a visualization, which comes whole.
 */
export function retrieveStoredResultPage(
  token: string,
  executionId: number,
  result: Pick<StoredResult, "operatorId" | "portIndex">,
  pageIndex: number,
  pageSize: number,
  signal?: AbortSignal
): Promise<StoredResultPage> {
  const query = new URLSearchParams({
    port: String(result.portIndex),
    pageIndex: String(pageIndex),
    pageSize: String(pageSize),
  });
  return retrieve(
    token,
    `executions/${executionId}/operators/${encodeURIComponent(result.operatorId)}/pages?${query}`,
    `page ${pageIndex} of the result of ${result.operatorId}`,
    storedResultPageSchema,
    signal
  );
}
