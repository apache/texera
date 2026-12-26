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
import { fetchExecutionSnapshot } from "./execution-snapshot-api";

/** The response as the computing unit serializes it: an absent Scala Option arrives as null. */
const wire = {
  executionId: 12,
  executionName: "Untitled Execution",
  state: "Failed",
  inMemory: true,
  startedBy: { uid: 7, name: "grace" },
  operators: {
    scan: { state: "Completed", inputTuples: 0, outputTuples: 5000, consoleErrors: [] },
    udf: { state: "Failed", inputTuples: 5000, outputTuples: 0, consoleErrors: ["ValueError: bad row"] },
  },
  errors: [{ type: "EXECUTION_FAILURE", message: "worker lost", operatorId: "udf" }],
};

const request = { userToken: "user-jwt", workflowId: 42, computingUnitId: 3 };

function respond(body: unknown, status = 200) {
  return spyOn(globalThis, "fetch").mockResolvedValue(new Response(JSON.stringify(body), { status }));
}

describe("fetchExecutionSnapshot", () => {
  afterEach(() => {
    mock.restore();
  });

  test("GETs the workflow's execution on the computing unit with the user's token", async () => {
    const fetchSpy = respond(wire);

    const snapshot = await fetchExecutionSnapshot(request);

    expect(fetchSpy).toHaveBeenCalledTimes(1);
    const [url, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    expect(url).toMatch(/\/api\/execution\/42\/3$/);
    expect(init.method).toBe("GET");
    expect(init.headers).toEqual({ Authorization: "Bearer user-jwt" });
    expect(init.body).toBeUndefined();
    expect(snapshot).toEqual(wire);
  });

  test("reads computing unit 0 when the agent has none", async () => {
    const fetchSpy = respond(wire);

    await fetchExecutionSnapshot({ userToken: "user-jwt", workflowId: 42 });

    expect((fetchSpy.mock.calls[0] as [string])[0]).toMatch(/\/api\/execution\/42\/0$/);
  });

  test("passes the abort signal on", async () => {
    const fetchSpy = respond(wire);
    const controller = new AbortController();

    await fetchExecutionSnapshot(request, { abortSignal: controller.signal });

    expect((fetchSpy.mock.calls[0] as [string, RequestInit])[1].signal).toBe(controller.signal);
  });

  test("returns null when the computing unit answers 204: the workflow was never executed there", async () => {
    spyOn(globalThis, "fetch").mockResolvedValue(new Response(null, { status: 204 }));

    expect(await fetchExecutionSnapshot(request)).toBeNull();
  });

  test("throws on a 404, which is a computing unit without this route and not a missing execution", async () => {
    respond({ code: 404, message: "HTTP 404 Not Found" }, 404);

    await expect(fetchExecutionSnapshot(request)).rejects.toThrow("Reading the execution failed: 404");
  });

  test("throws, with the status, when the computing unit refuses or fails", async () => {
    respond({ code: 403 }, 403);
    await expect(fetchExecutionSnapshot(request)).rejects.toThrow("Reading the execution failed: 403");

    mock.restore();
    respond("boom", 500);
    await expect(fetchExecutionSnapshot(request)).rejects.toThrow("Reading the execution failed: 500");
  });

  test("lets a network failure reach the caller", async () => {
    spyOn(globalThis, "fetch").mockRejectedValue(new Error("connect ECONNREFUSED"));

    await expect(fetchExecutionSnapshot(request)).rejects.toThrow("connect ECONNREFUSED");
  });

  test("rejects a response that is not an execution", async () => {
    respond({ success: true });
    await expect(fetchExecutionSnapshot(request)).rejects.toThrow();

    mock.restore();
    respond({
      ...wire,
      operators: { scan: { state: "Completed", inputTuples: -1, outputTuples: 0, consoleErrors: [] } },
    });
    await expect(fetchExecutionSnapshot(request)).rejects.toThrow();

    mock.restore();
    respond({ ...wire, startedBy: { uid: "7", name: "grace" } });
    await expect(fetchExecutionSnapshot(request)).rejects.toThrow();
  });

  test("drops fields it does not read, so the backend can add to or change them", async () => {
    respond({
      ...wire,
      startTime: "not a number",
      lastUpdateTime: null,
      startedBy: { ...wire.startedBy, avatar: "a.png" },
    });

    const snapshot = await fetchExecutionSnapshot(request);

    expect(snapshot).toEqual(wire);
  });
});
