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
import { getBackendConfig } from "./backend-api";
import { retrieveStoredResultPage, retrieveStoredResults } from "./result-api";

const TOKEN = "tok-123";

function stubAnswer(body: unknown, init: ResponseInit = { status: 200 }) {
  const text = typeof body === "string" ? body : JSON.stringify(body);
  return spyOn(globalThis, "fetch").mockResolvedValue(new Response(text, init));
}

afterEach(() => {
  mock.restore();
});

describe("retrieveStoredResults", () => {
  // As the Result Service answers for an execution with a table and a visualization.
  const storedResults = [
    { operatorId: "Limit-operator-1", portIndex: 0, outputMode: "SET_SNAPSHOT", rowCount: 250 },
    { operatorId: "BarChart-operator-2", portIndex: 0, outputMode: "SINGLE_SNAPSHOT", rowCount: null },
  ];

  test("GETs the execution's results from the Result Service with the caller's bearer token", async () => {
    const fetchSpy = stubAnswer(storedResults);

    await retrieveStoredResults(TOKEN, 41);

    const [url, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    expect(url).toBe(`${getBackendConfig().resultEndpoint}/api/results/executions/41`);
    expect(init.method).toBeUndefined();
    expect(init.headers).toMatchObject({ Authorization: `Bearer ${TOKEN}` });
  });

  test("returns each result with its operator, its port and its recorded output mode", async () => {
    stubAnswer(storedResults);

    expect(await retrieveStoredResults(TOKEN, 41)).toEqual([
      { operatorId: "Limit-operator-1", portIndex: 0, outputMode: "SET_SNAPSHOT" },
      { operatorId: "BarChart-operator-2", portIndex: 0, outputMode: "SINGLE_SNAPSHOT" },
    ]);
  });

  test("takes a result whose output mode was not recorded", async () => {
    stubAnswer([{ operatorId: "op", portIndex: 0, outputMode: null, rowCount: null }]);

    expect(await retrieveStoredResults(TOKEN, 41)).toEqual([{ operatorId: "op", portIndex: 0, outputMode: null }]);
  });

  test("returns no result for an execution that stored none", async () => {
    stubAnswer([]);

    expect(await retrieveStoredResults(TOKEN, 41)).toEqual([]);
  });

  test("fails with the service's status and reason when it refuses", async () => {
    stubAnswer(
      { code: 403, message: "you cannot read the results of execution 41" },
      { status: 403, statusText: "Forbidden" }
    );

    await expect(retrieveStoredResults(TOKEN, 41)).rejects.toThrow(
      'Failed to retrieve the results of execution 41: 403 Forbidden - {"code":403,"message":"you cannot read the results of execution 41"}'
    );
  });

  test("says that the Result Service cannot be reached when the request itself fails", async () => {
    spyOn(globalThis, "fetch").mockRejectedValue(
      new Error("Unable to connect. Is the computer able to access the url?")
    );

    await expect(retrieveStoredResults(TOKEN, 41)).rejects.toThrow(
      "Failed to retrieve the results of execution 41: the result service cannot be reached " +
        "(Unable to connect. Is the computer able to access the url?)"
    );
  });

  test("fails when the answer is not a list of results", async () => {
    stubAnswer([{ operatorId: "op" }]);

    await expect(retrieveStoredResults(TOKEN, 41)).rejects.toThrow(
      "Failed to retrieve the results of execution 41: the result service's answer cannot be read (0.portIndex: Required)"
    );
  });

  test("gives up when the caller does, with the caller's own reason", async () => {
    const controller = new AbortController();
    const fetchSpy = spyOn(globalThis, "fetch").mockImplementation((async (_url: string, init?: RequestInit) => {
      controller.abort();
      init?.signal?.throwIfAborted();
      return new Response("[]");
    }) as typeof fetch);

    const failure = await retrieveStoredResults(TOKEN, 41, controller.signal).catch(error => error);

    expect((fetchSpy.mock.calls[0] as [string, RequestInit])[1].signal).toBe(controller.signal);
    expect(failure.name).toBe("AbortError");
  });
});

describe("retrieveStoredResultPage", () => {
  // As the Result Service answers for the first two rows of a table of 250.
  const page = {
    table: [
      { id: 0, name: "row-0" },
      { id: 1, name: null },
    ],
    schema: [
      { attributeName: "id", attributeType: "integer" },
      { attributeName: "name", attributeType: "string" },
    ],
    rowCount: 250,
  };

  test("GETs the page of the operator's port, by the execution's id", async () => {
    const fetchSpy = stubAnswer(page);

    await retrieveStoredResultPage(TOKEN, 41, { operatorId: "Limit-operator-1", portIndex: 0 }, 3, 100);

    const [url, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    expect(url).toBe(
      `${getBackendConfig().resultEndpoint}/api/results/executions/41/operators/Limit-operator-1/pages` +
        "?port=0&pageIndex=3&pageSize=100"
    );
    expect(init.headers).toMatchObject({ Authorization: `Bearer ${TOKEN}` });
  });

  test("escapes an operator id that is not safe in a path", async () => {
    const fetchSpy = stubAnswer(page);

    await retrieveStoredResultPage(TOKEN, 41, { operatorId: "my op/1", portIndex: 1 }, 1, 10);

    expect((fetchSpy.mock.calls[0] as [string, RequestInit])[0]).toEndWith(
      "/executions/41/operators/my%20op%2F1/pages?port=1&pageIndex=1&pageSize=10"
    );
  });

  test("returns the page's rows, the result's columns and the result's row count", async () => {
    stubAnswer(page);

    expect(await retrieveStoredResultPage(TOKEN, 41, { operatorId: "op", portIndex: 0 }, 1, 2)).toEqual({
      table: page.table,
      schema: [{ attributeName: "id" }, { attributeName: "name" }],
      rowCount: 250,
    });
  });

  test("fails with the service's status and reason when the result is not there", async () => {
    stubAnswer({ code: 404, message: "no result for operator op" }, { status: 404, statusText: "Not Found" });

    await expect(retrieveStoredResultPage(TOKEN, 41, { operatorId: "op", portIndex: 0 }, 1, 2)).rejects.toThrow(
      'Failed to retrieve page 1 of the result of op: 404 Not Found - {"code":404,"message":"no result for operator op"}'
    );
  });

  test("fails when the answer is not a page", async () => {
    stubAnswer({ table: [], schema: [] });

    await expect(retrieveStoredResultPage(TOKEN, 41, { operatorId: "op", portIndex: 0 }, 1, 2)).rejects.toThrow(
      "Failed to retrieve page 1 of the result of op: the result service's answer cannot be read (rowCount: Required)"
    );
  });

  test("gives up when the caller does", async () => {
    const fetchSpy = stubAnswer(page);
    const controller = new AbortController();

    await retrieveStoredResultPage(TOKEN, 41, { operatorId: "op", portIndex: 0 }, 1, 2, controller.signal);

    expect((fetchSpy.mock.calls[0] as [string, RequestInit])[1].signal).toBe(controller.signal);
  });
});
