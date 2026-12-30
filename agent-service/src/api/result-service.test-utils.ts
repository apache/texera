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

// A stand-in for the Result Service, for specs: its `fetch` answers the routes the agent service
// reads as the service does (ResultResource in result-service), for the one execution it holds.

type Row = Record<string, unknown>;

/** A result the execution stored, as a spec describes it. */
export interface FakeStoredResult {
  readonly columns: string[];
  readonly rows: Row[];
  /** The mode the result's port is recorded with. A table's, "SET_SNAPSHOT", unless given. */
  readonly outputMode?: string | null;
  /** The output port the result belongs to. The first, 0, unless given. */
  readonly portIndex?: number;
  /** How many rows the service counts. Those it has, unless given. */
  readonly rowCount?: number;
}

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

export class FakeResultService {
  /** The execution it holds the results of. Any other is refused, like one the caller may not read. */
  executionId = 1;
  /** The results that execution stored, by operator. */
  results: Record<string, FakeStoredResult> = {};

  /** The address of each request received, in order. */
  readonly urls: URL[] = [];
  /** The Authorization header of each request received, in order. */
  readonly authorizations: (string | null)[] = [];

  /** The pages asked for, in order. */
  get pagesRead(): { operatorId: string; port: number; pageIndex: number; pageSize: number }[] {
    return this.urls.flatMap(url => {
      const operatorId = /\/operators\/([^/]+)\/pages$/.exec(url.pathname)?.[1];
      if (operatorId === undefined) {
        return [];
      }
      const parameter = (name: string) => Number(url.searchParams.get(name));
      return [
        {
          operatorId: decodeURIComponent(operatorId),
          port: parameter("port"),
          pageIndex: parameter("pageIndex"),
          pageSize: parameter("pageSize"),
        },
      ];
    });
  }

  /** Stands in for the global `fetch`. */
  readonly fetch = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const url = new URL(String(input));
    this.urls.push(url);
    this.authorizations.push(new Headers(init?.headers).get("Authorization"));
    init?.signal?.throwIfAborted();

    const route = /^\/api\/results\/executions\/(\d+)(?:\/operators\/([^/]+)\/pages)?$/.exec(url.pathname);
    if (!route) {
      return json(404, { code: 404, message: "HTTP 404 Not Found" });
    }
    const [, executionId, operatorId] = route;
    if (Number(executionId) !== this.executionId) {
      return json(403, { code: 403, message: `you cannot read the results of execution ${executionId}` });
    }
    return operatorId === undefined
      ? json(200, this.storedResults())
      : this.page(decodeURIComponent(operatorId), url.searchParams);
  };

  private storedResults(): unknown[] {
    return Object.entries(this.results).map(([operatorId, result]) => ({
      operatorId,
      portIndex: result.portIndex ?? 0,
      outputMode: result.outputMode === undefined ? "SET_SNAPSHOT" : result.outputMode,
      rowCount: result.rowCount ?? result.rows.length,
    }));
  }

  private page(operatorId: string, parameters: URLSearchParams): Response {
    const result = this.results[operatorId];
    const port = Number(parameters.get("port") ?? 0);
    if (!result || (result.portIndex ?? 0) !== port) {
      return json(404, { code: 404, message: `no result for operator ${operatorId}, port ${port}` });
    }
    const pageSize = Number(parameters.get("pageSize") ?? 10);
    const from = (Number(parameters.get("pageIndex") ?? 1) - 1) * pageSize;
    return json(200, {
      table: result.rows.slice(from, from + pageSize),
      schema: result.columns.map(attributeName => ({ attributeName, attributeType: "string" })),
      rowCount: result.rowCount ?? result.rows.length,
    });
  }
}
