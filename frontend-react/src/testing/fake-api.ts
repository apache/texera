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

/**
 * A fake of the Texera backend. setup.ts puts it in place of fetch before each test, so the requests that the
 * app sends to /api get the answers set here and never reach a server.
 */

/** A request that the app sent to /api. */
export interface ApiRequest {
  method: string;
  /** The address under /api, with its query string, such as "/config/gui". */
  path: string;
  headers: Headers;
  /** The JSON body, or undefined when the request has none. */
  body: unknown;
}

/**
 * What a new Texera answers to the requests that the app sends on every page: the fields that the app reads, with
 * the defaults in common/config/src/main/resources.
 */
const defaultAnswers: Record<string, unknown> = {
  "GET /config/pre-login": { attributionEnabled: false },
  "GET /config/gui": { warehouseEnabled: true },
  "GET /config/settings/public": {
    logo: "assets/logos/logo.png",
    mini_logo: "assets/logos/full_logo_small.png",
    favicon: "assets/logos/favicon-32x32.png",
    hub_enabled: "true",
    home_enabled: "true",
    workflow_enabled: "true",
    dataset_enabled: "true",
    model_enabled: "false",
    your_work_enabled: "true",
    workflows_enabled: "true",
    datasets_enabled: "true",
    models_enabled: "false",
    compute_enabled: "true",
    quota_enabled: "true",
    forum_enabled: "false",
    about_enabled: "true",
  },
};

let answers = new Map(Object.entries(defaultAnswers));
let requests: ApiRequest[] = [];
let unanswered: string[] = [];

/**
 * Sets what the fake backend answers. A key is a method and an address under /api, such as "GET /config/gui".
 * A value is the JSON body of a 200 response, or a Response for any other answer, such as
 * `new Response(null, { status: 401 })`. A key that is set again replaces the earlier answer.
 */
export function fakeApi(more: Record<string, unknown>): void {
  for (const [request, answer] of Object.entries(more)) answers.set(request, answer);
}

/** The requests that the app sent to /api, oldest first. */
export function apiRequests(): ApiRequest[] {
  return [...requests];
}

/** Answers a request in place of fetch. A request that has no answer gets a 404 and fails the test. */
export function fakeFetch(address: string, { method = "GET", headers, body }: RequestInit = {}): Promise<Response> {
  const path = address.replace(/^\/api/, "");
  const key = `${method} ${path}`;
  if (!address.startsWith("/api/") || !answers.has(key)) {
    unanswered.push(`${method} ${address}`);
    return Promise.resolve(new Response(null, { status: 404 }));
  }
  requests.push({ method, path, headers: new Headers(headers), body: body && JSON.parse(body as string) });
  const answer = answers.get(key);
  return Promise.resolve(answer instanceof Response ? answer.clone() : Response.json(answer));
}

/** Restores the default answers and forgets the requests. Returns the requests that had no answer. */
export function resetFakeApi(): string[] {
  const missed = unanswered;
  answers = new Map(Object.entries(defaultAnswers));
  requests = [];
  unanswered = [];
  return missed;
}
