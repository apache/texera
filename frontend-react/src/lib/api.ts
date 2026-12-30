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

import { loadPage } from "@/lib/page-load";
import { getAccessToken, loginUrl, signOut } from "@/lib/session";

/** An error answer from the backend. */
export class HttpError extends Error {
  /** The HTTP status code, such as 404. */
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "HttpError";
    this.status = status;
  }
}

/**
 * Sends a request to the backend, at /api followed by path, and returns the JSON body of the answer, or null when it
 * has none. A body goes out as JSON, as in api.post("/dataset/update/name", { did: 1, name: "Iris" }). An error
 * answer throws an HttpError.
 */
export const api = {
  get: <T>(path: string) => send<T>("GET", path),
  post: <T>(path: string, body?: object) => send<T>("POST", path, body),
  put: <T>(path: string, body?: object) => send<T>("PUT", path, body),
  delete: <T>(path: string) => send<T>("DELETE", path),
};

// The addresses that anyone may read get no token, as in the disallowedRoutes of Angular's JwtModule in
// frontend/src/app/app.module.ts. The backend refuses an invalid token even there, so a stale one would break them.
const anonymousPaths = new Set(["/config/pre-login", "/config/settings/public"]);

/**
 * Sends the request with the signed-in user's token. A 401 to a request that carried the token usually means that the
 * backend refuses a token that has not expired, for example because its secret has changed. As Angular's
 * UnauthorizedHttpInterceptor does, this signs the user out on every such 401 and opens the login page, with the
 * current address as returnUrl. An expired token is never sent, so after a normal expiry a 401 only throws, as in
 * Angular.
 *
 * Two things that the interceptor does are left out: it tells the user that the session has expired, and it ignores a
 * 401 to a sign-in request, such as /auth/login, where it means a wrong password. React sends no sign-in request yet.
 */
async function send<T>(method: string, path: string, body?: object): Promise<T> {
  const token = anonymousPaths.has(path) ? null : getAccessToken();
  const headers = new Headers();
  if (token !== null) headers.set("Authorization", `Bearer ${token}`);
  if (body !== undefined) headers.set("Content-Type", "application/json");

  const response = await fetch(`/api${path}`, { method, headers, body: JSON.stringify(body) });
  const answer = await response.text();
  // No body gives null, as in Angular.
  if (response.ok) return (answer ? JSON.parse(answer) : null) as T;

  // Only while the refused token is still the stored one: not once the first of several such answers has signed the
  // user out, nor once another tab has stored a newer token.
  if (response.status === 401 && token !== null && getAccessToken() === token) {
    signOut();
    loadPage(loginUrl(currentAddress()));
  }
  throw new HttpError(response.status, errorMessage(response, answer));
}

/** The reason that an error answer gives, or its status when it gives none. */
function errorMessage({ status, headers }: Response, answer: string): string {
  const noReason = `HTTP ${status}`;
  // The page of a proxy, or the one that Jetty sends for an error without a body, such as the 401 to a refused token.
  if (headers.get("Content-Type")?.startsWith("text/html")) return noReason;
  try {
    // Dropwizard sends { code, message }. Some services, such as the agent service, send { error }.
    const reason = JSON.parse(answer) as { message?: string; error?: unknown } | null;
    return reason?.message ?? (typeof reason?.error === "string" ? reason.error : noReason);
  } catch {
    // Some endpoints send only the reason, as plain text.
    return answer || noReason;
  }
}

/** The current address without the base path, which is the address of the same page in the Angular frontend. */
function currentAddress(): string {
  const { pathname, search, hash } = window.location;
  return pathname.slice(import.meta.env.BASE_URL.length - 1) + search + hash;
}
