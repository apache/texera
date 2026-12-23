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

import { useSyncExternalStore } from "react";

/** Authenticated user parsed from the JWT access token. */
export interface Session {
  name: string;
  /** The role, as UserRoleEnum names it in the backend, such as REGULAR or ADMIN. */
  role: string;
  /** The address of the user's picture from their identity provider, or undefined when they have none. */
  avatar?: string;
  /** Expiration timestamp in epoch milliseconds. */
  expiresAt: number;
}

// Must match TOKEN_KEY in Angular's AuthService so both UIs share the session.
const tokenKey = "access_token";

// Longest delay setTimeout supports (about 24.8 days); a longer one fires immediately.
const maxTimerDelay = 2 ** 31 - 1;

/** Returns the current session or null. Updates when another tab signs in or out and when the token expires. */
export function useSession(): Session | null {
  return useSyncExternalStore(subscribe, getSession);
}

/** Whether the user is an administrator, who may open the pages under /admin. */
export function isAdmin(session: Session | null): boolean {
  return session?.role === "ADMIN";
}

/**
 * Signs the user out of both frontends by removing the token they share. Open another page after it, as api.ts does:
 * in this tab, useSession() does not hear of it.
 */
export function signOut(): void {
  localStorage.removeItem(tokenKey);
}

/**
 * The address of Angular's login page. After the sign-in, it opens returnUrl, the address of an Angular page. From the
 * start page, "/", it opens the workflows page, as Angular does.
 */
export function loginUrl(returnUrl: string): string {
  return returnUrl === "/" ? "/login" : `/login?${new URLSearchParams({ returnUrl })}`;
}

/** The token to send to the backend: the signed-in user's, or null when nobody is signed in or it has expired. */
export function getAccessToken(): string | null {
  return getSession() === null ? null : localStorage.getItem(tokenKey);
}

function subscribe(onChange: () => void): () => void {
  let expiryTimer: ReturnType<typeof setTimeout> | undefined;

  function notify() {
    watchExpiry();
    onChange();
  }

  /** Schedules notify for the moment the stored token expires. */
  function watchExpiry() {
    clearTimeout(expiryTimer);
    const session = getSession();
    if (session === null) return;
    // A longer wait is cut to the longest delay; notify then schedules the rest.
    expiryTimer = setTimeout(notify, Math.min(session.expiresAt - Date.now(), maxTimerDelay));
  }

  watchExpiry();
  window.addEventListener("storage", notify);
  return () => {
    clearTimeout(expiryTimer);
    window.removeEventListener("storage", notify);
  };
}

// Cache the parsed session per raw token so useSyncExternalStore gets a stable reference.
let lastRead: { token: string | null; session: Session | null } = { token: null, session: null };

/** Returns the current session or null, for code outside a component, such as a route's beforeLoad. */
export function getSession(): Session | null {
  const token = localStorage.getItem(tokenKey);
  if (token !== lastRead.token) lastRead = { token, session: token === null ? null : readToken(token) };
  const { session } = lastRead;
  return session !== null && session.expiresAt > Date.now() ? session : null;
}

/** Decodes JWT claims written by JwtAuth.scala (signature verification happens server-side). */
function readToken(token: string): Session | null {
  try {
    const payload = token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/");
    const bytes = Uint8Array.from(atob(payload), char => char.charCodeAt(0));
    const { sub, email, role, avatar, exp } = JSON.parse(new TextDecoder().decode(bytes)) as Record<string, unknown>;
    if (typeof sub !== "string" || typeof role !== "string" || typeof exp !== "number") return null;
    // Treat incomplete (missing email) or INACTIVE accounts as signed out, matching Angular AuthService.
    if (!email || role === "INACTIVE") return null;
    return { name: sub, role, avatar: typeof avatar === "string" ? avatar : undefined, expiresAt: exp * 1000 };
  } catch {
    return null;
  }
}
