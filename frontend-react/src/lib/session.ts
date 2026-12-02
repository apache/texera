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
  /** Expiration timestamp in epoch milliseconds. */
  expiresAt: number;
}

// Must match TOKEN_KEY in Angular's AuthService so both UIs share the session.
const tokenKey = "access_token";

/** Returns the current session or null, staying in sync with storage changes across tabs. */
export function useSession(): Session | null {
  return useSyncExternalStore(subscribe, getSession);
}

function subscribe(onChange: () => void): () => void {
  window.addEventListener("storage", onChange);
  return () => window.removeEventListener("storage", onChange);
}

// Cache the parsed session per raw token so useSyncExternalStore gets a stable reference.
let lastRead: { token: string | null; session: Session | null } = { token: null, session: null };

function getSession(): Session | null {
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
    const { sub, email, role, exp } = JSON.parse(new TextDecoder().decode(bytes)) as Record<string, unknown>;
    if (typeof sub !== "string" || typeof exp !== "number") return null;
    // Treat incomplete (missing email) or INACTIVE accounts as signed out, matching Angular AuthService.
    if (!email || role === "INACTIVE") return null;
    return { name: sub, expiresAt: exp * 1000 };
  } catch {
    return null;
  }
}
