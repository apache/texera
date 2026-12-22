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

const roles = ["RESTRICTED", "REGULAR", "ADMIN"] as const;

/** The roles of a signed-in user, as UserRoleEnum names them in the backend. INACTIVE counts as signed out. */
export type Role = (typeof roles)[number];

/** Authenticated user parsed from the JWT access token, as Angular's AuthService.loginWithExistingToken reads it. */
export interface Session {
  /** The user's id, from the userId claim. */
  uid: number;
  name: string;
  email: string;
  role: Role;
  /** Address of the user's picture from their identity provider, or undefined when they have none. */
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
 * The address of Angular's login page. After the sign-in, Angular opens returnUrl if it is one of its own pages,
 * and its workflows page otherwise, as for a React page.
 */
export function loginUrl(returnUrl: string): string {
  return `/login?${new URLSearchParams({ returnUrl })}`;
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
    const { sub, userId, email, role, avatar, googleAvatar, exp } = JSON.parse(
      new TextDecoder().decode(bytes)
    ) as Record<string, unknown>;
    if (typeof sub !== "string" || typeof userId !== "number" || typeof exp !== "number") return null;
    // Treat incomplete (missing email) or INACTIVE accounts as signed out, matching Angular AuthService.
    if (typeof email !== "string" || !email || !isRole(role)) return null;
    // The claim was googleAvatar until the avatar stopped being Google-specific. As in Angular's AuthService,
    // either name is accepted, because tokens issued before the rename stay valid for a week; the fallback can go
    // once they have all expired.
    const picture = avatar ?? googleAvatar;
    return {
      uid: userId,
      name: sub,
      email,
      role,
      avatar: typeof picture === "string" && picture ? picture : undefined,
      expiresAt: exp * 1000,
    };
  } catch {
    return null;
  }
}

function isRole(value: unknown): value is Role {
  return roles.some(role => role === value);
}
