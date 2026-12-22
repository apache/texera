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

/** Default JWT claims matching JwtAuth.scala for a signed-in user whose token expires in a minute. */
const signedInClaims = () => ({
  sub: "Ada Lovelace",
  userId: 1,
  email: "ada@example.com",
  role: "REGULAR",
  avatar: null,
  exp: secondsFromNow(60),
});

/** Returns a timestamp in epoch seconds, the unit of the JWT exp claim. */
export function secondsFromNow(seconds: number): number {
  return Math.floor(Date.now() / 1000) + seconds;
}

/**
 * The claims a test may set: the default ones, and googleAvatar, which tokens issued before the avatar claim
 * was renamed carry in its place.
 */
type Claims = Partial<Record<keyof ReturnType<typeof signedInClaims> | "googleAvatar", unknown>>;

/** Writes a synthetic JWT to localStorage, optionally overriding default claims. */
export function signIn(claims: Claims = {}): void {
  storeToken(`${encode({ alg: "HS256" })}.${encode({ ...signedInClaims(), ...claims })}.signature`);
}

/** Writes a raw token where Angular's AuthService stores it. */
export function storeToken(token: string): void {
  // A literal rather than an import from session.ts, so the specs fail if session.ts reads another key.
  localStorage.setItem("access_token", token);
}

function encode(part: object): string {
  const bytes = new TextEncoder().encode(JSON.stringify(part));
  return btoa(String.fromCharCode(...bytes))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
}
