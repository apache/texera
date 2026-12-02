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

/** Default JWT claims matching JwtAuth.scala for a signed-in user. */
const signedInClaims = {
  sub: "Ada Lovelace",
  userId: 1,
  email: "ada@example.com",
  role: "REGULAR",
  avatar: null,
  exp: secondsFromNow(60),
};

export function secondsFromNow(seconds: number): number {
  return Math.floor(Date.now() / 1000) + seconds;
}

/** Writes a synthetic JWT to localStorage, optionally overriding default claims. */
export function signIn(claims: Partial<Record<keyof typeof signedInClaims, unknown>> = {}): void {
  storeToken(`${encode({ alg: "HS256" })}.${encode({ ...signedInClaims, ...claims })}.signature`);
}

export function storeToken(token: string): void {
  localStorage.setItem("access_token", token);
}

function encode(part: object): string {
  const bytes = new TextEncoder().encode(JSON.stringify(part));
  return btoa(String.fromCharCode(...bytes))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
}
