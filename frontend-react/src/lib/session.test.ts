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

import { act, renderHook } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { secondsFromNow, signIn, storeToken } from "@/testing/session";
import { useSession } from "./session";

const session = () => renderHook(() => useSession()).result.current;

describe("useSession", () => {
  it("reads the signed-in user from localStorage", () => {
    signIn({ sub: "Ada Lovelace" });

    expect(session()).toMatchObject({ name: "Ada Lovelace" });
  });

  // In base64url, these names exercise "_" and "-" respectively.
  it.each(["李小龙", "Иван Петров"])("decodes UTF-8 name %s", name => {
    signIn({ sub: name });

    expect(session()).toMatchObject({ name });
  });

  it("returns null when no token is stored", () => {
    expect(session()).toBeNull();
  });

  it("returns null once the token has expired", () => {
    signIn({ exp: secondsFromNow(-1) });

    expect(session()).toBeNull();
  });

  it.each([
    ["an account without an email address", { email: null }],
    ["an INACTIVE account", { role: "INACTIVE" }],
  ])("returns null for %s", (_, claims) => {
    signIn(claims);

    expect(session()).toBeNull();
  });

  it.each([
    ["without a subject", { sub: undefined }],
    ["without an expiry", { exp: undefined }],
  ])("returns null for a token %s", (_, claims) => {
    signIn(claims);

    expect(session()).toBeNull();
  });

  it.each(["", "not-a-token", "header.%%%.signature", "header.bm90IEpTT04.signature", "header.bnVsbA.signature"])(
    "returns null for malformed token %j",
    token => {
      storeToken(token);

      expect(session()).toBeNull();
    }
  );

  it("updates on sign-in and sign-out across tabs", () => {
    const { result } = renderHook(() => useSession());
    const hearFromOtherTab = () =>
      act(() => {
        window.dispatchEvent(new StorageEvent("storage"));
      });
    expect(result.current).toBeNull();

    signIn({ sub: "Ada Lovelace" });
    hearFromOtherTab();
    expect(result.current).toMatchObject({ name: "Ada Lovelace" });

    localStorage.clear();
    hearFromOtherTab();
    expect(result.current).toBeNull();
  });
});
