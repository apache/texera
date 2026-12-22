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
import { describe, expect, it, vi } from "vitest";
import { secondsFromNow, signIn, storeToken } from "@/testing/sign-in";
import { getSession, isAdmin, loginUrl, useSession } from "./session";

const session = () => renderHook(() => useSession()).result.current;

const hearFromOtherTab = () =>
  act(() => {
    window.dispatchEvent(new StorageEvent("storage"));
  });

const waitSeconds = (seconds: number) =>
  act(() => {
    vi.advanceTimersByTime(seconds * 1000);
  });

const waitForNextTimer = () =>
  act(() => {
    vi.advanceTimersToNextTimer();
  });

describe("useSession", () => {
  it("reads the signed-in user from localStorage", () => {
    signIn({ sub: "Ada Lovelace" });

    expect(session()).toMatchObject({ name: "Ada Lovelace" });
  });

  it("reads the user's id, email address, role and avatar from the token", () => {
    signIn({ userId: 7, email: "ada@example.com", role: "ADMIN", avatar: "https://example.com/ada.png" });

    expect(session()).toMatchObject({
      uid: 7,
      email: "ada@example.com",
      role: "ADMIN",
      avatar: "https://example.com/ada.png",
    });
  });

  // Tokens issued before the claim was renamed to avatar carry googleAvatar.
  it("reads the avatar from the googleAvatar claim of an older token", () => {
    signIn({ avatar: undefined, googleAvatar: "https://example.com/ada.png" });

    expect(session()).toMatchObject({ avatar: "https://example.com/ada.png" });
  });

  it("has no avatar when the token names none", () => {
    signIn({ avatar: null });

    expect(session()?.avatar).toBeUndefined();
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
    ["without a user id", { userId: undefined }],
    ["with a role Texera does not have", { role: "OWNER" }],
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
    expect(result.current).toBeNull();

    signIn({ sub: "Ada Lovelace" });
    hearFromOtherTab();
    expect(result.current).toMatchObject({ name: "Ada Lovelace" });

    localStorage.clear();
    hearFromOtherTab();
    expect(result.current).toBeNull();
  });

  it("updates when the token expires", () => {
    vi.useFakeTimers();
    signIn({ exp: secondsFromNow(60) });
    const { result } = renderHook(() => useSession());
    expect(result.current).not.toBeNull();

    waitSeconds(60);

    expect(result.current).toBeNull();
  });

  it("updates at the expiry of a newer token stored by another tab", () => {
    vi.useFakeTimers();
    signIn({ exp: secondsFromNow(60) });
    const { result } = renderHook(() => useSession());

    signIn({ exp: secondsFromNow(120) });
    hearFromOtherTab();
    waitSeconds(60);
    expect(result.current).not.toBeNull();

    waitSeconds(60);
    expect(result.current).toBeNull();
  });

  // setTimeout fires immediately when asked to wait longer than 2^31 - 1 ms (about 24.8 days),
  // so a 30-day token takes two timers: the longest delay, then the rest.
  it("updates at the expiry of a token that outlasts the longest timer delay", () => {
    vi.useFakeTimers();
    const day = 24 * 60 * 60;
    signIn({ exp: secondsFromNow(30 * day) });
    const { result } = renderHook(() => useSession());

    waitForNextTimer();
    expect(result.current).not.toBeNull();

    waitForNextTimer();
    expect(result.current).toBeNull();
  });

  it("clears the expiry timer on unmount", () => {
    vi.useFakeTimers();
    signIn();
    const { unmount } = renderHook(() => useSession());
    expect(vi.getTimerCount()).toBe(1);

    unmount();

    expect(vi.getTimerCount()).toBe(0);
  });
});

describe("getSession", () => {
  it("returns the signed-in user outside a component", () => {
    signIn({ sub: "Ada Lovelace" });

    expect(getSession()).toMatchObject({ name: "Ada Lovelace" });
  });

  it("returns null when signed out", () => {
    expect(getSession()).toBeNull();
  });
});

describe("isAdmin", () => {
  it("is true for an ADMIN", () => {
    signIn({ role: "ADMIN" });

    expect(isAdmin(getSession())).toBe(true);
  });

  it.each(["REGULAR", "RESTRICTED"])("is false for a %s user", role => {
    signIn({ role });

    expect(isAdmin(getSession())).toBe(false);
  });

  it("is false when signed out", () => {
    expect(isAdmin(null)).toBe(false);
  });
});

describe("loginUrl", () => {
  it("gives Angular's login page the address to open after the sign-in", () => {
    expect(loginUrl("/user/dataset?sort=name")).toBe("/login?returnUrl=%2Fuser%2Fdataset%3Fsort%3Dname");
  });
});
