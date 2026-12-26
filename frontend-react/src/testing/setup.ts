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

import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";
import { afterEach, beforeEach, vi } from "vitest";
import { fakeFetch, resetFakeApi } from "@/testing/fake-api";

// Stub window.scrollTo because jsdom has no layout and TanStack Router scrolls on navigation.
window.scrollTo = () => {};

// jsdom has no matchMedia, which the sidebar reads to tell a narrow screen. Every test sees a wide screen.
window.matchMedia = (query: string) =>
  ({
    matches: false,
    media: query,
    onchange: null,
    addEventListener: () => {},
    removeEventListener: () => {},
    addListener: () => {},
    removeListener: () => {},
    dispatchEvent: () => false,
  }) satisfies MediaQueryList;

// jsdom cannot load another page. A test reads where code outside a route sent the browser from this mock, as in
// expect(loadPage).toHaveBeenCalledWith("/about").
vi.mock("@/lib/page-load", () => ({ loadPage: vi.fn() }));

// The app's requests to /api get the answers of the fake backend (see fake-api.ts).
beforeEach(() => {
  vi.stubGlobal("fetch", fakeFetch);
});

// Reset what a test may have changed: the rendered DOM, localStorage, the address, fake timers, spies and the
// fake backend. A request that the fake backend had no answer for fails the test.
afterEach(() => {
  cleanup();
  localStorage.clear();
  window.history.replaceState(null, "", "/");
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  const unanswered = resetFakeApi();
  if (unanswered.length > 0) {
    throw new Error(`The fake backend has no answer for ${unanswered.join(", ")}. Give one with fakeApi().`);
  }
});
