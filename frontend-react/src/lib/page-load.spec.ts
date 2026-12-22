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

import { describe, expect, it, vi } from "vitest";
import { loadPage } from "./page-load";

// setup.ts replaces loadPage in every other spec; this one tests the real function.
vi.unmock("./page-load");

describe("loadPage", () => {
  // jsdom can load only an address on the same page, such as one that differs in its hash.
  it("loads the address in the browser", () => {
    void loadPage("#main");

    expect(window.location.hash).toBe("#main");
  });

  it("replaces the current entry of the browser history", () => {
    const entries = window.history.length;

    void loadPage("#main");

    expect(window.history.length).toBe(entries);
  });

  it("never settles, so the code that waits for it stops there", async () => {
    const settled = vi.fn();

    loadPage("#main").then(settled, settled);
    await new Promise(resolve => setTimeout(resolve, 10));

    expect(settled).not.toHaveBeenCalled();
  });
});
