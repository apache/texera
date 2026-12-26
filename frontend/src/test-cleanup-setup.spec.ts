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

import { DestroyRef } from "@angular/core";
import { TestBed } from "@angular/core/testing";

/** Guards the clean-up `test-cleanup-setup.ts` runs around each test; the tests rely on running in order. */
describe("test-cleanup-setup", () => {
  const target = { read: () => "real" };
  const realSetTimeout = globalThis.setTimeout;
  let readAtTeardown: string | undefined;

  function changeWhatTheWorkerShares(): void {
    vi.useFakeTimers();
    vi.spyOn(globalThis, "setTimeout");
    vi.stubGlobal("texeraProbe", 1);
    vi.stubEnv("TEXERA_PROBE", "1");
    vi.spyOn(target, "read").mockReturnValue("fake");
    localStorage.setItem("probe", "1");
    sessionStorage.setItem("probe", "1");
  }

  it("lets a test change what the whole worker shares", () => {
    changeWhatTheWorkerShares();
    TestBed.inject(DestroyRef).onDestroy(() => {
      readAtTeardown = target.read();
      // Too late for the undo after this test, as after an `afterEach` that throws.
      changeWhatTheWorkerShares();
    });
    expect(target.read()).toBe("fake");
  });

  it("starts the next test without them", () => {
    expect(vi.isFakeTimers()).toBe(false);
    expect(globalThis.setTimeout).toBe(realSetTimeout);
    expect("texeraProbe" in globalThis).toBe(false);
    expect("TEXERA_PROBE" in process.env).toBe(false);
    expect(target.read()).toBe("real");
    expect(localStorage.length + sessionStorage.length).toBe(0);
  });

  it("has undone them before TestBed's teardown", () => {
    expect(readAtTeardown).toBe("real");
  });
});
