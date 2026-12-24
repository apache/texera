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

/**
 * Undoes what a test changed for the whole worker: spies, stubbed globals and environment variables,
 * fake timers and browser storage. This is a setupFile (see `vitest.config.ts`).
 *
 * The unit-test builder runs a worker's spec files against one set of globals (`isolate: false`), so
 * anything left behind would reach the tests that follow, and most of it the next spec file too.
 *
 * The `afterEach` of a setupFile runs after the spec's own `afterEach` hooks and before TestBed's teardown,
 * so TestBed destroys the components with the real methods and timers. A `disconnect` that is still stubbed
 * then, for example, would leave a connection open. Vitest's own `restoreMocks` and `unstubGlobals` options
 * act only before the next test, which is after that teardown.
 */
function undoChanges(): void {
  // The spies first: a spy on a fake timer puts the fake back.
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  vi.useRealTimers();
}

beforeEach(() => {
  // Here as well, since an `afterEach` that throws skips the ones after it, this file's included.
  undoChanges();
  // Not after the test, since some components write to the storage when TestBed destroys them.
  localStorage.clear();
  sessionStorage.clear();
});

afterEach(undoChanges);
