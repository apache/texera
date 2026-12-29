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

import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    // Emit a JUnit-XML report alongside the default console reporter so
    // Codecov Test Analytics can ingest failing-test stack traces and
    // detect flakies on main. `default` stays first so CI logs read the
    // same as before.
    reporters: ["default", ["junit", { outputFile: "junit.xml" }]],
    // Make describe/it/expect/vi/beforeEach/etc available as globals so
    // existing Jasmine-style specs don't need a per-file import sweep.
    // Paired with `vitest/globals` triple-slash in src/vitest-globals.d.ts.
    globals: true,
    // Wrap `it`/`test` so each spec body runs inside an Angular ProxyZone,
    // which Angular's `fakeAsync` requires. Karma+Jasmine installed this
    // implicitly; the @angular/build:unit-test path doesn't. Then drop
    // jsdom's selector cache between tests: the builder runs a worker's spec
    // files against one document (`isolate: false`), and the cache otherwise
    // keeps every finished fixture's TestBed graph alive until the worker exits.
    // Last, undo each test's spies, fake timers, stubbed globals and storage.
    setupFiles: ["src/test-zone-setup.ts", "src/jsdom-selector-cache-setup.ts", "src/test-cleanup-setup.ts"],
    // Headroom over Vitest's defaults (5s test / 10s hook) for the shared
    // macos-latest runners, whose wall time swings ~2x run to run: the same
    // test that takes ~400ms on ubuntu has been observed at 11s+ in a
    // beforeEach on a loaded macOS runner, and the leg was failing on pure
    // timeouts in a different spec nearly every time (#7713). These limits are
    // 4x/3x the defaults; a genuinely hung test still fails, 15–20 seconds
    // later on a 9–17 minute leg.
    testTimeout: 20000,
    hookTimeout: 30000,
    // Each spec file runs in a forked worker, and Vitest rebuilds that worker's
    // execArgv from scratch, keeping only the profiling flags -- so the
    // --max-old-space-size in `test:ci`, which predates the Karma -> Vitest
    // migration and sizes the parent process, has never applied to a worker.
    // Left unset, a worker takes V8's default, which tracks the machine's RAM:
    // about 2 GB on the macos-arm64 runners, which this suite now exhausts
    // outright, killing the worker mid-run (#7975). 3 GB leaves ~4x headroom
    // over the heaviest spec measured (712 MB) while keeping the leg's two
    // concurrent forks inside the image's memory.
    // Node 25 and later also bring a `localStorage` of their own, which fails
    // without a file to store to and which Vitest would keep instead of jsdom's.
    execArgv: ["--max-old-space-size=3072", "--no-experimental-webstorage"],
    // Per-spec exclusions live in `angular.json` (the unit-test builder
    // applies them at the discovery stage, before Vitest's own filter,
    // which is what the Vitest team recommends — see the Vite warning
    // when this list is duplicated here.)
  },
});
