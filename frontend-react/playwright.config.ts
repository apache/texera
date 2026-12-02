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

import { defineConfig, devices } from "@playwright/test";
import type { FrontendOption } from "./e2e/frontends.ts";

// Test against E2E_URL if set; otherwise start or reuse the local Vite dev server.
const deployment = process.env.E2E_URL;
const devServer = "http://localhost:5173";

export default defineConfig<FrontendOption>({
  testDir: "e2e",
  forbidOnly: !!process.env.CI,
  use: {
    ...devices["Desktop Chrome"],
    baseURL: deployment ?? devServer,
    trace: "retain-on-failure",
  },
  // Run every spec against both the Angular and React frontends.
  projects: [
    { name: "angular", use: { frontendName: "angular" } },
    { name: "react", use: { frontendName: "react" } },
  ],
  webServer: deployment
    ? undefined
    : { command: "yarn dev --strictPort", url: `${devServer}/experimental/`, reuseExistingServer: true },
});
