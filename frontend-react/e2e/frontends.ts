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

import { test as base, type Locator, type Page } from "@playwright/test";

/** Per-frontend routes and selectors for shared E2E tests. */
interface Frontend {
  /** Post-login landing route. */
  startPage: string;
  /** Locator confirming the user is signed in. */
  signedInUser(name: string): Locator;
}

const frontends = {
  angular: (page: Page): Frontend => ({
    startPage: "/user/workflow",
    // Angular's avatar displays at most the first 5 characters.
    signedInUser: name => page.locator("texera-user-icon").getByText(name.slice(0, 5), { exact: true }),
  }),
  react: (page: Page): Frontend => ({
    startPage: "/experimental/",
    signedInUser: name => page.getByText(`You are signed in as ${name}.`),
  }),
};

/** Project-level Playwright option set in playwright.config.ts. */
export interface FrontendOption {
  frontendName: keyof typeof frontends;
}

export const test = base.extend<FrontendOption & { frontend: Frontend }>({
  frontendName: ["react", { option: true }],
  frontend: async ({ frontendName, page }, use) => use(frontends[frontendName](page)),
});

export { expect } from "@playwright/test";
