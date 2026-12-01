<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Texera Angular UI

The web UI for [Apache Texera](https://github.com/apache/texera). An Angular single-page app that talks to the JVM backend services (`amber`, `access-control-service`, `file-service`, …) and to the agent service.

Angular (standalone components) · Vitest (unit tests) · `@angular/build` builder · npm.

## Setup

Install Node.js with npm. The `engines.node` and `packageManager` fields in `package.json` specify the Node.js requirement and npm version.

```bash
cd frontend
npm ci
```

To add or update a dependency, run `npm install --save-exact <package>@<version>` and commit both `package.json` and `package-lock.json`.

## Common commands

| What                                                  | Command                              |
| ----------------------------------------------------- | ------------------------------------ |
| Dev server (UI + y-websocket sidecar)                 | `npm start` → http://localhost:4200  |
| Production build                                      | `npm run build`                      |
| Unit tests (jsdom, watch off)                         | `npm test`                           |
| Unit tests in real browser mode (Playwright Chromium) | `npx ng run gui:test-browser`        |
| Unit tests with coverage in lcov form (CI shape)      | `npm run test:ci`                    |
| Format (Prettier + ESLint --fix)                      | `npm run format:fix`                 |
| Format check (CI shape)                               | `npm run format:ci`                  |
| Lint only                                             | `npm run lint`                       |

Run `npx ng help` for the full Angular CLI surface.

## Testing

Tests come first — write the failing test before the source change.

The full testing reference (Vitest stack, recipes, anti-patterns, coverage troubleshooting) is in [`TESTING.md`](TESTING.md).

## Project layout

| Path                                           | What lives here                                                                                             |
| ---------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `src/app/workspace/`                           | Workflow editor — operator graph, property panel, result panel, code editor.                                |
| `src/app/dashboard/`                           | User dashboard — workflows, datasets, computing units, admin.                                               |
| `src/app/hub/`                                 | Public hub — discover and share workflows.                                                                  |
| `src/app/common/`                              | Cross-cutting services, types, formly extensions, and shared test helpers (`common/testing/test-utils.ts`). |
| `src/app/workspace/service/operator-metadata/` | Operator metadata service + the `Stub…Service` test doubles other specs reuse.                              |
| `vitest.config.ts`, `vitest.browser.config.ts` | Test-runner configs (jsdom default; Playwright Chromium for SVG/pointer-heavy specs).                       |
| `src/test-zone-setup.ts`                       | Vitest setup file — wraps `it`/`test` in an Angular ProxyZone so `fakeAsync` works.                         |
