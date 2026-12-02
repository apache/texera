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

# Texera React UI

The React UI for [Apache Texera](https://github.com/apache/texera), served at `/experimental/` alongside the [Angular UI](../frontend/README.md) at `/`. Both share the same backend and auth session.

React · TypeScript · Vite · TanStack Router · TanStack Query · Vitest · React Testing Library · Playwright

## Setup

Requires Node.js 24 with Corepack enabled (`corepack enable`), which provides the Yarn version pinned in `package.json`.

```bash
cd frontend-react
yarn install
```

## Running against a local Texera

1. Start Texera with [`bin/local-dev.sh up`](../bin/local-dev/README.md) (serves the Angular UI at http://localhost:4200).
2. Run `yarn dev`.
3. Sign in at http://localhost:5173/login, then open http://localhost:5173/experimental/.

The Vite dev server proxies all paths outside `/experimental/` to `TEXERA_URL` (default `http://localhost:4200`) so both UIs share one origin and auth session. Override `TEXERA_URL` to target another instance (e.g. `TEXERA_URL=http://localhost:8080 yarn dev` for a [single-node deployment](../bin/single-node/README.md)).

## Common commands

| What                     | Command                             |
| ------------------------ | ----------------------------------- |
| Dev server               | `yarn dev` → http://localhost:5173  |
| Production build         | `yarn build`                        |
| Unit tests               | `yarn test`                         |
| Unit tests with coverage | `yarn test:ci`                      |
| End-to-end tests         | `yarn test:e2e`                     |
| Type check               | `yarn typecheck`                    |
| Lint                     | `yarn lint`                         |
| Format / check format    | `yarn format:fix`, `yarn format:ci` |

## Testing

Tests come first: write the failing test before the source change.

- **Unit tests** (`*.test.ts`, `*.test.tsx`): co-located with source files and run in jsdom.
- **End-to-end tests** (`e2e/`): run Playwright against both frontends using the routes and selectors in `e2e/frontends.ts`.

```bash
yarn playwright install chromium        # once
yarn test:e2e                           # against local dev server
yarn test:e2e --project=angular         # run only one frontend project
E2E_URL=https://texera.example.com yarn test:e2e   # against a deployed instance
```

Defaults to the built-in `texera` / `texera` account; override with `E2E_USERNAME` and `E2E_PASSWORD`.

## Project layout

| Path           | What lives here                                                                         |
| -------------- | --------------------------------------------------------------------------------------- |
| `src/routes/`  | File-based routes (`src/routeTree.gen.ts` is generated on `dev`/`build` and committed). |
| `src/app/`     | App-wide setup (router and TanStack Query client).                                      |
| `src/lib/`     | Shared utilities (e.g. `session.ts`).                                                   |
| `src/testing/` | Unit test setup and helpers.                                                            |
| `e2e/`         | End-to-end tests.                                                                       |

## Dependencies

Dependency versions are pinned, and Yarn enforces a 7-day npm release cooldown ([`.yarnrc.yml`](.yarnrc.yml)). Keep [`LICENSE-binary`](LICENSE-binary) in sync when bundled production dependencies change.
