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

The React UI for [Apache Texera](https://github.com/apache/texera), built page by page alongside the [Angular UI](../frontend/README.md). It lives under the `/experimental/` base path, next to the Angular UI at `/`, and shares the same backend and auth session.

So far it is a scaffold with one placeholder page. It runs on the Vite dev server only: no deployment serves it yet.

React · TypeScript · Vite · TanStack Router · TanStack Query · Vitest · React Testing Library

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

The Vite dev server serves the React UI under `/experimental/` and proxies all other paths to `TEXERA_URL` (default `http://localhost:4200`) so both UIs share one origin and auth session. Override `TEXERA_URL` to target another instance (e.g. `TEXERA_URL=http://localhost:8080 yarn dev` for a [single-node deployment](../bin/single-node/README.md)).

Without a running Texera, `yarn dev` still serves the React UI; only sign-in and the links to the Angular UI fail.

## Auth session

The Angular UI owns sign-in, and the React UI reads the result.

- **Where the token is**: Angular's `AuthService` stores the JWT access token in `localStorage` under `access_token` and removes it on sign-out.
- **How the React UI reads it**: `useSession()` in [`src/lib/session.ts`](src/lib/session.ts) decodes the token and returns the signed-in user, or `null` when there is no valid token, the token has expired, or the account is inactive. It updates when another tab signs in or out and when the token expires. It never writes or removes the token.
- **Why one origin**: `localStorage` is per origin, so both UIs must be served from the same one. In development that origin is the Vite dev server, which is why step 3 above signs in at `localhost:5173`, not at `localhost:4200`.
- **Verification**: the browser only decodes the token. The backend verifies its signature on each authenticated request.

## Common commands

| What                     | Command                                          |
| ------------------------ | ------------------------------------------------ |
| Dev server               | `yarn dev` → http://localhost:5173/experimental/ |
| Production build         | `yarn build`                                     |
| Unit tests               | `yarn test`                                      |
| Unit tests with coverage | `yarn test:ci`                                   |
| Type check               | `yarn typecheck`                                 |
| Lint                     | `yarn lint`                                      |
| Format / check format    | `yarn format:fix`, `yarn format:ci`              |

## Project layout

| Path                             | Purpose                                                                                                                                    |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `index.html`                     | HTML entry point; loads `src/main.tsx`.                                                                                                    |
| `src/main.tsx`                   | Mounts the app into `#root`.                                                                                                               |
| `src/app/`                       | App-wide setup. `router.tsx` creates the router and the TanStack Query client.                                                             |
| `src/routes/`                    | Pages, one route file each. `__root.tsx` is the root route and holds the not-found page; `index.tsx` is the start page.                    |
| `src/routeTree.gen.ts`           | Route tree generated from `src/routes/` on `dev`, `build` and `test`. Committed; never edited by hand.                                     |
| `src/lib/`                       | Code shared across pages. `session.ts` reads the auth session.                                                                             |
| `src/testing/`                   | Test-only code. `setup.ts` runs before each spec file, `open-app.tsx` renders the app at a route, `sign-in.ts` stores a test user's token. |
| `vite.config.ts`                 | Dev server, build and Vitest configuration. The only place the base path is written.                                                       |
| `tsconfig.json`                  | Entry point for `tsc -b` and editors; references the two files below.                                                                      |
| `tsconfig.app.json`              | Type-checking for `src/`, which runs in the browser.                                                                                       |
| `tsconfig.node.json`             | Type-checking for `vite.config.ts`, which runs in Node.                                                                                    |
| `eslint.config.js`               | Lint rules.                                                                                                                                |
| `.prettierrc`, `.prettierignore` | Formatting rules, the same as in `frontend/`, and the files Prettier skips.                                                                |
| `package.json`, `yarn.lock`      | Scripts and dependencies.                                                                                                                  |
| `.yarnrc.yml`                    | Yarn settings.                                                                                                                             |
| `.nvmrc`                         | Node.js version for `nvm use`.                                                                                                             |
| `LICENSE-binary`                 | Licenses of the packages bundled into the production build.                                                                                |

## Conventions

### Where code goes

- A page is a route file in `src/routes/`. Its path under the base path follows its file name ([file-based routing](https://tanstack.com/router/latest/docs/framework/react/routing/file-based-routing)).
- Code shared by more than one page goes in `src/lib/`. App-wide setup goes in `src/app/`.
- Test-only helpers go in `src/testing/`. Only spec files import from it.
- The base path is written only in `vite.config.ts`. Link to a React page with `<Link to="/…">`, which adds the base path, and to an Angular page with a plain `<a href="/…">`.

### Naming

- Files are kebab-case (`open-app.tsx`). Route files follow TanStack Router's naming (`__root.tsx`, `index.tsx`).
- Use `.tsx` only for files that contain JSX. A spec file keeps the extension of the file it tests.
- Components are PascalCase functions. A page component ends in `Page` (`StartPage`, `NotFoundPage`).
- Hooks start with `use` (`useSession`).
- Use named exports. Only tool config files export a default, because the tools require it.
- Within `src/`, import from another folder with the `@/` alias (`@/lib/session`) and from the same folder with `./`.
- Exported functions and types carry a `/** … */` comment saying what they are for.
- Use a union of string literals instead of an `enum`. TypeScript syntax that generates code (`enum`, `namespace`, constructor parameter properties) is a type error.

### Testing

Tests come first: write the failing test before the source change.

- The unit tests for a file are in a spec file next to it, named the same with `.spec` before the extension (`session.ts` → `session.spec.ts`, `index.tsx` → `index.spec.tsx`).
- Each spec file has one `describe`, named after the unit under test (`describe("useSession")`). Each `it` names one behavior in the present tense (`it("returns null when no token is stored")`).
- Test a page through the whole app. `openApp("/")` renders the app at a route, and assertions find elements as a user does, by role or text (`screen.findByRole("link", { name: "Sign in" })`).
- Sign a test user in with `signIn()`. Pass claims to change the user (`signIn({ sub: "Ada Lovelace" })`).
- Control time with `vi.useFakeTimers()`.
- Specs need no cleanup of their own: `src/testing/setup.ts` unmounts the app, clears `localStorage` and restores real timers after each test.
- `yarn test:ci` reports coverage for every file in `src/`, including files without a spec.

### Configuration

The settings in `vite.config.ts`, the `tsconfig` files and `eslint.config.js` carry a comment saying why they are there. Add one with every new setting, and do not add a setting that only repeats a default.

### Dependencies

Dependency versions are pinned, and Yarn enforces a 7-day npm release cooldown ([`.yarnrc.yml`](.yarnrc.yml)). Keep [`LICENSE-binary`](LICENSE-binary) in sync when bundled production dependencies change.

### Before opening a PR

Run the checks CI runs:

```bash
yarn format:fix && yarn lint && yarn typecheck && yarn build && yarn test:ci
```

- `yarn build` regenerates `src/routeTree.gen.ts`. Commit it when routes changed; CI fails if the committed file is stale.
- After `yarn build`, `../bin/licensing/check_binary_deps.py react-npm dist/3rdpartylicenses.json` checks the bundled packages against `LICENSE-binary`.
