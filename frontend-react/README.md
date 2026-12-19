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

This folder is the React frontend of [Apache Texera](https://github.com/apache/texera). Its pages are served under `/experimental/`.

It uses React, TypeScript and Vite. TanStack Router turns files into pages, TanStack Query loads data from the backend, and the tests use Vitest and React Testing Library.

## Two frontends

Texera has two frontends and one backend. The React frontend does not replace the Angular frontend: both run side by side.

```text
-------------------------- Browser ---------------------------
          |                                    |
   localhost:4200                localhost:5173/experimental/
          v                                    v
  Angular frontend  <-- all other --    React frontend
      frontend/         addresses       frontend-react/
          |
      /api/...
          v
----------------------- Texera backend -----------------------
```

- **Angular frontend.** The main UI, in [`frontend/`](../frontend/README.md). It has every other page, including the sign-in page. Open it at http://localhost:4200.
- **React frontend.** This folder. Open it at http://localhost:5173/experimental/.

The React frontend relies on the Angular frontend. Port 5173 answers only `/experimental/`. It passes every other address, such as `/login` and `/api/...`, on to the Angular frontend on port 4200. So the Angular frontend must be running before you can sign in or load data from the backend.

## Launch

You need Node.js 24 and Corepack (`corepack enable`), which picks the right Yarn version.

```bash
cd frontend-react
yarn install
yarn dev
```

Then open http://localhost:5173/experimental/.

To sign in, Texera must be running too, because the sign-in page belongs to the Angular frontend:

1. Start Texera with [`bin/local-dev.sh up`](../bin/local-dev/README.md).
2. Sign in at http://localhost:5173/login.
3. Open http://localhost:5173/experimental/ again. It shows your name.

Use port 5173 for both steps. The dev server passes `/login` on to Texera, and the React pages cannot see a sign-in made on Texera's own port 4200.

If Texera runs at another address, pass it as `TEXERA_URL`:

```bash
TEXERA_URL=http://localhost:8080 yarn dev
```

## In a deployment

A deployed Texera can serve the built React pages itself, at `/experimental` on the same address as the Angular frontend. This is off by default, and `/experimental` then answers 404.

To turn it on, set `WEB_SERVER_EXPERIMENTAL_FRONTEND_ENABLED=true` for the Dashboard Service (`TexeraWebApplication`) and restart it. The service reads the build from `../../frontend-react/dist`, relative to the folder it runs in.

## Add a page

Create a file in `src/routes/`. Its name is the page's address: `src/routes/datasets.tsx` is the page at `/experimental/datasets`.

```tsx
import { createFileRoute } from "@tanstack/react-router";

export const Route = createFileRoute("/datasets")({
  component: DatasetsPage,
});

function DatasetsPage() {
  return <h1>Datasets</h1>;
}
```

- **Names.** File names are lower case with dashes (`dataset-list.tsx`). The page's function ends in `Page`.
- **Page list.** `yarn dev`, `yarn build` and `yarn test` add the new page to `src/routeTree.gen.ts`. Commit that file, and do not edit it yourself.
- **Links.** Use `<Link to="/datasets">` for a React page and `<a href="/login">` for an Angular page. Do not write `/experimental` in code: it is set once, in `vite.config.ts`.
- **Shared code.** Code that more than one page uses goes in `src/lib/`. Import it with `@/`, as in `import { useSession } from "@/lib/session"`.
- **License.** Every new file starts with the license header. Copy it from a file next to it.

For addresses with more parts, such as `/datasets/123`, see TanStack Router's [file naming](https://tanstack.com/router/latest/docs/framework/react/routing/file-based-routing).

## Add a test

The tests of a file sit next to it: `datasets.tsx` is tested in `datasets.spec.tsx`. Write the test first, then the code that makes it pass.

```tsx
import { screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { openApp } from "@/testing/open-app";

describe("DatasetsPage", () => {
  it("shows its heading", async () => {
    openApp("/datasets");

    expect(await screen.findByRole("heading", { name: "Datasets" })).toBeVisible();
  });
});
```

- **Open a page.** `openApp("/datasets")` opens the whole app at that page, as a browser would.
- **Sign in.** `signIn()` from `@/testing/sign-in` signs a test user in. Call it before `openApp`. `signIn({ sub: "Grace Hopper" })` sets the user's name.
- **Find things as a user does.** Look for a role or a text, not for a CSS class.
- **Names.** One `describe` per file, named after what it tests. Each `it` says one thing the code does.
- **Cleanup.** None needed. `src/testing/setup.ts` resets the page and the sign-in after every test.

## Commands

| Command           | What it does                                                 |
| ----------------- | ------------------------------------------------------------ |
| `yarn dev`        | Starts the dev server at http://localhost:5173/experimental/ |
| `yarn test`       | Runs the tests once                                          |
| `yarn test:ci`    | Runs the tests and reports coverage                          |
| `yarn typecheck`  | Checks the types                                             |
| `yarn lint`       | Checks the code with ESLint                                  |
| `yarn format:fix` | Formats the code with Prettier                               |
| `yarn format:ci`  | Checks the format without changing a file                    |
| `yarn build`      | Builds the app into `dist/`                                  |

Before you open a pull request, run the checks CI runs:

```bash
yarn format:fix && yarn lint && yarn build && yarn typecheck && yarn test:ci
../bin/licensing/check_binary_deps.py react-npm dist/3rdpartylicenses.json
```

`yarn build` must run before `yarn typecheck`, because it adds a new page to the page list.

## Files

| File                             | What it does                                                                                                        |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `index.html`                     | The page the browser loads. It starts `src/main.tsx`.                                                               |
| `src/main.tsx`                   | Starts the app.                                                                                                     |
| `src/app/router.tsx`             | Creates the router and the cache for backend data.                                                                  |
| `src/routes/__root.tsx`          | The parent of all pages. Holds the "page not found" page.                                                           |
| `src/routes/index.tsx`           | The start page, at `/experimental/`. Shows who is signed in.                                                        |
| `src/routeTree.gen.ts`           | The list of all pages. Generated, never edited by hand.                                                             |
| `src/lib/session.ts`             | `useSession()`, which tells who is signed in.                                                                       |
| `src/testing/open-app.tsx`       | `openApp()`, which opens the app in a test.                                                                         |
| `src/testing/sign-in.ts`         | `signIn()`, which signs a test user in.                                                                             |
| `src/testing/setup.ts`           | Runs before each test file and cleans up after each test.                                                           |
| `*.spec.ts`, `*.spec.tsx`        | The tests of the file with the same name.                                                                           |
| `vite.config.ts`                 | Settings for the dev server, the build and the tests.                                                               |
| `tsconfig.json`                  | Points TypeScript to the two files below.                                                                           |
| `tsconfig.app.json`              | TypeScript settings for `src/`.                                                                                     |
| `tsconfig.node.json`             | TypeScript settings for `vite.config.ts`.                                                                           |
| `eslint.config.js`               | Lint rules.                                                                                                         |
| `.prettierrc`, `.prettierignore` | Format rules, and the files the formatter skips.                                                                    |
| `package.json`, `yarn.lock`      | The commands above, and the packages the app uses, each at an exact version.                                        |
| `.yarnrc.yml`                    | Yarn settings. Yarn only installs package versions that are at least 7 days old.                                    |
| `.nvmrc`                         | The Node.js version, for `nvm use`.                                                                                 |
| `.gitignore`                     | The files git leaves out.                                                                                           |
| `LICENSE-binary`                 | The licenses of the packages that go into the build. CI compares it with the build, so update it when those change. |
| `AGENTS.md`                      | Rules for coding agents.                                                                                            |

Every setting in the config files has a comment that says why it is there. Add one with each new setting.
