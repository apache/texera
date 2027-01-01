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

# AGENTS.md — frontend-react

Rules for coding agents working in `frontend-react/`, the React frontend of Texera. They add to the repo-wide rules in [`../AGENTS.md`](../AGENTS.md).

The React frontend relies on the Angular frontend in [`../frontend/`](../frontend/README.md), which is the main UI. The dev server on port 5173 answers only `/experimental/`. It passes every other address, such as `/login` and `/api/...`, on to the Angular frontend on port 4200. [`README.md`](README.md#two-frontends) has a picture.

- **Pages.** A page is a file in `src/routes/_dashboard/`, whose `route.tsx` puts the sidebar and the top bar around it. The file name after `_dashboard/` is the page's address. Only a page that Angular shows without the sidebar, such as the login page, goes directly in `src/routes/`. When a page that the sidebar links to moves to React, add `inReact: true` to its entry in `src/lib/sidebar.ts`. Code that more than one page uses goes in `src/lib/`.
- **Tests.** The tests of `x.tsx` are in `x.spec.tsx`, next to it. Write the test first. Open a page with `openApp()`, sign a test user in with `signIn()`, and give the backend's answers with `fakeApi()`, all from `src/testing/`.
- **Backend.** Send requests to the backend with `api` from `src/lib/api.ts`.
- **Backend state.** Load it with TanStack Query: write the query with `queryOptions` in `src/lib/queries/`, and read it with `useQuery`. After a change, call `invalidateQueries` for every query that holds the changed data, as [Load backend state](README.md#load-backend-state) shows. Do not copy it into `useState`, except for the draft in a form, and do not add a global store.
- **Styles.** The goal is that each look is written once and reused. Style with Tailwind classes. Take every color and corner radius from a token in `src/styles/tokens.css`, through a class such as `bg-primary` or `rounded-lg`. Do not add, rename or remove a token unless the person you work for asks you to: if no token fits, stop and ask them. Never define a CSS class or add a stylesheet. When a second place needs the same group of classes, move the group into a component in `src/components/` and use it in both places. `yarn lint` and `yarn test` catch some of these mistakes, not all: nothing catches a copied class list.
- **Components.** Add a shadcn/ui component with `yarn shadcn add <name>`, then follow the steps under [Add a component](README.md#add-a-component). `src/components/ui/` holds only generated components. A component written for Texera goes in `src/components/`.
- **Generated file.** Never edit `src/routeTree.gen.ts`. `yarn dev`, `yarn build` and `yarn test` update it. Commit the result.
- **Address prefix.** Never write `/experimental` in code. It is set once, in `vite.config.ts`.
- **Config files.** Give every new setting a comment that says why it is there.
- **Packages.** Use exact versions. Update `LICENSE-binary` when the packages that go into the build change.
- **License.** Every new file starts with the license header. A file that the shadcn CLI generates, such as one in `src/components/ui/` or `src/hooks/use-mobile.ts`, starts with the shadcn/ui header of `button.tsx` instead.

Before you finish a change, run this from `frontend-react/`:

```bash
yarn format:fix && yarn lint && yarn build && yarn typecheck && yarn test:ci
../bin/licensing/check_binary_deps.py react-npm dist/3rdpartylicenses.json
```

`yarn build` must run before `yarn typecheck`, because it adds a new page to `src/routeTree.gen.ts`.

[`README.md`](README.md) has an example page, an example test and the styling rules.
