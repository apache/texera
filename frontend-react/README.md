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

It uses React, TypeScript and Vite. TanStack Router turns files into pages, TanStack Query loads data from the backend, and the tests use Vitest and React Testing Library. Tailwind CSS styles the pages, and the components come from shadcn/ui.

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

Create a file in `src/routes/_dashboard/`. Its name is the page's address: `src/routes/_dashboard/datasets.tsx` is the page at `/experimental/datasets`.

```tsx
import { createFileRoute } from "@tanstack/react-router";

export const Route = createFileRoute("/_dashboard/datasets")({
  component: DatasetsPage,
});

function DatasetsPage() {
  return <h1>Datasets</h1>;
}
```

- **The frame.** `src/routes/_dashboard/route.tsx` puts the sidebar and the top bar around every page in its folder, as Angular's dashboard does. `_dashboard` is not part of the address. Only a page that Angular shows without them, such as the login page, goes directly in `src/routes/`.
- **The sidebar.** `src/lib/sidebar.ts` lists the entries of the sidebar, with the address of each page. A link opens the page in the Angular frontend, with a full page load. When you move a page that the sidebar links to, add `inReact: true` to its entry, and the link opens your page through the router. Unlike Angular's, a submenu whose entries are all hidden does not show, and the title of a submenu has no icon and does not fold the submenu.
- **Names.** File names are lower case with dashes (`dataset-list.tsx`). The page's function ends in `Page`.
- **Page list.** `yarn dev`, `yarn build` and `yarn test` add the new page to `src/routeTree.gen.ts`. Commit that file, and do not edit it yourself.
- **Links.** Use `<Link to="/datasets">` for a React page and `<a href="/login">` for an Angular page. Do not write `/experimental` in code: it is set once, in `vite.config.ts`.
- **Addresses.** A page that moves from the Angular frontend keeps its address there, as listed in `frontend/src/app/app-routing.constant.ts`: the workflows page is `src/routes/_dashboard/user/workflow.tsx`. An address under `/user` or `/admin` whose page has not moved yet opens the page in the Angular frontend.
- **Pages that need a sign-in.** A page in `src/routes/_dashboard/user/` needs a signed-in user, and a page in `src/routes/_dashboard/admin/` needs an admin, as in the Angular frontend. `route.tsx` in each folder checks before the page loads. It sends anyone else to the Angular frontend: to the login page, or, for `/admin`, to the workflows page.
- **Shared code.** Code that more than one page uses goes in `src/lib/`. Import it with `@/`, as in `import { useSession } from "@/lib/session"`.
- **Styles.** Style the page with Tailwind classes and shadcn/ui components. See [Style a page](#style-a-page).
- **Messages.** Show a short message, such as the result of a save, with `toast()` from `sonner`: `toast.success("Dataset saved.")` or `toast.error(...)`. It shows at the top of the page.
- **License.** Every new file starts with the license header. Copy it from a file next to it.

For addresses with more parts, such as `/datasets/123`, see TanStack Router's [file naming](https://tanstack.com/router/latest/docs/framework/react/routing/file-based-routing).

## Call the backend

`api` from `src/lib/api.ts` sends a request to the Texera backend and returns the JSON body of the answer, or `null` when it has none:

```ts
import { api } from "@/lib/api";

const datasets = await api.get<DashboardDataset[]>("/dataset/list");
await api.post("/dataset/update/name", { did: 1, name: "Iris" });
```

- **Loading data for a page.** A page that shows data loads it with a query, as [Load backend state](#load-backend-state) shows.
- **Requests.** The methods are `api.get(path)`, `api.post(path, body)`, `api.put(path, body)` and `api.delete(path)`. Each sends the request to `/api` followed by `path`, with the token of the signed-in user, as the Angular frontend does. Query parameters are part of `path`, with their values encoded by `encodeURIComponent()`. The `body` is an object, which goes out as JSON.
- **Only JSON.** Some endpoints answer in plain text, such as `/gmail/sender/email`. `api` cannot read those: it throws a `SyntaxError`, not an `HttpError`.
- **Errors.** An error answer throws an `HttpError`, which has the HTTP `status` and the backend's `message`.
- **Refused token.** The backend can refuse a token that has not expired, for example because its secret has changed. A 401 to a request that carried the token then signs the user out and opens Angular's login page. After the sign-in, Angular opens its own page at the same address.
- **Expired token.** An expired token is not sent, so a request that needs one only throws an `HttpError`. The login page opens when the user reloads a page under `/user` or opens another one there.
- **Who is signed in.** `useSession()` in a component, and `getSession()` elsewhere, return the signed-in user or `null`. `isAdmin(session)` tells whether the user is an admin.

## Load backend state

Backend state is the data that a page loads from the backend, such as the datasets or the site settings. [TanStack Query](https://tanstack.com/query/latest) loads it with `api` and keeps the only copy. Every component that shows the data reads this copy, so all of them show the same. A page that shows the datasets takes three steps:

1. **Write the query.** It says what to load. Put it in `src/lib/queries/`, with one file for each kind of data, so that every component can use it:

   ```ts
   // src/lib/queries/datasets.ts
   import { queryOptions } from "@tanstack/react-query";
   import { api } from "@/lib/api";

   export const datasetsQuery = queryOptions({
     queryKey: ["dataset", "list"],
     queryFn: () => api.get<DashboardDataset[]>("/dataset/list"),
   });
   ```

   `queryFn` loads the data, and `queryKey` is the name under which TanStack Query keeps it. `DashboardDataset` is a type that you write in the same file, with the fields that the page reads.

2. **Read it in a component.** `useQuery` gives the component the kept data. The first component that asks for the data starts the request:

   ```tsx
   import { useQuery } from "@tanstack/react-query";
   import { datasetsQuery } from "@/lib/queries/datasets";

   function DatasetsPage() {
     const { data: datasets, error } = useQuery(datasetsQuery);
     if (datasets) return <h1>{datasets.length} datasets</h1>;
     if (error) return <p>{error.message}</p>;
     return <p>Loading…</p>;
   }
   ```

3. **Load it again after a change.** `useMutation` sends the change. Once it succeeds, `invalidateQueries` marks every query whose key starts with `"dataset"` as out of date: the list, and each single dataset. Those on the page load again, and every component shows the new name:

   ```tsx
   import { useMutation, useQueryClient } from "@tanstack/react-query";
   import { Button } from "@/components/ui/button";
   import { api } from "@/lib/api";

   function RenameButton() {
     const queryClient = useQueryClient();
     const rename = useMutation({
       mutationFn: (name: string) => api.post("/dataset/update/name", { did: 1, name }),
       onSuccess: () => queryClient.invalidateQueries({ queryKey: ["dataset"] }),
     });
     return <Button onClick={() => rename.mutate("Iris")}>Rename</Button>;
   }
   ```

- **One dataset.** A query that needs a parameter is a function. Its `queryKey` holds the parameter, because datasets with the same key would share one copy:

  ```ts
  export const datasetQuery = (did: number) =>
    queryOptions({
      queryKey: ["dataset", did],
      queryFn: () => api.get<DashboardDataset>(`/dataset/${did}`),
    });
  ```

- **No second copy.** Do not put `data` into `useState`: that copy stays old after a change. The only exception is a form, which keeps the draft that the user is editing.
- **Failed requests.** A failed request is not repeated. `error` says why a load failed, and `rename.error` why the change failed. When a later load fails, `data` still holds the last answer, so check `data` before `error`.
- **Later loads.** TanStack Query also loads the data again when another component starts to show it, and when the network comes back. A query with `staleTime: Infinity`, such as `publicSettingsQuery` in `src/lib/queries/settings.ts`, does neither while it has the data. Coming back to the browser tab does not load the data again, as in Angular, unless the query sets `refetchOnWindowFocus: true`.
- **Configuration.** The root route loads the configuration of the frontend before any page shows, so a page has it at once. It has two parts, both in `src/lib/queries/gui-config.ts`: `preLoginConfigQuery`, which anyone may read, and `guiConfigQuery`, which needs a sign-in. Their types list only the fields that the app reads: add the one that your page needs.
- **Other state.** State that belongs in the address, such as a search or a page number, is a search parameter of the route. The rest, such as whether a dialog is open, is React state in the component. There is no global store.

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
- **Sign in.** `signIn()` from `@/testing/sign-in` signs a test user in. Call it before `openApp`. `signIn({ sub: "Grace Hopper" })` sets the user's name, and `signIn({ role: "ADMIN" })` signs in an admin.
- **Backend.** No test reaches a server: a fake backend in `@/testing/fake-api` answers the requests to `/api`. It has answers for the configuration and the site settings, which every page loads. Give it the other answers with `fakeApi()` before `openApp`, and read what the app sent with `apiRequests()`, which also lists the requests for these. A request that it has no answer for fails the test.

  ```tsx
  fakeApi({
    "GET /dataset/list": [{ dataset: { did: 1, name: "Iris" } }],
    "DELETE /dataset/1": new Response(null, { status: 403 }),
  });
  ```

- **Leaving the app.** `redirectFrom()` from `@/testing/open-app` returns the address in the Angular frontend that a page sends the browser to, as in `expect(await redirectFrom("/admin/user")).toBe("/user/workflow")`. Code outside a route leaves with `loadPage()`. `setup.ts` puts a mock in its place, as in `expect(loadPage).toHaveBeenCalledWith("/about")`. The test browser cannot load that page itself. For the same reason, check the `href` of a link to an Angular page rather than click it.
- **Find things as a user does.** Look for a role or a text, not for a CSS class.
- **Names.** One `describe` per file, named after what it tests. Each `it` says one thing the code does.
- **Cleanup.** None needed. `src/testing/setup.ts` resets the page, the sign-in and the fake backend after every test.

## Style a page

Pages are styled with [Tailwind CSS](https://tailwindcss.com/) classes and built from [shadcn/ui](https://ui.shadcn.com/) components. The aim is that each look is written once and reused. Every design value (a color, a corner radius, a typeface) is a token in `src/styles/tokens.css`, and a component never writes such a value itself, so changing a token changes every page. A group of classes that two places need is a component, so changing the component changes both.

```tsx
import { Button } from "@/components/ui/button";

function EmptyDatasets() {
  return (
    <section className="rounded-lg bg-card p-4 text-card-foreground">
      <p className="text-muted-foreground">No datasets yet.</p>
      <Button>New dataset</Button>
    </section>
  );
}
```

- **Tokens.** `src/styles/tokens.css` has the theme, in `:root`. `src/styles/globals.css` turns each token into classes: `--primary` gives `bg-primary`, `text-primary` and `border-primary`, and `--radius` gives `rounded-xs` to `rounded-4xl`.
- **Colors.** The tokens are the only colors. Tailwind's own colors, such as `bg-blue-500` and `text-white`, are removed.
- **The tokens are a fixed set.** Their names are the ones shadcn/ui components use. Their colors are the ones the Angular frontend shows, so the two frontends share one palette. A page or a component never adds a token for itself. A new token names a role that the whole app shares, such as a color for success. It changes the theme, so it comes in a PR of its own, and a committer approves it. It goes in `:root` in `tokens.css` and in `@theme inline` in `globals.css`. For a color, `src/styles/tokens.spec.ts` fails if one of the two is missing.
- **Reuse.** When a second place needs the same group of classes, move the group into a component in `src/components/` and use it in both places. The start page and the not-found page share `CenteredPage` this way. No check finds a copied class list, so a reviewer has to.
- **Layout.** Spacing, sizes and layout use Tailwind's scale: `p-4`, `gap-2`, `max-w-md`, `flex`.
- **Dark theme.** There is none yet. The `dark:` classes in the generated components do nothing until one is added.
- **A link that looks like a button.** Use `<a className={cn(buttonVariants({ variant: "outline" }))}>`, with `cn` from `"cn"`. Without `cn()`, the classes of the base button and of the variant conflict.
- **Stylesheets.** The two files in `src/styles/` are the only stylesheets. `globals.css` defines no class of its own, and `tokens.spec.ts` fails if it does. Do not add a `.css` file for a component. The CSS of a third-party widget is imported in `globals.css`.

### Add a component

`src/components/ui/` holds the components that the shadcn CLI generates, and nothing else. A component written for Texera goes in `src/components/`.

```bash
yarn shadcn add dialog
```

Then:

1. **What the command changed.** If it asks to overwrite a component that is already here, such as `button.tsx` when the new one uses it, answer no: the file here has changes of its own. If it added a package to `package.json`, make the version exact (no `^`). If it added variables to `globals.css`, remove them: they would be tokens for that one component. Step 4 then finds the classes that used them. If the new code uses a package for something the app does not have, such as `next-themes` in `sonner.tsx` (the app has one theme), change the code to do without it, leave the package out, and note the change in the header.
2. **Format.** Run `yarn format:fix`.
3. **License header.** Put the header of `src/components/ui/button.tsx` at the top of each new file, with the component's name. The file is shadcn/ui's code under the MIT License, so it does not get the Apache header. A file outside `src/components/ui/`, such as `src/hooks/use-mobile.ts`, also needs a line in `paths-ignore` of `../.licenserc.yaml` and in the shadcn/ui entry of `../LICENSE`, which otherwise name only `src/components/ui/`.
4. **Lint.** Run `yarn lint`. Replace each class it rejects with a class of the theme, change other code it rejects, such as the state update in an effect of `use-mobile.ts`, and note each change in the header. If no class fits, the theme needs a new token first, in a PR of its own. For example, a dialog dims the page with `bg-black/10`, and the theme has no color for that yet.
5. **Licenses.** In `LICENSE-binary`, add the file under "Source files derived from third-party MIT-licensed projects" and add the packages that `check_binary_deps.py` reports. A package whose CSS `globals.css` imports, such as `tw-animate-css`, goes under "Third-party assets": its rules are compiled into the stylesheet, and the check reads only the JavaScript.

### What `yarn lint` rejects

| Rejected                        | Example                                             | Use instead                           |
| ------------------------------- | --------------------------------------------------- | ------------------------------------- |
| A value in square brackets      | `bg-[#1890ff]`, `rounded-[7px]`, `w-[137px]`        | `bg-primary`, `rounded-md`, `w-36`    |
| A CSS variable in parentheses   | `bg-(--brand-blue)`                                 | `bg-primary`                          |
| A class the theme does not have | `bg-blue-500`, `text-white`, misspelled `bg-primry` | A class that comes from a token       |
| A color or a radius in `style`  | `style={{ color: "#1890ff", borderRadius: 7 }}`     | `className="text-primary rounded-md"` |
| A stylesheet import             | `import "./dataset-card.css"`                       | Tailwind classes in `className`       |
| Another stylesheet              | `src/routes/datasets.css`                           | Tailwind classes in `className`       |

Square brackets in a variant, as in `data-[size=sm]:flex`, select an element and are allowed. In `src/components/ui/`, a layout value in square brackets such as `grid-cols-[1fr_auto]`, or a layout variable such as `p-(--card-spacing)`, is allowed too, because shadcn/ui generates them. A color or a radius in square brackets is rejected there as well. A `style` prop that sets neither a color nor a radius, such as the position of a dragged panel, is allowed everywhere.

Lint reads the classes in `className`, in calls such as `cn()` and `cva()`, and in a variable named `className`, `classes` or `styles` or whose name ends in `Class` or `Classes`, such as `buttonClass`. It does not see a variable with another name, so name a variable that holds classes this way.

`eslint.config.spec.ts` tests these rules.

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

| File                                    | What it does                                                                                                                                  |
| --------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `index.html`                            | The page the browser loads. It starts `src/main.tsx`.                                                                                         |
| `src/main.tsx`                          | Starts the app.                                                                                                                               |
| `src/app/router.tsx`                    | Creates the router and the query client, which keeps the backend state.                                                                       |
| `src/routes/__root.tsx`                 | The parent of all pages. Loads the configuration, sets the favicon and shows the toasts. Holds the error page, which shows without the frame. |
| `src/routes/_dashboard/route.tsx`       | The frame around every page in `src/routes/_dashboard/`: the sidebar, and the top bar with the user menu.                                     |
| `src/routes/_dashboard/index.tsx`       | The start page, at `/experimental/`. Shows who is signed in.                                                                                  |
| `src/routes/_dashboard/$.tsx`           | Every other address that has no page in React. Shows the "page not found" page in the frame.                                                  |
| `src/routes/_dashboard/user/route.tsx`  | The parent of the pages under `/user`. Sends a visitor who is not signed in to the login page.                                                |
| `src/routes/_dashboard/user/$.tsx`      | Every address under `/user` that has no page in React. Opens the same address in the Angular frontend.                                        |
| `src/routes/_dashboard/admin/route.tsx` | The parent of the pages under `/admin`. Sends a user who is not an admin to the workflows page.                                               |
| `src/routes/_dashboard/admin/$.tsx`     | Every address under `/admin` that has no page in React. Opens the same address in the Angular frontend.                                       |
| `src/routeTree.gen.ts`                  | The list of all pages. Generated, never edited by hand.                                                                                       |
| `src/lib/session.ts`                    | `useSession()`, which tells who is signed in, and `signOut()`.                                                                                |
| `src/lib/api.ts`                        | `api`, which sends requests to the backend, and `HttpError`.                                                                                  |
| `src/lib/page-load.ts`                  | `loadPage()`, which opens a page of the Angular frontend from code outside a route.                                                           |
| `src/lib/queries/gui-config.ts`         | `preLoginConfigQuery` and `guiConfigQuery`, which load the configuration of the frontend.                                                     |
| `src/lib/queries/settings.ts`           | `publicSettingsQuery`, which loads the site settings that anyone may read, and `imageAddress()`.                                              |
| `src/lib/sidebar.ts`                    | The entries of the sidebar: when each shows, the address of its page, and whether that page is in React.                                      |
| `src/styles/tokens.css`                 | The design tokens: every color, corner radius and typeface.                                                                                   |
| `src/styles/globals.css`                | The one stylesheet. Loads Tailwind CSS and turns the tokens into classes. Defines no class of its own.                                        |
| `src/components/ui/`                    | Components generated by the shadcn CLI, such as `Button`, `Card` and `Sidebar`.                                                               |
| `src/components/`                       | Components written for Texera that more than one page uses, such as `CenteredPage`.                                                           |
| `src/components/dashboard-sidebar.tsx`  | The sidebar of the frame: the logo, the entries of `src/lib/sidebar.ts` that show, and "Powered by Texera".                                   |
| `src/components/user-icon.tsx`          | The signed-in user's avatar in the top bar, with the menu to sign out.                                                                        |
| `src/hooks/use-mobile.ts`               | Tells whether the screen is narrow. Generated by the shadcn CLI with the sidebar.                                                             |
| `src/testing/open-app.tsx`              | `openApp()`, which opens the app in a test, and `redirectFrom()`, which returns where a page sends the browser.                               |
| `src/testing/sign-in.ts`                | `signIn()`, which signs a test user in.                                                                                                       |
| `src/testing/fake-api.ts`               | The fake backend of the tests: `fakeApi()` and `apiRequests()`.                                                                               |
| `src/testing/setup.ts`                  | Runs before each test file. Puts the fake backend and a mock of `loadPage()` in place, gives jsdom a wide screen, and cleans up.              |
| `*.spec.ts`, `*.spec.tsx`               | The tests of the file with the same name.                                                                                                     |
| `vite.config.ts`                        | Settings for the dev server, the build and the tests.                                                                                         |
| `tsconfig.json`                         | Points TypeScript to the two files below, and tells the shadcn CLI where `@/` is.                                                             |
| `tsconfig.app.json`                     | TypeScript settings for `src/`.                                                                                                               |
| `tsconfig.node.json`                    | TypeScript settings for `vite.config.ts` and `eslint.config.spec.ts`.                                                                         |
| `eslint.config.js`                      | Lint rules.                                                                                                                                   |
| `eslint.config.spec.ts`                 | The tests of the lint rules for styling.                                                                                                      |
| `components.json`                       | Settings of the shadcn CLI: the style of the components and where it writes them.                                                             |
| `.prettierrc`, `.prettierignore`        | Format rules, and the files the formatter skips.                                                                                              |
| `package.json`, `yarn.lock`             | The commands above, and the packages the app uses, each at an exact version.                                                                  |
| `.yarnrc.yml`                           | Yarn settings. Yarn only installs package versions that are at least 7 days old.                                                              |
| `.nvmrc`                                | The Node.js version, for `nvm use`.                                                                                                           |
| `.gitignore`                            | The files git leaves out.                                                                                                                     |
| `LICENSE-binary`                        | The licenses of the packages that go into the build. CI compares it with the build, so update it when those change.                           |
| `AGENTS.md`                             | Rules for coding agents.                                                                                                                      |

Every setting in the config files has a comment that says why it is there. Add one with each new setting.
