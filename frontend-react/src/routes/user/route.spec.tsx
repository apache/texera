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

import { screen, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { withBase } from "@/lib/base-path";
import { loadPage } from "@/lib/page-load";
import { openApp } from "@/testing/open-app";
import { secondsFromNow, signIn } from "@/testing/sign-in";

const loginPageFor = (route: string) => `/login?returnUrl=${encodeURIComponent(withBase(route))}`;

// No page under /user is in the React app yet, so a signed-in user who gets through is told so.
describe("the pages under /user", () => {
  it.each(["/user/workflow?sort=name", "/user/no/such/page"])(
    "send a signed-out visitor at %s to the login page",
    async route => {
      openApp(route);

      await waitFor(() => expect(loadPage).toHaveBeenCalledWith(loginPageFor(route)));
    }
  );

  it("send a user whose session has expired to the login page", async () => {
    signIn({ exp: secondsFromNow(-1) });
    openApp("/user/workflow");

    await waitFor(() => expect(loadPage).toHaveBeenCalledWith(loginPageFor("/user/workflow")));
  });

  it("let a signed-in user through", async () => {
    signIn();
    openApp("/user/workflow");

    expect(await screen.findByText("This page is not in the React UI yet.")).toBeVisible();
    expect(loadPage).not.toHaveBeenCalled();
  });

  // TanStack Router also runs the check when a link is only preloaded, such as on hover.
  it("keep a signed-out visitor on the page when a link to one of them is preloaded", async () => {
    const { router } = openApp("/");
    await screen.findByText("Welcome to the experimental React UI.");

    await router.preloadRoute({ to: "/user/$", params: { _splat: "workflow" } });

    expect(loadPage).not.toHaveBeenCalled();
  });
});
