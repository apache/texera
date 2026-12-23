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
import { loadPage } from "@/lib/page-load";
import { openApp } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

// No page under /admin is in the React app yet, so an admin who gets through is told so.
describe("the pages under /admin", () => {
  // As Angular's AdminGuardService does. The workflows page asks a signed-out visitor to sign in.
  it.each([
    ["a REGULAR user", () => signIn({ role: "REGULAR" })],
    ["a RESTRICTED user", () => signIn({ role: "RESTRICTED" })],
    ["a signed-out visitor", () => {}],
  ])("send %s to the workflows page", async (_, signInVisitor) => {
    signInVisitor();
    openApp("/admin/user");

    await waitFor(() => expect(loadPage).toHaveBeenCalledWith("/user/workflow"));
  });

  it("let an admin through", async () => {
    signIn({ role: "ADMIN" });
    openApp("/admin/user");

    expect(await screen.findByText("This page is not in the React UI yet.")).toBeVisible();
    expect(loadPage).not.toHaveBeenCalled();
  });

  // TanStack Router also runs the check when a link is only preloaded, such as on hover.
  it("keep a user who is not an admin on the page when a link to one of them is preloaded", async () => {
    signIn({ role: "REGULAR" });
    const { router } = openApp("/");
    await screen.findByText("Welcome to the experimental React UI.");

    await router.preloadRoute({ to: "/admin/$", params: { _splat: "user" } });

    expect(loadPage).not.toHaveBeenCalled();
  });
});
