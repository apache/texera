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

import { screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { openApp } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

describe("NotInReactPage", () => {
  it("says that the page is not in React yet, and who is signed in", async () => {
    signIn({ sub: "Grace Hopper" });
    openApp("/user/workflow");

    expect(await screen.findByText("This page is not in the React UI yet.")).toBeVisible();
    expect(screen.getByText("Grace Hopper").closest("p")).toHaveTextContent("You are signed in as Grace Hopper.");
  });

  it("says when the user is an admin", async () => {
    signIn({ sub: "Ada Lovelace", role: "ADMIN" });
    openApp("/admin/user");

    const name = await screen.findByText("Ada Lovelace");
    expect(name.closest("p")).toHaveTextContent("You are signed in as Ada Lovelace, an admin.");
  });

  it("links to the same address in the main UI", async () => {
    signIn();
    openApp("/user/workflow?sort=name#top");

    expect(await screen.findByRole("link", { name: "Open it in the main UI" })).toHaveAttribute(
      "href",
      "/user/workflow?sort=name#top"
    );
  });
});
