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

import { fireEvent, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { openApp } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

describe("StartPage", () => {
  // "" is the base path without its trailing slash.
  it.each(["", "/"])("renders at route %j", async route => {
    openApp(route);

    expect(await screen.findByRole("heading", { name: "Texera" })).toBeVisible();
  });

  it("shows the signed-in user's name", async () => {
    signIn({ sub: "Ada Lovelace" });
    openApp("/");

    expect(await screen.findByText("Ada Lovelace")).toBeVisible();
    expect(screen.queryByRole("link", { name: "Sign in" })).not.toBeInTheDocument();
  });

  it("links to /login when signed out", async () => {
    openApp("/");

    expect(await screen.findByRole("link", { name: "Sign in" })).toHaveAttribute("href", "/login");
  });

  it("links to the main UI", async () => {
    openApp("/");

    expect(await screen.findByRole("link", { name: "Open the main UI" })).toHaveAttribute("href", "/");
  });

  it("draws the border of the outline button around the link to the main UI", async () => {
    openApp("/");

    const link = await screen.findByRole("link", { name: "Open the main UI" });
    expect(link).toHaveClass("border-border");
    // Every button starts with a transparent border, which would hide the outline if it stayed.
    expect(link).not.toHaveClass("border-transparent");
  });

  it("switches to the dark theme", async () => {
    openApp("/");

    fireEvent.click(await screen.findByRole("button", { name: "Switch to dark theme" }));

    expect(document.documentElement).toHaveClass("dark");
  });
});
