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
import { describe, expect, it, vi } from "vitest";
import { apiRequests, fakeApi, fakeFetch } from "@/testing/fake-api";
import { openApp, withBase } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

const sentPaths = () => apiRequests().map(request => request.path);

const startPageText = "Welcome to the experimental React UI.";

describe("the root route", () => {
  it("shows a page only once the configuration has been loaded", async () => {
    signIn();
    let answerGuiConfig = () => {};
    const guiConfigAnswered = new Promise<void>(resolve => {
      answerGuiConfig = resolve;
    });
    vi.stubGlobal("fetch", async (address: string, init?: RequestInit) => {
      if (address === "/api/config/gui") await guiConfigAnswered;
      return fakeFetch(address, init);
    });
    openApp("/");

    await waitFor(() => expect(sentPaths()).toContain("/config/settings/public"));
    expect(screen.queryByText(startPageText)).not.toBeInTheDocument();

    answerGuiConfig();

    expect(await screen.findByText(startPageText)).toBeVisible();
  });

  it("shows why a page could not be loaded", async () => {
    // React and TanStack Router report the error that the page shows.
    vi.spyOn(console, "error").mockImplementation(() => {});
    vi.spyOn(console, "warn").mockImplementation(() => {});
    fakeApi({ "GET /config/pre-login": Response.json({ message: "Texera is down." }, { status: 503 }) });
    openApp("/");

    expect(await screen.findByText("This page could not be loaded.")).toBeVisible();
    expect(screen.getByText("Texera is down.")).toBeVisible();
    expect(screen.queryByText(startPageText)).not.toBeInTheDocument();
  });

  it.each(["/no-such-page", "/no/such/page"])("renders 404 message for %s", async route => {
    openApp(route);

    expect(await screen.findByText("This page does not exist.")).toBeVisible();
    expect(screen.getByRole("link", { name: "start page" })).toHaveAttribute("href", withBase("/"));
  });
});
