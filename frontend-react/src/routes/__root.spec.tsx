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

import { act, screen, waitFor } from "@testing-library/react";
import { toast } from "sonner";
import { describe, expect, it, vi } from "vitest";
import { apiRequests, fakeApi, fakeFetch } from "@/testing/fake-api";
import { openApp, withBase } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

const startPageText = "Welcome to the experimental React UI.";

const favicon = () => document.querySelector("link[rel=icon]");

describe("the root route", () => {
  it("gives every page the favicon that an admin sets", async () => {
    fakeApi({ "GET /config/settings/public": { favicon: "assets/logos/logo.png" } });
    openApp("/no/such/page");

    const address = `${window.location.origin}/assets/logos/logo.png`;
    await waitFor(() => expect(favicon()).toHaveAttribute("href", address));
  });

  it("shows a page without a favicon when the settings cannot be loaded", async () => {
    fakeApi({ "GET /config/settings/public": new Response(null, { status: 500 }) });
    openApp("/");

    await screen.findByText(startPageText);
    // The page shows before the answer arrives, so wait for the answer too.
    await act(() => new Promise(resolve => setTimeout(resolve, 20)));

    expect(screen.getByText(startPageText)).toBeVisible();
    expect(favicon()).toBeNull();
  });

  it("shows the toasts that a page raises", async () => {
    openApp("/");

    await screen.findByText(startPageText);
    act(() => {
      toast.success("The workflow is saved.");
    });

    expect(await screen.findByText("The workflow is saved.")).toBeVisible();
  });

  it("shows a page only once both parts of the configuration have been loaded", async () => {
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

    await expect(screen.findByText(startPageText, {}, { timeout: 200 })).rejects.toThrow();
    answerGuiConfig();
    expect(await screen.findByText(startPageText)).toBeVisible();
  });

  it("does not ask for the gui part of the configuration when nobody is signed in", async () => {
    openApp("/");

    await screen.findByText(startPageText);
    expect(apiRequests().map(request => request.path)).toEqual(["/config/pre-login", "/config/settings/public"]);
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
