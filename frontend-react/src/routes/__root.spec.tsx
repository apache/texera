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
import { describe, expect, it } from "vitest";
import { fakeApi } from "@/testing/fake-api";
import { openApp, withBase } from "@/testing/open-app";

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

    await screen.findByText("Welcome to the experimental React UI.");
    // The page shows before the answer arrives, so wait for the answer too.
    await act(() => new Promise(resolve => setTimeout(resolve, 20)));

    expect(screen.getByText("Welcome to the experimental React UI.")).toBeVisible();
    expect(favicon()).toBeNull();
  });

  it.each(["/no-such-page", "/no/such/page"])("renders 404 message for %s", async route => {
    openApp(route);

    expect(await screen.findByText("This page does not exist.")).toBeVisible();
    expect(screen.getByRole("link", { name: "start page" })).toHaveAttribute("href", withBase("/"));
  });
});
