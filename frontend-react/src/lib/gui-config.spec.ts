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

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { apiRequests, fakeApi } from "@/testing/fake-api";
import { signIn } from "@/testing/sign-in";
import { loadGuiConfig, useGuiConfig } from "./gui-config";

const sentPaths = () => apiRequests().map(request => request.path);

/** Reads the configuration in a component, and waits until no request is open. */
async function readGuiConfig(queryClient: QueryClient) {
  const wrapper = ({ children }: { children: ReactNode }) =>
    createElement(QueryClientProvider, { client: queryClient }, children);
  const { result } = renderHook(() => useGuiConfig(), { wrapper });
  await waitFor(() => expect(queryClient.isFetching()).toBe(0));
  return result.current;
}

describe("the configuration", () => {
  it("merges the pre-login and the gui config when someone is signed in", async () => {
    signIn();
    fakeApi({
      "GET /config/pre-login": { attributionEnabled: true },
      "GET /config/gui": { warehouseEnabled: true },
    });

    expect(await readGuiConfig(new QueryClient())).toEqual({ attributionEnabled: true, warehouseEnabled: true });
  });

  it("asks only for the pre-login config when nobody is signed in", async () => {
    fakeApi({ "GET /config/pre-login": { attributionEnabled: true } });
    const queryClient = new QueryClient();

    await loadGuiConfig(queryClient);

    expect(await readGuiConfig(queryClient)).toEqual({ attributionEnabled: true });
    expect(sentPaths()).toEqual(["/config/pre-login"]);
  });

  // The router runs the loader again on each visit, and a component that reads the configuration can mount later.
  it("asks for each part once, even for a gui part that cannot be loaded, and says so in the console", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    signIn();
    fakeApi({ "GET /config/gui": new Response(null, { status: 403 }) });
    const queryClient = new QueryClient();

    await loadGuiConfig(queryClient);
    await loadGuiConfig(queryClient);
    await readGuiConfig(queryClient);

    expect(sentPaths()).toEqual(["/config/pre-login", "/config/gui"]);
    expect(warn).toHaveBeenCalledOnce();
  });
});
