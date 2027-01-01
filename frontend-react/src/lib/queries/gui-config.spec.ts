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

import { QueryClient, useQuery } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { createAppRouter } from "@/app/router";
import { apiRequests, fakeApi } from "@/testing/fake-api";
import { signIn } from "@/testing/sign-in";
import { guiConfigQuery, preLoginConfigQuery } from "./gui-config";

const sentPaths = () => apiRequests().map(request => request.path);

describe("the configuration", () => {
  // The root route asks for both parts on each visit, and a component that reads them can show later.
  it("is loaded once per page load, also the gui part of a user who may not read it", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    signIn({ role: "RESTRICTED" });
    fakeApi({ "GET /config/gui": new Response(null, { status: 403 }) });
    const queryClient = new QueryClient();

    await queryClient.query(preLoginConfigQuery);
    await queryClient.query(preLoginConfigQuery);
    await queryClient.query(guiConfigQuery);
    expect(await queryClient.query(guiConfigQuery)).toEqual({});

    expect(sentPaths()).toEqual(["/config/pre-login", "/config/gui"]);
    expect(warn).toHaveBeenCalledOnce();
  });

  it("has no gui part for a component that a visitor sees", async () => {
    const { result } = renderHook(() => useQuery(guiConfigQuery), { wrapper: createAppRouter().options.Wrap });

    await waitFor(() => expect(result.current.isFetching).toBe(false));
    expect(result.current.data).toBeUndefined();
    expect(sentPaths()).toEqual([]);
  });
});
