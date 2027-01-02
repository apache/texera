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

import { useQuery } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { api } from "@/lib/api";
import { apiRequests, fakeApi } from "@/testing/fake-api";
import { createAppRouter } from "./router";

describe("createAppRouter", () => {
  it("does not repeat a request that failed", async () => {
    fakeApi({ "GET /dataset/1": new Response(null, { status: 403 }) });

    const { result } = renderHook(() => useQuery({ queryKey: ["dataset", 1], queryFn: () => api.get("/dataset/1") }), {
      wrapper: createAppRouter().options.Wrap,
    });

    await waitFor(() => expect(result.current.error).toMatchObject({ status: 403 }));
    expect(apiRequests()).toHaveLength(1);
  });

  it("does not load data again when the user comes back to the browser tab", async () => {
    fakeApi({ "GET /dataset/1": { name: "Iris" } });
    const { result } = renderHook(() => useQuery({ queryKey: ["dataset", 1], queryFn: () => api.get("/dataset/1") }), {
      wrapper: createAppRouter().options.Wrap,
    });
    await waitFor(() => expect(result.current.data).toEqual({ name: "Iris" }));

    // The browser sends this event when the tab is shown again.
    window.dispatchEvent(new Event("visibilitychange"));
    // A request would start a moment later.
    await act(() => new Promise(resolve => setTimeout(resolve, 20)));

    expect(apiRequests()).toHaveLength(1);
  });
});
