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
import { withBase } from "@/testing/open-app";
import { loadPublicSettings, usePublicSettings } from "./public-settings";

const noTabs = {
  hub_enabled: false,
  home_enabled: false,
  workflow_enabled: false,
  dataset_enabled: false,
  model_enabled: false,
  your_work_enabled: false,
  workflows_enabled: false,
  datasets_enabled: false,
  models_enabled: false,
  compute_enabled: false,
  quota_enabled: false,
  forum_enabled: false,
  about_enabled: false,
};

/** Reads the public settings in a component, and waits until no request is open. */
async function readPublicSettings(queryClient = new QueryClient()) {
  const wrapper = ({ children }: { children: ReactNode }) =>
    createElement(QueryClientProvider, { client: queryClient }, children);
  const { result } = renderHook(() => usePublicSettings(), { wrapper });
  await waitFor(() => expect(queryClient.isFetching()).toBe(0));
  return result.current;
}

describe("the public settings", () => {
  it('turns on the sidebar switches whose setting is "true"', async () => {
    fakeApi({ "GET /config/settings/public": { hub_enabled: "true", about_enabled: "true", forum_enabled: "false" } });

    const { sidebarTabs } = await readPublicSettings();

    expect(sidebarTabs).toEqual({ ...noTabs, hub_enabled: true, about_enabled: true });
  });

  // Angular serves its images at the site root, and the React pages are under another path.
  it("reads the logo, the mini logo and the favicon relative to the site root", async () => {
    window.history.replaceState(null, "", withBase("/user/dataset"));

    expect(await readPublicSettings()).toMatchObject({
      logo: `${window.location.origin}/assets/logos/logo.png`,
      miniLogo: `${window.location.origin}/assets/logos/full_logo_small.png`,
      favicon: `${window.location.origin}/assets/logos/favicon-32x32.png`,
    });
  });

  // The admin settings page stores an uploaded image as a data URI.
  it("keeps an image given as a data URI", async () => {
    fakeApi({ "GET /config/settings/public": { logo: "data:image/png;base64,iVBORw0KGgo=" } });

    expect(await readPublicSettings()).toMatchObject({ logo: "data:image/png;base64,iVBORw0KGgo=" });
  });

  // An admin may set any text. In Angular such an image does not show either, and the other settings stay in use.
  it.each(["", "http://"])("has no logo when its setting is %j, which is no address", async logo => {
    fakeApi({ "GET /config/settings/public": { logo, about_enabled: "true" } });

    expect(await readPublicSettings()).toEqual({ sidebarTabs: { ...noTabs, about_enabled: true } });
  });

  // The router runs the loader again on each visit, and a component that reads the settings can mount later.
  it("asks for the settings once, even when they cannot be loaded, and then has no tab and no image", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    fakeApi({ "GET /config/settings/public": new Response(null, { status: 500 }) });
    const queryClient = new QueryClient();

    await loadPublicSettings(queryClient);
    await loadPublicSettings(queryClient);

    expect(await readPublicSettings(queryClient)).toEqual({ sidebarTabs: noTabs });
    expect(apiRequests()).toHaveLength(1);
    expect(warn).toHaveBeenCalledOnce();
  });
});
