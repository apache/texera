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
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { createAppRouter } from "@/app/router";
import { apiRequests, fakeApi } from "@/testing/fake-api";
import { withBase } from "@/testing/open-app";
import { imageAddress, publicSettingsQuery } from "./settings";

/** Shows one of the settings. */
function FaviconSetting() {
  const { data: settings } = useQuery(publicSettingsQuery);
  return <p>Favicon: {settings?.favicon}</p>;
}

describe("the public settings", () => {
  it("are loaded once per page load, also for a component that shows them later", async () => {
    fakeApi({ "GET /config/settings/public": { favicon: "old.png" } });
    const { rerender } = render(<FaviconSetting key="first" />, { wrapper: createAppRouter().options.Wrap });
    await screen.findByText("Favicon: old.png");

    rerender(<FaviconSetting key="later" />);

    expect(screen.getByText("Favicon: old.png")).toBeVisible();
    expect(apiRequests()).toHaveLength(1);
  });

  it("are loaded again after a save, for every component that shows them", async () => {
    fakeApi({ "GET /config/settings/public": { favicon: "old.png" } });
    const { Wrap, context } = createAppRouter().options;
    render(
      <>
        <FaviconSetting />
        <FaviconSetting />
      </>,
      { wrapper: Wrap }
    );
    expect(await screen.findAllByText("Favicon: old.png")).toHaveLength(2);

    fakeApi({ "GET /config/settings/public": { favicon: "new.png" } });
    await context.queryClient.invalidateQueries(publicSettingsQuery);

    expect(await screen.findAllByText("Favicon: new.png")).toHaveLength(2);
    expect(apiRequests()).toHaveLength(2);
  });

  it.each([
    ["an image of the Angular frontend", "assets/logos/logo.png", `${window.location.origin}/assets/logos/logo.png`],
    ["an uploaded image", "data:image/png;base64,iVBORw0KGgo=", "data:image/png;base64,iVBORw0KGgo="],
    ["no image", "", undefined],
    ["a text that is no address", "http://", undefined],
  ])("give the address of %s", (_setting, setting, address) => {
    window.history.replaceState(null, "", withBase("/user/dataset"));

    expect(imageAddress(setting)).toBe(address);
  });
});
