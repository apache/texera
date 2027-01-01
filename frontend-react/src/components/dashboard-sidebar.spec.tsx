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

import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { HouseIcon } from "lucide-react";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { loadPage } from "@/lib/page-load";
import { sidebarMenu } from "@/lib/sidebar";
import { fakeApi } from "@/testing/fake-api";
import { openApp, withBase } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

/** The setting that shows each entry, and the entry's address. */
const switches = [
  ["home_enabled", "/home"],
  ["workflow_enabled", "/hub/workflow/result"],
  ["dataset_enabled", "/hub/dataset/result"],
  ["model_enabled", "/hub/model/result"],
  ["workflows_enabled", "/user/workflow"],
  ["datasets_enabled", "/user/dataset"],
  ["models_enabled", "/user/model"],
  ["compute_enabled", "/user/compute"],
  ["quota_enabled", "/user/quota"],
  ["forum_enabled", "/user/discussion"],
  ["about_enabled", "/about"],
];

const submenusOn = { hub_enabled: "true", your_work_enabled: "true" };

/** The links of the sidebar, as label and address. Most of them show once the settings have been loaded. */
function sidebarLinks() {
  const sidebar = screen.getByRole("navigation", { name: "Sidebar" });
  return within(sidebar)
    .queryAllByRole("link")
    .map(link => [link.textContent, link.getAttribute("href")]);
}

/** Rests the pointer on an element until its tooltip is open and in its place. */
async function hover(element: HTMLElement) {
  fireEvent.mouseEnter(element);
  fireEvent.mouseMove(element);
  await act(() => vi.advanceTimersByTimeAsync(150));
}

/** Adds the start page to the sidebar for one test. No page of the sidebar is in React yet, so it stands in for one. */
function addReactPage() {
  sidebarMenu.unshift({ title: "React", items: [{ label: "Start", icon: HouseIcon, path: "/", inReact: true }] });
  onTestFinished(() => void sidebarMenu.shift());
}

/** Gives the test a wide window, and returns a function that makes it narrow. */
function resizableWindow() {
  const wide = window.matchMedia.bind(window);
  const changes = new EventTarget();
  let narrow = false;
  vi.spyOn(window, "matchMedia").mockImplementation(query => ({
    ...wide(query),
    matches: narrow,
    addEventListener: changes.addEventListener.bind(changes),
  }));
  return () => {
    narrow = true;
    act(() => void changes.dispatchEvent(new Event("change")));
  };
}

describe("DashboardSidebar", () => {
  it("shows an admin every entry of Angular's sidebar, each at its Angular address", async () => {
    signIn({ role: "ADMIN" });
    const allOn = Object.fromEntries(switches.map(([setting]) => [setting, "true"]));
    fakeApi({ "GET /config/settings/public": { ...submenusOn, ...allOn } });
    openApp("/");

    await waitFor(() =>
      expect(sidebarLinks()).toEqual([
        ["Home", "/home"],
        ["Workflows", "/hub/workflow/result"],
        ["Datasets", "/hub/dataset/result"],
        ["Models", "/hub/model/result"],
        ["Workflows", "/user/workflow"],
        ["Datasets", "/user/dataset"],
        ["Models", "/user/model"],
        ["Compute", "/user/compute"],
        ["Warehouses", "/user/warehouse"],
        ["Environments", "/user/python-venv"],
        ["Quota", "/user/quota"],
        ["Forum", "/user/discussion"],
        ["Users", "/admin/user"],
        ["Executions", "/admin/execution"],
        ["Computing Units", "/admin/compute"],
        ["Gmail", "/admin/gmail"],
        ["Settings", "/admin/settings"],
        ["CU Images", "/admin/cu-image"],
        ["About", "/about"],
        ["Feedback", "/user/feedback"],
      ])
    );
    for (const title of ["Hub", "Your Work", "Admin"]) expect(screen.getByText(title)).toBeVisible();
  });

  it("shows only the Hub and About to a visitor who is not signed in", async () => {
    openApp("/");

    await waitFor(() =>
      expect(sidebarLinks()).toEqual([
        ["Home", "/home"],
        ["Workflows", "/hub/workflow/result"],
        ["Datasets", "/hub/dataset/result"],
        ["About", "/about"],
      ])
    );
  });

  it.each(switches)("shows a user the entry of %s only when that is on", async (setting, address) => {
    signIn();
    fakeApi({
      "GET /config/settings/public": { ...submenusOn, [setting]: "true" },
      "GET /config/gui": { warehouseEnabled: false },
    });
    openApp("/");

    await waitFor(() => {
      const addresses = sidebarLinks().map(([, address]) => address);
      // No switch hides these two from a signed-in user.
      expect(addresses.filter(shown => shown !== "/user/python-venv" && shown !== "/user/feedback")).toEqual([address]);
    });
  });

  it("hides the Hub and Your Work when their switches are off", async () => {
    signIn();
    fakeApi({
      "GET /config/settings/public": { home_enabled: "true", workflows_enabled: "true", about_enabled: "true" },
    });
    openApp("/");

    await waitFor(() =>
      expect(sidebarLinks()).toEqual([
        ["About", "/about"],
        ["Feedback", "/user/feedback"],
      ])
    );
  });

  it("leaves out a submenu whose entries are all hidden", async () => {
    fakeApi({ "GET /config/settings/public": { ...submenusOn, about_enabled: "true" } });
    openApp("/");

    await waitFor(() => expect(sidebarLinks()).toEqual([["About", "/about"]]));
    expect(screen.queryByText("Hub")).not.toBeInTheDocument();
  });

  it("opens a page in React through the router, and marks the link of the page that is open", async () => {
    addReactPage();
    openApp("/no-such-page");

    const start = await screen.findByRole("link", { name: "Start" });
    expect(start).toHaveAttribute("href", withBase("/"));
    expect(start).not.toHaveAttribute("data-active");
    fireEvent.click(start);

    expect(await screen.findByText("Welcome to the experimental React UI.")).toBeVisible();
    expect(screen.getByRole("link", { name: "Start" })).toHaveAttribute("data-active");
    expect(loadPage).not.toHaveBeenCalled();
  });

  it("is a drawer in a narrow window, whole even when it was collapsed, which closes when a page in React opens", async () => {
    addReactPage();
    const makeNarrow = resizableWindow();
    openApp("/no-such-page");
    fireEvent.click(await screen.findByRole("button", { name: "Toggle Sidebar" }));
    expect(await screen.findByRole("img", { name: "mini logo" })).toBeVisible();

    makeNarrow();
    fireEvent.click(screen.getByRole("button", { name: "Toggle Sidebar" }));
    const drawer = await screen.findByRole("dialog", { name: "Sidebar" });
    expect(within(drawer).getByRole("img", { name: "logo" })).toBeVisible();
    fireEvent.click(within(drawer).getByRole("link", { name: "Start" }));

    expect(await screen.findByText("Welcome to the experimental React UI.")).toBeVisible();
    await waitFor(() => expect(drawer).not.toBeInTheDocument());
  });

  it("shows an entry's tooltip, and when it is collapsed the label of an entry without one", async () => {
    signIn();
    openApp("/");
    const quota = await screen.findByRole("link", { name: "Quota" });
    vi.useFakeTimers();
    // The link's label is one "About". A tooltip is a second.
    const abouts = () => screen.getAllByText("About");

    await hover(quota);
    expect(screen.getByText("Quota information")).toBeVisible();
    await hover(screen.getByRole("link", { name: "About" }));
    expect(abouts()).toHaveLength(1);

    fireEvent.click(screen.getByRole("button", { name: "Toggle Sidebar" }));
    await hover(screen.getByRole("link", { name: "About" }));
    expect(abouts()).toHaveLength(2);
  });

  it("shows the logo, and the mini logo when it is collapsed", async () => {
    openApp("/");

    const image = (setting: string) => new URL(setting, `${window.location.origin}/`).href;
    expect(await screen.findByRole("img", { name: "logo" })).toHaveAttribute("src", image("assets/logos/logo.png"));
    fireEvent.click(screen.getByRole("button", { name: "Toggle Sidebar" }));
    expect(screen.getByRole("img")).toHaveAttribute("src", image("assets/logos/full_logo_small.png"));
  });

  it("shows no logo when none is set", async () => {
    fakeApi({ "GET /config/settings/public": { about_enabled: "true" } });
    openApp("/");

    await screen.findByRole("link", { name: "About" });
    expect(screen.queryByRole("img")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Toggle Sidebar" }));
    expect(screen.queryByRole("img")).not.toBeInTheDocument();
  });

  it("says Powered by Texera when attribution is on and it is expanded", async () => {
    fakeApi({ "GET /config/pre-login": { attributionEnabled: true } });
    openApp("/");

    const texera = await screen.findByRole("link", { name: "Texera" });
    expect(texera).toHaveAttribute("href", "https://texera.io");
    fireEvent.click(screen.getByRole("button", { name: "Toggle Sidebar" }));
    expect(texera).not.toBeInTheDocument();
  });

  it("does not say Powered by Texera when attribution is off", async () => {
    openApp("/");

    await screen.findByRole("link", { name: "About" });
    expect(screen.queryByText(/Powered by/)).not.toBeInTheDocument();
  });
});
