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

import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { render } from "@testing-library/react";
import { vi } from "vitest";
import { createAppRouter } from "@/app/router";

/** Returns the URL path of a route under the app's base path. */
export function withBase(route: string): string {
  return import.meta.env.BASE_URL.replace(/\/$/, "") + route;
}

/** Renders the app at the given route (e.g. "/" for the start page). */
export function openApp(route: string) {
  // The router has a history of its own here, but api reads the window's address.
  window.history.replaceState(null, "", withBase(route));
  const router = createAppRouter(createMemoryHistory({ initialEntries: [withBase(route)] }));
  return render(<RouterProvider router={router} />);
}

/**
 * Returns the address in the Angular frontend that a route redirects to, or undefined if the route stays in the
 * app. The router does not load the address, because jsdom cannot load another page.
 */
export async function redirectFrom(route: string): Promise<string | undefined> {
  const router = createAppRouter(createMemoryHistory({ initialEntries: [withBase(route)] }));
  const navigate = vi.spyOn(router, "navigate").mockResolvedValue();
  await router.load();
  const redirect = navigate.mock.lastCall?.[0];
  return redirect?.reloadDocument ? redirect.href : undefined;
}
