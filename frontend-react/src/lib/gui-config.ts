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

import { type QueryClient, queryOptions, useQuery } from "@tanstack/react-query";
import { api } from "@/lib/api";
import { getSession, useSession } from "@/lib/session";

/**
 * The switches and values that configure the frontend: only those that the React app reads. Angular's GuiConfig in
 * frontend/src/app/common/type/gui-config.ts lists all of them. Add a field here when a page needs it.
 */
export interface GuiConfig {
  attributionEnabled: boolean;
  warehouseEnabled: boolean;
}

// config-service/.../ConfigResource.scala serves the configuration in parts: /config/pre-login to anyone, and
// /config/gui to a signed-in user. Each part is loaded once per page load, as Angular loads it once when it starts:
// staleTime keeps the answer. A gui part that cannot be loaded answers an empty part, which is kept too, so that it is
// not asked for again.
const preLoginConfigQuery = queryOptions({
  queryKey: ["config", "pre-login"],
  queryFn: () => api.get<Pick<GuiConfig, "attributionEnabled">>("/config/pre-login"),
  staleTime: Infinity,
});

const guiConfigQuery = queryOptions({
  queryKey: ["config", "gui"],
  queryFn: () => api.get<Pick<GuiConfig, "warehouseEnabled">>("/config/gui").catch(goOnWithout("/config/gui")),
  staleTime: Infinity,
});

/**
 * Loads the configuration before a page shows, as Angular's GuiConfigService.load does when the app starts: the
 * pre-login part always, and the gui part when someone is signed in. It fails when the pre-login part fails.
 */
export async function loadGuiConfig(queryClient: QueryClient): Promise<void> {
  await Promise.all([
    queryClient.ensureQueryData(preLoginConfigQuery),
    getSession() !== null && queryClient.ensureQueryData(guiConfigQuery),
  ]);
}

/** The configuration loaded so far. A field of a part that is not loaded is undefined. */
export function useGuiConfig(): Partial<GuiConfig> {
  const signedIn = useSession() !== null;
  const { data: preLogin } = useQuery(preLoginConfigQuery);
  const { data: gui } = useQuery({ ...guiConfigQuery, enabled: signedIn });
  return { ...preLogin, ...gui };
}

/** The answer for a part that could not be loaded: it says so in the console, as Angular does, and is empty. */
export function goOnWithout(path: string) {
  return (error: unknown) => {
    console.warn(`Failed to load ${path}; continuing without it.`, error);
    return {};
  };
}
