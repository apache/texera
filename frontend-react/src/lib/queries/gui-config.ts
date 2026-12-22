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

import { queryOptions } from "@tanstack/react-query";
import { api } from "@/lib/api";
import { getSession } from "@/lib/session";

/**
 * The part of the frontend's configuration that anyone may read. The root route loads both parts before a page shows,
 * as Angular's GuiConfigService does before the app starts, and staleTime keeps them.
 *
 * The types of the two parts have only the fields that the app reads. Angular's GuiConfig, in
 * frontend/src/app/common/type/gui-config.ts, has all of them. Add a field here when a page needs it.
 */
export const preLoginConfigQuery = queryOptions({
  queryKey: ["config", "pre-login"],
  queryFn: () => api.get<{ attributionEnabled: boolean }>("/config/pre-login"),
  staleTime: Infinity,
});

/** What the app reads of the part of the configuration that needs a sign-in. */
export interface GuiConfig {
  warehouseEnabled: boolean;
}

/**
 * The part that needs a sign-in, so it has no data for a visitor. When the backend refuses it, as it does for a user
 * with the role RESTRICTED, the app goes on with an empty one, as Angular does.
 */
export const guiConfigQuery = queryOptions({
  queryKey: ["config", "gui"],
  queryFn: () =>
    api.get<GuiConfig>("/config/gui").catch((error: unknown): Partial<GuiConfig> => {
      console.warn("Failed to load /config/gui; continuing without it.", error);
      return {};
    }),
  enabled: () => getSession() !== null,
  staleTime: Infinity,
});
