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
import { goOnWithout } from "@/lib/gui-config";

/**
 * The switches that show or hide the entries of the sidebar, as Angular's SidebarTabs in
 * frontend/src/app/common/type/gui-config.ts lists them. Each is the name of a public setting.
 */
export interface SidebarTabs {
  hub_enabled: boolean;
  home_enabled: boolean;
  workflow_enabled: boolean;
  dataset_enabled: boolean;
  model_enabled: boolean;
  your_work_enabled: boolean;
  workflows_enabled: boolean;
  compute_enabled: boolean;
  datasets_enabled: boolean;
  models_enabled: boolean;
  quota_enabled: boolean;
  forum_enabled: boolean;
  about_enabled: boolean;
}

/** What the pages read from the public settings. */
export interface PublicSettings {
  /** Address of the logo, or undefined when none is set. */
  logo?: string;
  /** Address of the logo that the collapsed sidebar shows. */
  miniLogo?: string;
  /** Address of the icon that the browser shows for the page. */
  favicon?: string;
  sidebarTabs: SidebarTabs;
}

/**
 * The site settings that anyone may read, as setting name and value. As Angular's AdminSettingsService does, it
 * loads them once per page load: staleTime keeps the answer. Settings that cannot be loaded answer none.
 */
const publicSettingsQuery = queryOptions({
  queryKey: ["config", "settings", "public"],
  queryFn: (): Promise<Record<string, string>> =>
    api.get<Record<string, string>>("/config/settings/public").catch(goOnWithout("/config/settings/public")),
  staleTime: Infinity,
});

/** Loads the public settings before a page shows. */
export async function loadPublicSettings(queryClient: QueryClient): Promise<void> {
  await queryClient.ensureQueryData(publicSettingsQuery);
}

/** The public settings that the pages read. When they cannot be loaded, no tab is on and no image is set. */
export function usePublicSettings(): PublicSettings {
  const { data: settings = {} } = useQuery(publicSettingsQuery);
  // A switch is on only when its setting is "true". A missing one is off, as in Angular's DashboardComponent.
  const on = (tab: keyof SidebarTabs) => settings[tab] === "true";
  return {
    logo: imageAddress(settings.logo),
    miniLogo: imageAddress(settings.mini_logo),
    favicon: imageAddress(settings.favicon),
    sidebarTabs: {
      hub_enabled: on("hub_enabled"),
      home_enabled: on("home_enabled"),
      workflow_enabled: on("workflow_enabled"),
      dataset_enabled: on("dataset_enabled"),
      model_enabled: on("model_enabled"),
      your_work_enabled: on("your_work_enabled"),
      workflows_enabled: on("workflows_enabled"),
      compute_enabled: on("compute_enabled"),
      datasets_enabled: on("datasets_enabled"),
      models_enabled: on("models_enabled"),
      quota_enabled: on("quota_enabled"),
      forum_enabled: on("forum_enabled"),
      about_enabled: on("about_enabled"),
    },
  };
}

/**
 * The address of an image setting. A relative one, such as the default assets/logos/logo.png, is relative to the
 * site root, where Angular serves its assets, and not to the address of a React page. A setting that is not an
 * address gives no image.
 */
function imageAddress(setting: string | undefined): string | undefined {
  const siteRoot = `${window.location.origin}/`;
  return setting && URL.canParse(setting, siteRoot) ? new URL(setting, siteRoot).href : undefined;
}
