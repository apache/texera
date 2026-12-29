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

/**
 * The site settings that anyone may read, by name, such as favicon and about_enabled. An admin sets them. A component
 * reads them with useQuery(publicSettingsQuery).
 *
 * As in Angular, they are loaded once per page load: staleTime keeps them. A save calls
 * invalidateQueries(publicSettingsQuery), which loads them again for every component that shows them.
 */
export const publicSettingsQuery = queryOptions({
  queryKey: ["config", "settings", "public"],
  queryFn: () => api.get<Record<string, string>>("/config/settings/public"),
  staleTime: Infinity,
});

/**
 * The address of an image setting, such as favicon, or undefined when the setting is not an address. A relative one,
 * such as the default assets/logos/favicon-32x32.png, is relative to the site root, where Angular serves its images,
 * and not to the address of a React page.
 */
export function imageAddress(setting: string | undefined): string | undefined {
  const siteRoot = window.location.origin;
  return setting && URL.canParse(setting, siteRoot) ? new URL(setting, siteRoot).href : undefined;
}
