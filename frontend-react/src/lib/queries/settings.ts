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
 * The site settings that anyone may read, such as favicon. As in Angular, they are loaded once per page load. After a
 * save, call invalidateQueries(publicSettingsQuery) to load them again.
 */
export const publicSettingsQuery = queryOptions({
  queryKey: ["config", "settings", "public"],
  queryFn: () => api.get<Record<string, string>>("/config/settings/public"),
  staleTime: Infinity,
});

/**
 * The full address of an image setting, or undefined when it is empty or not an address. A relative one, such as the
 * default favicon, starts at the site root, where Angular serves its images.
 */
export function imageAddress(setting: string | undefined): string | undefined {
  const siteRoot = window.location.origin;
  return setting && URL.canParse(setting, siteRoot) ? new URL(setting, siteRoot).href : undefined;
}
