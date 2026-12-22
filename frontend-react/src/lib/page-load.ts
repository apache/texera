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

/**
 * Leaves the React app for another address, such as Angular's /login, with a full page load. The address
 * replaces the current entry of the browser history, so the back button does not return to the page that sent
 * the user away.
 *
 * The returned promise never settles, because the page is going away: a route's beforeLoad that returns it
 * keeps the route from loading meanwhile. Tests replace this function (see src/testing/setup.ts), because jsdom
 * cannot load another page.
 */
export function loadPage(href: string): Promise<never> {
  window.location.replace(href);
  return new Promise(() => {});
}
