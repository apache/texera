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

import { createFileRoute } from "@tanstack/react-router";
import { withBase } from "@/lib/base-path";
import { loadPage } from "@/lib/page-load";
import { getSession, loginUrl } from "@/lib/session";

/**
 * The parent of the pages under /user, which need a signed-in user, as Angular's AuthGuardService requires. It
 * sends anyone else to the login page, with the page they asked for as returnUrl.
 */
export const Route = createFileRoute("/user")({
  // Not on a preload, such as when a link is hovered: only a visit is checked.
  beforeLoad: ({ location, preload }) => {
    if (preload || getSession() !== null) return;
    return loadPage(loginUrl(withBase(location.href)));
  },
});
