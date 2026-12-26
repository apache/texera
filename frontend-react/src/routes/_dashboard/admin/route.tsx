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

import { createFileRoute, redirect } from "@tanstack/react-router";
import { getSession, isAdmin } from "@/lib/session";

/**
 * The parent of the pages under /admin, which only an admin may open. As Angular's AdminGuardService does, it
 * sends anyone else to the workflows page, a page of the Angular app, which asks a signed-out visitor to sign in.
 */
export const Route = createFileRoute("/_dashboard/admin")({
  beforeLoad: () => {
    if (!isAdmin(getSession())) redirect({ href: "/user/workflow", reloadDocument: true, throw: true });
  },
});
