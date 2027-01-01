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

import { createFileRoute, Outlet } from "@tanstack/react-router";
import { cn } from "cn";
import { DashboardSidebar } from "@/components/dashboard-sidebar";
import { buttonVariants } from "@/components/ui/button";
import { SidebarInset, SidebarProvider, SidebarTrigger } from "@/components/ui/sidebar";
import { UserIcon } from "@/components/user-icon";
import { useSession } from "@/lib/session";

/**
 * The frame around the pages in this folder, as Angular's DashboardComponent: the sidebar, and a top bar with the
 * user menu or a Sign in button.
 */
export const Route = createFileRoute("/_dashboard")({
  component: Dashboard,
});

function Dashboard() {
  const session = useSession();
  return (
    <SidebarProvider>
      <DashboardSidebar />
      <SidebarInset>
        {/* The top bar stays in view when the page scrolls, as in Angular. */}
        <header className="sticky top-0 z-10 flex h-16 shrink-0 items-center justify-between gap-2 border-b bg-background px-4">
          <SidebarTrigger />
          {session ? (
            <UserIcon session={session} />
          ) : (
            <a
              href="/login"
              className={cn(buttonVariants({ size: "lg" }))}>
              Sign in
            </a>
          )}
        </header>
        <Outlet />
      </SidebarInset>
    </SidebarProvider>
  );
}
