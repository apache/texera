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

import { useQuery } from "@tanstack/react-query";
import { createRootRouteWithContext, type ErrorComponentProps, Outlet } from "@tanstack/react-router";
import type { RouterContext } from "@/app/router";
import { CenteredPage } from "@/components/centered-page";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Toaster } from "@/components/ui/sonner";
import { TooltipProvider } from "@/components/ui/tooltip";
import { guiConfigQuery, preLoginConfigQuery } from "@/lib/queries/gui-config";
import { imageAddress, publicSettingsQuery } from "@/lib/queries/settings";
import { getSession } from "@/lib/session";

export const Route = createRootRouteWithContext<RouterContext>()({
  // Every page waits for the configuration, as the Angular app does before it starts, so that what the configuration
  // turns on or off does not change after the page shows.
  loader: async ({ context: { queryClient } }) => {
    await Promise.all([
      queryClient.query(preLoginConfigQuery),
      getSession() !== null && queryClient.query(guiConfigQuery),
    ]);
  },
  component: Root,
  errorComponent: ErrorPage,
});

/**
 * What every page has besides its own content: the favicon that an admin sets, tooltips, and the toasts that a page
 * raises with toast() from sonner.
 */
function Root() {
  const { data: settings } = useQuery(publicSettingsQuery);
  const favicon = imageAddress(settings?.favicon);
  return (
    // A tooltip opens 150 ms after the pointer rests and closes 100 ms after it leaves, as ng-zorro's do in Angular.
    <TooltipProvider
      delay={150}
      closeDelay={100}>
      {/* React puts this element in the head of the document. */}
      {favicon && (
        <link
          rel="icon"
          href={favicon}
        />
      )}
      <Outlet />
      <Toaster position="top-center" />
    </TooltipProvider>
  );
}

/** The page for a failed load. It shows without the frame of the pages, which needs the configuration. */
function ErrorPage({ error }: ErrorComponentProps) {
  return (
    <main className="flex min-h-svh flex-col">
      <CenteredPage>
        <Card>
          <CardHeader>
            <CardTitle>
              <h1>Texera</h1>
            </CardTitle>
            <CardDescription>This page could not be loaded.</CardDescription>
          </CardHeader>
          <CardContent>
            <p>{error instanceof Error ? error.message : String(error)}</p>
          </CardContent>
        </Card>
      </CenteredPage>
    </main>
  );
}
