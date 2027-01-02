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
import { createRootRouteWithContext, Link, Outlet } from "@tanstack/react-router";
import type { RouterContext } from "@/app/router";
import { CenteredPage } from "@/components/centered-page";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { imageAddress, publicSettingsQuery } from "@/lib/queries/settings";

export const Route = createRootRouteWithContext<RouterContext>()({
  component: Root,
  notFoundComponent: NotFoundPage,
});

/** What every page has besides its own content: the favicon that an admin sets. */
function Root() {
  const { data: settings } = useQuery(publicSettingsQuery);
  const favicon = imageAddress(settings?.favicon);
  return (
    <>
      {/* React puts this element in the head of the document. */}
      {favicon && (
        <link
          rel="icon"
          href={favicon}
        />
      )}
      <Outlet />
    </>
  );
}

function NotFoundPage() {
  return (
    <CenteredPage>
      <Card>
        <CardHeader>
          <CardTitle>
            <h1>Texera</h1>
          </CardTitle>
          <CardDescription>This page does not exist.</CardDescription>
        </CardHeader>
        <CardContent>
          <p>
            Go to the{" "}
            <Link
              to="/"
              className="text-primary underline underline-offset-4">
              start page
            </Link>
            .
          </p>
        </CardContent>
      </Card>
    </CenteredPage>
  );
}
