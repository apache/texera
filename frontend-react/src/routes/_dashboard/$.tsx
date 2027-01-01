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

import { createFileRoute, Link } from "@tanstack/react-router";
import { CenteredPage } from "@/components/centered-page";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";

/**
 * Every address that has no page in the React app. An address without a route would not match route.tsx, which has
 * no address of its own, so the page-not-found page would show without the frame.
 */
export const Route = createFileRoute("/_dashboard/$")({
  component: NotFoundPage,
});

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
