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

import { useLocation } from "@tanstack/react-router";
import { cn } from "cn";
import { CenteredPage } from "@/components/centered-page";
import { buttonVariants } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardFooter, CardHeader, CardTitle } from "@/components/ui/card";
import { isAdmin, useSession } from "@/lib/session";

/**
 * The page at an address under /user or /admin that has no page in the React app yet, which the user may open:
 * the check of the folder's route.tsx let them in. It says who is signed in, and links to the same address in
 * the main UI.
 */
export function NotInReactPage() {
  const session = useSession();
  // The router's address leaves out the base path, so it is the address of the same page in the main UI.
  const { href } = useLocation();
  return (
    <CenteredPage>
      <Card>
        <CardHeader>
          <CardTitle>
            <h1>Texera</h1>
          </CardTitle>
          <CardDescription>This page is not in the React UI yet.</CardDescription>
        </CardHeader>
        {session && (
          <CardContent>
            <p>
              You are signed in as <strong>{session.name}</strong>
              {isAdmin(session) && ", an admin"}.
            </p>
          </CardContent>
        )}
        <CardFooter>
          <a
            href={href}
            className={cn(buttonVariants())}>
            Open it in the main UI
          </a>
        </CardFooter>
      </Card>
    </CenteredPage>
  );
}
