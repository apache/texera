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
import { cn } from "cn";
import { CenteredPage } from "@/components/centered-page";
import { ThemeToggle } from "@/components/theme-toggle";
import { buttonVariants } from "@/components/ui/button";
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { useSession } from "@/lib/session";

export const Route = createFileRoute("/")({
  component: StartPage,
});

function StartPage() {
  const session = useSession();
  // cn() around buttonVariants() removes the classes of the base button that the variant replaces.
  return (
    <CenteredPage>
      <Card>
        <CardHeader>
          <CardTitle>
            <h1>Texera</h1>
          </CardTitle>
          <CardDescription>Welcome to the experimental React UI.</CardDescription>
          <CardAction>
            <ThemeToggle />
          </CardAction>
        </CardHeader>
        <CardContent>
          {session ? (
            <p>
              You are signed in as <strong>{session.name}</strong>.
            </p>
          ) : (
            <p>You are not signed in.</p>
          )}
        </CardContent>
        <CardFooter className="gap-2">
          {!session && (
            <a
              href="/login"
              className={cn(buttonVariants())}>
              Sign in
            </a>
          )}
          <a
            href="/"
            className={cn(buttonVariants({ variant: "outline" }))}>
            Open the main UI
          </a>
        </CardFooter>
      </Card>
    </CenteredPage>
  );
}
