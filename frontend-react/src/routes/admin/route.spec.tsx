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

import { describe, expect, it } from "vitest";
import { redirectFrom } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

describe("the pages under /admin", () => {
  // As Angular's AdminGuardService does. The workflows page asks a signed-out visitor to sign in.
  it.each([
    ["a REGULAR user", () => signIn({ role: "REGULAR" })],
    ["a RESTRICTED user", () => signIn({ role: "RESTRICTED" })],
    ["a signed-out visitor", () => {}],
  ])("send %s to the workflows page", async (_, signInVisitor) => {
    signInVisitor();

    expect(await redirectFrom("/admin/user")).toBe("/user/workflow");
  });

  it("open in the Angular frontend for an admin, as none is in React yet", async () => {
    signIn({ role: "ADMIN" });

    expect(await redirectFrom("/admin/user")).toBe("/admin/user");
  });
});
