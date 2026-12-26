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
import { secondsFromNow, signIn } from "@/testing/sign-in";

describe("the pages under /user", () => {
  it.each(["/user/workflow?sort=name", "/user/no/such/page"])(
    "send a signed-out visitor at %s to the login page",
    async route => {
      expect(await redirectFrom(route)).toBe(`/login?returnUrl=${encodeURIComponent(route)}`);
    }
  );

  it("send a user whose session has expired to the login page", async () => {
    signIn({ exp: secondsFromNow(-1) });

    expect(await redirectFrom("/user/workflow")).toBe("/login?returnUrl=%2Fuser%2Fworkflow");
  });

  it("open in the Angular frontend for a signed-in user, as none is in React yet", async () => {
    signIn();

    expect(await redirectFrom("/user/workflow?sort=name#top")).toBe("/user/workflow?sort=name#top");
  });
});
