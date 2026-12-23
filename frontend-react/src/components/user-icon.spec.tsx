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

import { fireEvent, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { loadPage } from "@/lib/page-load";
import { openApp } from "@/testing/open-app";
import { signIn } from "@/testing/sign-in";

describe("UserIcon", () => {
  it("shows the first five characters of the user's name", async () => {
    signIn({ sub: "Ada Lovelace" });
    openApp("/");

    expect(await screen.findByRole("button", { name: "Ada Lovelace" })).toHaveTextContent("Ada L");
  });

  it("shows the user's picture, which it asks for without a referrer", async () => {
    // jsdom loads no image. This one is loaded at once, so that the avatar shows it.
    vi.stubGlobal(
      "Image",
      class {
        complete = true;
        naturalWidth = 1;
      }
    );
    signIn({ sub: "Ada Lovelace", avatar: "https://lh3.googleusercontent.com/a/ada" });
    openApp("/");

    const picture = (await screen.findByRole("button", { name: "Ada Lovelace" })).querySelector("img");
    expect(picture).toHaveAttribute("src", "https://lh3.googleusercontent.com/a/ada");
    expect(picture).toHaveAttribute("referrerpolicy", "no-referrer");
  });

  it("signs out, removes the forum's cookie and opens the About page", async () => {
    document.cookie = "flarum_remember=forum-token; path=/";
    signIn({ sub: "Ada Lovelace" });
    openApp("/");

    fireEvent.click(await screen.findByRole("button", { name: "Ada Lovelace" }));
    fireEvent.click(await screen.findByRole("menuitem", { name: "Sign Out" }));

    expect(localStorage.getItem("access_token")).toBeNull();
    expect(document.cookie).not.toContain("flarum_remember");
    expect(loadPage).toHaveBeenCalledWith("/about");
  });
});
