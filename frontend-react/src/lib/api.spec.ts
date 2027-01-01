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
import { loadPage } from "@/lib/page-load";
import { apiRequests, fakeApi } from "@/testing/fake-api";
import { withBase } from "@/testing/open-app";
import { secondsFromNow, signIn } from "@/testing/sign-in";
import { api, HttpError } from "./api";

const token = () => localStorage.getItem("access_token");

const sentAuthorization = () => apiRequests()[0].headers.get("Authorization");

describe("api", () => {
  it("returns the JSON body of the answer", async () => {
    fakeApi({ "GET /dataset/list": [{ name: "Iris" }] });

    expect(await api.get("/dataset/list")).toEqual([{ name: "Iris" }]);
  });

  it("returns null for an answer without a body", async () => {
    fakeApi({ "PUT /dataset/1": new Response(null, { status: 200 }) });

    expect(await api.put("/dataset/1")).toBeNull();
  });

  it.each([
    ["GET", () => api.get("/dataset/1")],
    ["POST", () => api.post("/dataset/1")],
    ["PUT", () => api.put("/dataset/1")],
    ["DELETE", () => api.delete("/dataset/1")],
  ])("sends a %s without a body", async (method, send) => {
    fakeApi({ [`${method} /dataset/1`]: {} });

    await send();

    expect(apiRequests()[0]).toMatchObject({ method, path: "/dataset/1", body: undefined });
    expect(apiRequests()[0].headers.has("Content-Type")).toBe(false);
  });

  it.each([
    ["POST", api.post],
    ["PUT", api.put],
  ])("sends the body of a %s as JSON", async (method, send) => {
    fakeApi({ [`${method} /dataset/1`]: {} });

    await send("/dataset/1", { name: "Iris" });

    expect(apiRequests()[0].body).toEqual({ name: "Iris" });
    expect(apiRequests()[0].headers.get("Content-Type")).toBe("application/json");
  });

  it("sends the signed-in user's token", async () => {
    signIn();
    fakeApi({ "GET /dataset/list": [] });

    await api.get("/dataset/list");

    expect(sentAuthorization()).toBe(`Bearer ${token()}`);
  });

  it.each([
    ["that has expired", { exp: secondsFromNow(-1) }],
    ["of an INACTIVE account", { role: "INACTIVE" }],
  ])("does not send a token %s", async (_, claims) => {
    signIn(claims);
    fakeApi({ "GET /dataset/list": [] });

    await api.get("/dataset/list");

    expect(sentAuthorization()).toBeNull();
  });

  // The backend refuses an invalid token even where no sign-in is needed, so a stale token would break these.
  it.each(["/config/pre-login", "/config/settings/public"])(
    "never sends the token to %s, which anyone may read",
    async path => {
      signIn();
      fakeApi({ [`GET ${path}`]: {} });

      await api.get(path);

      expect(sentAuthorization()).toBeNull();
    }
  );

  it("throws an HttpError with the status and the message of an error answer", async () => {
    fakeApi({ "GET /dataset/9": Response.json({ code: 404, message: "No such dataset" }, { status: 404 }) });

    const error = await api.get("/dataset/9").catch((caught: unknown) => caught);

    expect(error).toBeInstanceOf(HttpError);
    expect(error).toMatchObject({ status: 404, message: "No such dataset" });
  });

  // Some endpoints send only the reason, under the Content-Type of their other answers.
  it("takes an error answer in plain text as the message", async () => {
    const headers = { "Content-Type": "application/json" };
    fakeApi({ "GET /dataset/9": new Response("No such dataset", { status: 404, headers }) });

    await expect(api.get("/dataset/9")).rejects.toThrow("No such dataset");
  });

  // The agent service, the LiteLLM proxy and some others send their reason under this name.
  it("takes the error field of an error answer as the message", async () => {
    fakeApi({ "GET /agents/9": Response.json({ error: "Agent not found" }, { status: 404 }) });

    await expect(api.get("/agents/9")).rejects.toThrow("Agent not found");
  });

  it.each([
    [
      "a proxy's HTML page",
      new Response("<h1>502</h1>", { status: 502, headers: { "Content-Type": "text/html; charset=utf-8" } }),
    ],
    ["JSON whose error is an object", Response.json({ error: { message: "Bad gateway" } }, { status: 502 })],
    ["no body", new Response(null, { status: 502 })],
  ])("names the status in the message when the error answer is %s", async (_, answer) => {
    fakeApi({ "GET /dataset/9": answer });

    await expect(api.get("/dataset/9")).rejects.toThrow("HTTP 502");
  });

  it.each([403, 500])("keeps the session on a %i, which is no refused token", async status => {
    signIn();
    fakeApi({ "GET /dataset/list": new Response(null, { status }) });

    await expect(api.get("/dataset/list")).rejects.toMatchObject({ status });

    expect(token()).not.toBeNull();
    expect(loadPage).not.toHaveBeenCalled();
  });

  // The Angular frontend has the same page at that address, without the base path. Without a returnUrl, its login page
  // opens the workflows page.
  it.each([
    ["/user/dataset?sort=name#top", `/login?returnUrl=${encodeURIComponent("/user/dataset?sort=name#top")}`],
    ["/", "/login"],
  ])("signs the user out on a 401 at %s, and opens %s", async (route, loginPage) => {
    signIn();
    window.history.replaceState(null, "", withBase(route));
    fakeApi({ "GET /dataset/list": new Response(null, { status: 401 }) });

    await expect(api.get("/dataset/list")).rejects.toMatchObject({ status: 401 });

    expect(token()).toBeNull();
    expect(loadPage).toHaveBeenCalledWith(loginPage);
  });

  it("opens no login page on a 401 for a visitor who is not signed in", async () => {
    fakeApi({ "GET /dataset/list": new Response(null, { status: 401 }) });

    await expect(api.get("/dataset/list")).rejects.toMatchObject({ status: 401 });

    expect(loadPage).not.toHaveBeenCalled();
  });

  it("opens the login page once for several 401s", async () => {
    signIn();
    fakeApi({ "GET /dataset/list": new Response(null, { status: 401 }) });

    await Promise.allSettled([api.get("/dataset/list"), api.get("/dataset/list")]);

    expect(loadPage).toHaveBeenCalledTimes(1);
  });

  // The answer is to the old token. The session of the newer one goes on.
  it("keeps the newer token that another tab stored while a request got a 401", async () => {
    signIn({ sub: "Ada Lovelace" });
    fakeApi({ "GET /dataset/list": new Response(null, { status: 401 }) });

    const request = api.get("/dataset/list");
    signIn({ sub: "Grace Hopper" });
    const newerToken = token();
    await expect(request).rejects.toMatchObject({ status: 401 });

    expect(token()).toBe(newerToken);
    expect(loadPage).not.toHaveBeenCalled();
  });

  it("keeps the session on a 401 to a request that carried no token", async () => {
    signIn();
    fakeApi({ "GET /config/pre-login": new Response(null, { status: 401 }) });

    await expect(api.get("/config/pre-login")).rejects.toMatchObject({ status: 401 });

    expect(token()).not.toBeNull();
    expect(loadPage).not.toHaveBeenCalled();
  });
});
