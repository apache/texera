// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Unit tests for pr-of-run.js, run by test_pr_of_run.sh. The run's head
// branch can be any name a fork picks, so several cases aim it at other PRs.

"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  EVENT_WINDOW_MS,
  startedRun,
  pickPullRequest,
  previousBodyForRun,
  resolvePullRequest,
  loadResolved,
} = require("./pr-of-run.js");

const FORK = { id: 1001, full_name: "alice/texera", owner: { login: "alice" } };
const OTHER = { id: 2002, full_name: "mallory/texera", owner: { login: "mallory" } };
const T0 = "2026-12-04T10:00:00Z";

function run({ repo = FORK, branch = "fix/thing", sha = "abc123", createdAt = "2026-12-04T10:00:30Z", pullRequests = [] } = {}) {
  return {
    id: 77,
    event: "pull_request",
    head_sha: sha,
    head_branch: branch,
    head_repository: repo,
    created_at: createdAt,
    pull_requests: pullRequests,
  };
}

function pull({
  number = 42,
  repo = FORK,
  branch = "fix/thing",
  sha = "abc123",
  state = "open",
  merged = false,
  createdAt = T0,
  closedAt = null,
  body = "",
} = {}) {
  return {
    number,
    state,
    merged,
    draft: false,
    body,
    created_at: createdAt,
    closed_at: closedAt,
    user: { login: "alice", type: "User" },
    base: { ref: "main" },
    head: { ref: branch, sha, repo: repo && { id: repo.id, full_name: repo.full_name } },
  };
}

const at = (iso, ms) => new Date(Date.parse(iso) + ms).toISOString();

test("startedRun", async (t) => {
  const r = run();
  await t.test("an event just before the run started it", () => assert.equal(startedRun(T0, r), true));
  await t.test("small clock skew is tolerated", () => assert.equal(startedRun(at(r.created_at, 30_000), r), true));
  await t.test("an event long before did not", () =>
    assert.equal(startedRun(at(r.created_at, -EVENT_WINDOW_MS - 1), r), false));
  await t.test("an event after the run did not", () =>
    assert.equal(startedRun(at(r.created_at, 5 * 60_000), r), false));
  await t.test("no time, no event", () => assert.equal(startedRun(null, r), false));
});

test("pickPullRequest", async (t) => {
  await t.test("the fork's open PR on that branch", () => {
    assert.equal(pickPullRequest([pull()], run()).pr.number, 42);
  });
  await t.test("a PR from another fork with the same branch name is not it", () => {
    const r = pickPullRequest([pull({ repo: OTHER })], run());
    assert.equal(r.pr, undefined);
    assert.match(r.reason, /no PR from alice\/texera:fix\/thing/);
  });
  await t.test("a PR on another branch of the fork is not it", () => {
    assert.equal(pickPullRequest([pull({ branch: "main" })], run()).pr, undefined);
  });
  await t.test("a deleted fork has no head repository", () => {
    assert.match(pickPullRequest([pull()], run({ repo: null })).reason, /no head repository/);
  });
  await t.test("a PR opened after the run is not it", () => {
    const r = run();
    assert.equal(pickPullRequest([pull({ createdAt: at(r.created_at, 5 * 60_000) })], r).pr, undefined);
  });
  await t.test("prefers the PR whose head is the run's commit", () => {
    const old = pull({ number: 10, state: "closed", sha: "abc123" });
    const now = pull({ number: 11, sha: "def456" });
    assert.equal(pickPullRequest([now, old], run()).pr.number, 10);
  });
  await t.test("otherwise the open PR, after a push moved its head", () => {
    const old = pull({ number: 10, state: "closed", sha: "999" });
    const now = pull({ number: 11, sha: "def456" });
    assert.equal(pickPullRequest([old, now], run()).pr.number, 11);
  });
  await t.test("a closed PR whose head is elsewhere is not guessed", () => {
    assert.equal(pickPullRequest([pull({ state: "closed", sha: "999" })], run()).pr, undefined);
  });
  await t.test("two open PRs from one branch: refuses to guess", () => {
    const r = pickPullRequest([pull({ number: 1 }), pull({ number: 2 })], run());
    assert.equal(r.pr, undefined);
    assert.match(r.reason, /#1, #2/);
  });
  await t.test("two open PRs from one branch: the run's named PR decides", () => {
    const r = run({ pullRequests: [{ number: 2 }] });
    assert.equal(pickPullRequest([pull({ number: 1 }), pull({ number: 2 })], r).pr.number, 2);
  });
});

test("previousBodyForRun", async (t) => {
  const r = run({ createdAt: "2026-12-04T10:05:05Z" });
  const edit = (diff, editedAt) => ({ diff, editedAt, deletedAt: null });
  const history = [
    edit("Closes #1", "2026-12-04T09:00:00Z"),
    edit("Closes #2", "2026-12-04T10:05:00Z"),
  ];
  await t.test("the body before the edit that started the run", () => {
    assert.deepEqual(previousBodyForRun(history, "Closes #2", r), { previous: "Closes #1" });
  });
  await t.test("order of the history does not matter", () => {
    assert.deepEqual(previousBodyForRun([...history].reverse(), "Closes #2", r), { previous: "Closes #1" });
  });
  await t.test("CRLF in the live body still matches", () => {
    const crlf = [edit("a\r\nb", "2026-12-04T09:00:00Z"), edit("c\r\nd", "2026-12-04T10:05:00Z")];
    assert.deepEqual(previousBodyForRun(crlf, "c\nd", r), { previous: "a\r\nb" });
  });
  await t.test("a later quick edit: each run compares its own edit", () => {
    const three = [...history, edit("Closes #3", "2026-12-04T10:05:40Z")];
    assert.deepEqual(previousBodyForRun(three, "Closes #3", r), { previous: "Closes #1" });
    const r2 = run({ createdAt: "2026-12-04T10:05:41Z" });
    assert.deepEqual(previousBodyForRun(three, "Closes #3", r2), { previous: "Closes #2" });
  });
  await t.test("an old edit did not start this run (a push or title edit did)", () => {
    const later = run({ createdAt: "2026-12-04T11:00:00Z" });
    assert.match(previousBodyForRun(history, "Closes #2", later).reason, /did not start this run/);
  });
  await t.test("never edited", () => {
    assert.match(previousBodyForRun([], "x", r).reason, /not been edited/);
    assert.match(previousBodyForRun(undefined, "x", r).reason, /not been edited/);
  });
  await t.test("history whose newest entry is not the live body is not trusted", () => {
    assert.match(previousBodyForRun(history, "something else", r).reason, /not the current body/);
  });
  await t.test("deleted revisions are skipped", () => {
    const withDeleted = [history[0], { diff: null, editedAt: "2026-12-04T09:30:00Z", deletedAt: "2026-12-04T09:31:00Z" }, history[1]];
    assert.deepEqual(previousBodyForRun(withDeleted, "Closes #2", r), { previous: "Closes #1" });
  });
});

function fakeGithub({ pulls = [], full = {}, listError = null, getError = null } = {}) {
  const calls = [];
  return {
    calls,
    paginate: async (fn, params) => {
      calls.push(["list", params]);
      if (listError) throw listError;
      return pulls;
    },
    rest: {
      pulls: {
        list: () => {},
        get: async ({ pull_number }) => {
          calls.push(["get", pull_number]);
          if (getError) throw getError;
          return { data: full[pull_number] ?? pulls.find((p) => p.number === pull_number) };
        },
      },
    },
  };
}

function fakeCore() {
  const out = {}, logs = [];
  return {
    out, logs,
    setOutput: (k, v) => (out[k] = v),
    info: (m) => logs.push(["info", m]),
    warning: (m) => logs.push(["warning", m]),
  };
}

const context = (wr) => ({ repo: { owner: "apache", repo: "texera" }, payload: { workflow_run: wr } });

test("resolvePullRequest", async (t) => {
  await t.test("publishes the outputs and the record for a just-opened PR", async () => {
    const github = fakeGithub({ pulls: [pull()] });
    const core = fakeCore();
    let written;
    const rec = await resolvePullRequest({ github, context: context(run()), core, writeFile: (p, d) => (written = d) });
    assert.equal(rec.pr.number, 42);
    assert.deepEqual(github.calls[0], ["list", { owner: "apache", repo: "texera", state: "all", head: "alice:fix/thing", per_page: 100 }]);
    assert.deepEqual(core.out, {
      number: "42", base_ref: "main", state: "open", merged: "false", draft: "false",
      author_type: "User", current_head: "true", open_event: "true", close_event: "false",
    });
    assert.deepEqual(JSON.parse(written), rec);
    assert.deepEqual(loadResolved({ readFile: () => written }), rec);
  });
  await t.test("a merge: close event only when the run came with the close", async () => {
    const closed = pull({ state: "closed", merged: true, createdAt: "2026-12-01T00:00:00Z", closedAt: "2026-12-04T10:00:20Z" });
    const core = fakeCore();
    await resolvePullRequest({ github: fakeGithub({ pulls: [closed] }), context: context(run()), core, writeFile: () => {} });
    assert.equal(core.out.close_event, "true");
    assert.equal(core.out.open_event, "false");
    assert.equal(core.out.merged, "true");
    const later = fakeCore();
    await resolvePullRequest({
      github: fakeGithub({ pulls: [closed] }),
      context: context(run({ createdAt: "2026-12-05T10:00:00Z" })),
      core: later,
      writeFile: () => {},
    });
    assert.equal(later.out.close_event, "false");
  });
  await t.test("a stale run is marked as not the current head", async () => {
    const core = fakeCore();
    await resolvePullRequest({ github: fakeGithub({ pulls: [pull({ sha: "new" })] }), context: context(run()), core, writeFile: () => {} });
    assert.equal(core.out.current_head, "false");
  });
  await t.test("a run that was not a pull_request does nothing", async () => {
    const github = fakeGithub({ pulls: [pull()] });
    const core = fakeCore();
    assert.equal(await resolvePullRequest({ github, context: context({ ...run(), event: "push" }), core }), null);
    assert.deepEqual(github.calls, []);
    assert.deepEqual(core.out, {});
  });
  await t.test("another fork's PR on a same-named branch does nothing", async () => {
    const core = fakeCore();
    assert.equal(await resolvePullRequest({ github: fakeGithub({ pulls: [pull({ repo: OTHER })] }), context: context(run()), core }), null);
    assert.deepEqual(core.out, {});
  });
  await t.test("a deleted fork does nothing and lists nothing", async () => {
    const github = fakeGithub({ pulls: [pull()] });
    const core = fakeCore();
    assert.equal(await resolvePullRequest({ github, context: context(run({ repo: null })), core }), null);
    assert.deepEqual(github.calls, []);
  });
  await t.test("API failures are warnings, not crashes", async () => {
    for (const gh of [fakeGithub({ listError: new Error("502") }), fakeGithub({ pulls: [pull()], getError: new Error("404") })]) {
      const core = fakeCore();
      assert.equal(await resolvePullRequest({ github: gh, context: context(run()), core }), null);
      assert.equal(core.logs.filter(([l]) => l === "warning").length, 1);
      assert.deepEqual(core.out, {});
    }
  });
  await t.test("a 65536-character body round-trips through the record", async () => {
    const body = "\u{1F600}".repeat(32768);
    let written;
    await resolvePullRequest({ github: fakeGithub({ pulls: [pull({ body })] }), context: context(run()), core: fakeCore(), writeFile: (p, d) => (written = d) });
    assert.equal(loadResolved({ readFile: () => written }).pr.body, body);
  });
});
