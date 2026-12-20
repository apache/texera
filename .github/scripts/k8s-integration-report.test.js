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

// Unit tests for k8s-integration-report.js, run by
// test_k8s_integration_report.sh. A fake GitHub holds the issues, so each case
// checks what a run leaves behind rather than which calls it made.

"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { FAILING, NOT_RUN, TEST_JOB, findBaseline, report } = require("./k8s-integration-report.js");

const GOOD = "a".repeat(40);
const BAD = "b".repeat(40);
const HEAD = "c".repeat(40);

function commit(sha, message, login = "alice", type = "User") {
  return { sha, commit: { message }, author: login && { login, type } };
}

function setup({ issues = [], runs = [], commits = [] } = {}) {
  const listJobsForWorkflowRun = Symbol("listJobsForWorkflowRun");
  const github = {
    paginate: async (endpoint, { run_id }) => {
      assert.equal(endpoint, listJobsForWorkflowRun);
      return runs.find((run) => run.id === run_id).jobs;
    },
    rest: {
      actions: {
        listWorkflowRuns: async () => ({ data: { workflow_runs: runs } }),
        listJobsForWorkflowRun,
      },
      repos: {
        compareCommitsWithBasehead: async ({ basehead }) => {
          assert.equal(basehead, `${GOOD}...${BAD}`);
          return { data: { commits } };
        },
      },
      issues: {
        listForRepo: async ({ labels, state }) => ({
          data: issues.filter((issue) => issue.state === state && issue.labels.includes(labels)),
        }),
        create: async ({ title, body, labels }) => {
          const issue = { number: issues.length + 1, state: "open", title, body, labels, comments: [] };
          issues.push(issue);
          return { data: issue };
        },
        createComment: async ({ issue_number, body }) => {
          issues.find((issue) => issue.number === issue_number).comments.push(body);
        },
        update: async ({ issue_number, state }) => {
          issues.find((issue) => issue.number === issue_number).state = state;
        },
      },
    },
  };
  const log = { info() {}, warning() {} };
  return { issues, ctx: { github, owner: "apache", repo: "texera", sha: HEAD, runUrl: "https://run", log } };
}

function openIssue(kind, number = 1) {
  return { number, state: "open", labels: [kind.label], comments: [] };
}

function nightly(id, sha, conclusion, extraJobs = []) {
  return { id, head_sha: sha, jobs: [{ name: TEST_JOB, conclusion }, ...extraJobs] };
}

const verified = { status: "verified", good: GOOD, bad: BAD };

test("findBaseline", async (t) => {
  await t.test("returns the newest nightly commit whose test passed", async () => {
    const runs = [
      nightly(5, HEAD, "failure"),
      nightly(4, "d".repeat(40), "skipped"),
      // The run failed as a whole, but not because of the test.
      nightly(3, GOOD, "success", [{ name: "build-arm64 (file-service)", conclusion: "failure" }]),
      nightly(2, "e".repeat(40), "success"),
    ];
    assert.equal(await findBaseline(setup({ runs }).ctx), GOOD);
  });

  await t.test("returns nothing when no run passed", async () => {
    assert.equal(await findBaseline(setup({ runs: [nightly(1, HEAD, "failure")] }).ctx), "");
  });

  await t.test("does not bisect a failure that is already tracked", async () => {
    const runs = [nightly(1, GOOD, "success")];
    assert.equal(await findBaseline(setup({ runs, issues: [openIssue(FAILING)] }).ctx), "");
  });

  await t.test("bisects although an earlier night could not run", async () => {
    const runs = [nightly(1, GOOD, "success")];
    assert.equal(await findBaseline(setup({ runs, issues: [openIssue(NOT_RUN)] }).ctx), GOOD);
  });
});

test("report on a failing test", async (t) => {
  async function bodyFor(bisect, commits) {
    const { ctx, issues } = setup({ commits });
    await report(ctx, { outcome: "failure", bisect });
    assert.equal(issues.length, 1);
    assert.equal(issues[0].title, FAILING.title);
    return issues[0].body;
  }
  const mentions = (body) => body.match(/@[a-z]+/g) ?? [];

  await t.test("mentions the author of the breaking commit, and only them", async () => {
    const body = await bodyFor(verified, [commit(BAD, "chore: bump @types/node (#12)\n\nThanks @bob")]);
    assert.match(body, new RegExp(`Broken by\\*\\* ${BAD}`));
    assert.deepEqual(mentions(body), ["@alice"]);
    assert.match(body, new RegExp(`git checkout ${BAD}`));
  });

  await t.test("mentions nobody for a bot's commit or an unknown author", async () => {
    assert.deepEqual(mentions(await bodyFor(verified, [commit(BAD, "x", "renovate", "Bot")])), []);
    assert.deepEqual(mentions(await bodyFor(verified, [commit(BAD, "x", null)])), []);
  });

  await t.test("lists the suspects without blaming one when several are left", async () => {
    const body = await bodyFor(verified, [commit("d".repeat(40), "one"), commit(BAD, "two")]);
    assert.match(body, /one of these:\n\n- d{40} one\n- b{40} two\n/);
    assert.deepEqual(mentions(body), []);
  });

  await t.test("does not blame the only suspect of an unverified range", async () => {
    const body = await bodyFor({ ...verified, status: "unverified" }, [commit(BAD, "one")]);
    assert.doesNotMatch(body, /Broken by/);
    assert.deepEqual(mentions(body), []);
  });

  await t.test("blames no commit when the bisect cleared them all or did not run", async () => {
    assert.match(await bodyFor({ ...verified, status: "baseline-failed" }), /No commit is to blame/);
    assert.match(await bodyFor({ ...verified, status: "not-reproduced" }), /rebuilt from the same commit pass/);
    const body = await bodyFor({ status: "", good: "", bad: "" });
    assert.match(body, /was not bisected/);
    assert.match(body, new RegExp(`git checkout ${HEAD}`));
  });

  await t.test("stays quiet while the issue is open", async () => {
    const { ctx, issues } = setup({ issues: [openIssue(FAILING)] });
    await report(ctx, { outcome: "failure", bisect: { status: "" } });
    assert.equal(issues.length, 1);
    assert.deepEqual(issues[0].comments, []);
  });
});

test("report on a passing test closes both issues", async () => {
  const { ctx, issues } = setup({ issues: [openIssue(FAILING, 1), openIssue(NOT_RUN, 2)] });
  await report(ctx, { outcome: "success", bisect: {} });
  assert.deepEqual(issues.map((issue) => [issue.state, issue.comments.length]), [["closed", 1], ["closed", 1]]);
});

test("report on a test that did not run", async (t) => {
  await t.test("files its own issue and leaves the failure's open", async () => {
    const { ctx, issues } = setup({ issues: [openIssue(FAILING)] });
    await report(ctx, { outcome: "", bisect: {} });
    assert.deepEqual(issues.map((issue) => issue.state), ["open", "open"]);
    assert.equal(issues[1].title, NOT_RUN.title);
  });

  await t.test("the next failing night replaces it with the failure's", async () => {
    const { ctx, issues } = setup({ issues: [openIssue(NOT_RUN)], commits: [commit(BAD, "x")] });
    await report(ctx, { outcome: "failure", bisect: verified });
    assert.deepEqual(issues.map((issue) => issue.state), ["closed", "open"]);
    assert.equal(issues[1].title, FAILING.title);
  });
});
