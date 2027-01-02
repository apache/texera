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

// Finds the pull request behind a `workflow_run` of PR Signal
// (.github/workflows/pr-signal.yml) for the PR automation that consumes it.
//
// PR Signal uploads nothing. The PR is found from the run's head repository
// and branch, which GitHub sets and a fork cannot choose for someone else's PR,
// and is then read from the API, so every consumer judges the PR as it is now.
// What happened (an open, a close, a body edit) is read from GitHub's own
// timestamps on the PR and the run, not from anything the run produced.
// test_pr_of_run.sh unit-tests these functions.

"use strict";

const fs = require("fs");
const os = require("os");
const path = require("path");

// How long after a PR opens, closes or has its body edited a run still counts
// as the one that event started. GitHub creates the run as the event happens;
// the window only has to cover its own delays.
const EVENT_WINDOW_MS = 10 * 60 * 1000;
const CLOCK_SKEW_MS = 60 * 1000;
const EDIT_ROUNDING_MS = 2 * 1000;

// Whether `at` (an ISO time) happened just before the run was created.
function startedRun(at, run) {
  if (!at) return false;
  const lag = Date.parse(run.created_at) - Date.parse(at);
  return lag >= -CLOCK_SKEW_MS && lag <= EVENT_WINDOW_MS;
}

// Picks the PR a run is for from the PRs open (or once open) on its head
// branch. A fork can only push to branches of its own repository, so matching
// the repository id rules out every other fork's PRs. Returns { pr } or
// { reason } when there is no single answer.
function pickPullRequest(pulls, run) {
  const repoId = run.head_repository?.id;
  if (!repoId) return { reason: "the run has no head repository (deleted fork?)" };
  const created = Date.parse(run.created_at);
  const candidates = pulls.filter(
    (p) =>
      p.head?.repo?.id === repoId &&
      p.head.ref === run.head_branch &&
      Date.parse(p.created_at) <= created + CLOCK_SKEW_MS,
  );
  if (candidates.length === 0) {
    return { reason: `no PR from ${run.head_repository.full_name}:${run.head_branch}` };
  }
  // A branch can have had several PRs (one closed, another opened later) or,
  // rarely, two open at once against different bases. The one whose head is
  // the commit the run was for is the right one; otherwise the open one, since
  // a push made while the run was queued moves the head without making it a
  // different PR.
  const byHead = candidates.filter((p) => p.head.sha === run.head_sha);
  const pool = byHead.length ? byHead : candidates.filter((p) => p.state === "open");
  // For a same-repository branch GitHub also names the PRs on the run.
  const named = new Set((run.pull_requests || []).map((p) => p.number));
  const narrowed = pool.length > 1 && named.size ? pool.filter((p) => named.has(p.number)) : pool;
  if (narrowed.length === 1) return { pr: narrowed[0] };
  if (narrowed.length === 0) {
    return { reason: `no open PR from ${run.head_repository.full_name}:${run.head_branch} at ${run.head_sha}` };
  }
  return {
    reason:
      `${narrowed.length} PRs from ${run.head_repository.full_name}:${run.head_branch} ` +
      `(${narrowed.map((p) => `#${p.number}`).join(", ")}) could be the one; not guessing`,
  };
}

// The body the PR had before the edit that started this run, from the PR's edit
// history (GraphQL `userContentEdits`, whose `diff` holds the whole body as of
// that edit). Returns { previous } or { reason } when this run did not start
// from a body edit or the history cannot be trusted to say.
//
// The edit that started the run is the latest one made by the time the run was
// created, so two quick edits each compare against their own predecessor while
// both read the current body. As a self-check, the newest entry must equal the
// live body; if GitHub ever stores something else there, nothing is removed.
function previousBodyForRun(edits, liveBody, run) {
  const normalize = (s) => (s ?? "").replace(/\r\n/g, "\n");
  const history = (edits || [])
    .filter((e) => e && e.editedAt && !e.deletedAt && typeof e.diff === "string")
    .sort((a, b) => Date.parse(a.editedAt) - Date.parse(b.editedAt));
  if (history.length < 2) return { reason: "the body has not been edited" };
  if (normalize(history[history.length - 1].diff) !== normalize(liveBody)) {
    return { reason: "the newest entry of the edit history is not the current body" };
  }
  // Both times come from GitHub's clock, so only rounding needs allowing for;
  // the full skew allowance would mistake a quick second edit for this one.
  const limit = Date.parse(run.created_at) + EDIT_ROUNDING_MS;
  let i = history.length - 1;
  while (i > 0 && Date.parse(history[i].editedAt) > limit) i--;
  if (i === 0) return { reason: "no body edit before this run" };
  if (!startedRun(history[i].editedAt, run)) return { reason: "the last body edit did not start this run" };
  return { previous: history[i - 1].diff };
}

// Where resolvePullRequest leaves the PR for the job's later steps. Not an env
// var or step output: a PR body can be 65536 characters, and a JSON-escaped one
// can pass the 128 KiB Linux allows a single environment variable.
function resolvedPath() {
  return path.join(process.env.RUNNER_TEMP || os.tmpdir(), "pr-of-run.json");
}

// Finds and reads the PR, writes { pr, openEvent, closeEvent } for
// loadResolved, and publishes the step outputs the consumer workflows gate on:
// number, base_ref, state, merged, draft, author_type, current_head,
// open_event and close_event. Returns that record, or null after publishing
// nothing when there is no PR to act on.
async function resolvePullRequest({ github, context, core, writeFile = fs.writeFileSync }) {
  const run = context.payload.workflow_run;
  if (run.event !== "pull_request") {
    core.info(`Run ${run.id} was started by ${run.event}, not a pull request; nothing to do.`);
    return null;
  }
  const { owner, repo } = context.repo;
  let found;
  try {
    const pulls = run.head_repository
      ? await github.paginate(github.rest.pulls.list, {
          owner,
          repo,
          state: "all",
          head: `${run.head_repository.owner.login}:${run.head_branch}`,
          per_page: 100,
        })
      : [];
    found = pickPullRequest(pulls, run);
  } catch (e) {
    core.warning(`Listing the PRs for run ${run.id} failed: ${e.message}`);
    return null;
  }
  if (!found.pr) {
    core.info(`Run ${run.id}: ${found.reason}; nothing to do.`);
    return null;
  }
  let pr;
  try {
    ({ data: pr } = await github.rest.pulls.get({ owner, repo, pull_number: found.pr.number }));
  } catch (e) {
    core.warning(`Reading PR #${found.pr.number} failed: ${e.message}`);
    return null;
  }

  const record = {
    pr,
    openEvent: startedRun(pr.created_at, run),
    closeEvent: pr.state === "closed" && startedRun(pr.closed_at, run),
  };
  core.info(
    `Run ${run.id} is for PR #${pr.number} (${pr.state}${pr.merged ? ", merged" : ""}); ` +
      `open event: ${record.openEvent}, close event: ${record.closeEvent}.`,
  );
  writeFile(resolvedPath(), JSON.stringify(record));
  core.setOutput("number", String(pr.number));
  core.setOutput("base_ref", pr.base.ref);
  core.setOutput("state", pr.state);
  core.setOutput("merged", String(Boolean(pr.merged)));
  core.setOutput("draft", String(Boolean(pr.draft)));
  core.setOutput("author_type", pr.user?.type ?? "");
  core.setOutput("current_head", String(pr.head.sha === run.head_sha));
  core.setOutput("open_event", String(record.openEvent));
  core.setOutput("close_event", String(record.closeEvent));
  return record;
}

// The record resolvePullRequest wrote earlier in the same job.
function loadResolved({ readFile = (p) => fs.readFileSync(p, "utf8") } = {}) {
  return JSON.parse(readFile(resolvedPath()));
}

module.exports = {
  EVENT_WINDOW_MS,
  CLOCK_SKEW_MS,
  startedRun,
  pickPullRequest,
  previousBodyForRun,
  resolvePullRequest,
  loadResolved,
};
