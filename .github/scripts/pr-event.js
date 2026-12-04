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

// Resolves the pull request behind a `workflow_run` of PR Event
// (.github/workflows/pr-event.yml) for the PR automation that consumes it.
//
// A `pull_request` run takes its workflow file from the PR, so a fork can make
// pr-event.yml upload anything. Nothing in the artifact is trusted beyond a
// hint: its PR number is used only if that PR's head is the fork and branch
// GitHub says the run came from, the PR itself is re-read from the API, and
// the action only decides which idempotent step runs. test_pr_event.sh
// unit-tests these functions.

"use strict";

const fs = require("fs");
const os = require("os");
const path = require("path");

const EVENT_PATH = "pr-event/pr-event.json";
const ACTIONS = new Set(["opened", "edited", "reopened", "synchronize", "closed"]);
// A PR body is at most 65536 characters; pr-event.yml escapes non-ASCII, so
// even one of astral-plane emoji (12 bytes each as a surrogate pair) fits.
const MAX_EVENT_BYTES = 1024 * 1024;
const CLOSE_EVENT_WINDOW_MS = 10 * 60 * 1000;
const CLOCK_SKEW_MS = 60 * 1000;

// Validates the artifact pr-event.yml wrote. Returns { number, action,
// bodyFrom } or { error }.
function parseRecordedEvent(raw) {
  if (typeof raw !== "string" || Buffer.byteLength(raw, "utf8") > MAX_EVENT_BYTES) {
    return { error: `not a string of at most ${MAX_EVENT_BYTES} bytes` };
  }
  let data;
  try {
    data = JSON.parse(raw);
  } catch (e) {
    return { error: `not JSON (${e.message})` };
  }
  if (data === null || typeof data !== "object" || Array.isArray(data)) {
    return { error: "not a JSON object" };
  }
  const { number, action } = data;
  if (!Number.isSafeInteger(number) || number <= 0) {
    return { error: `PR number ${JSON.stringify(number)} is not a positive integer` };
  }
  if (typeof action !== "string" || !ACTIONS.has(action)) {
    return { error: `action ${JSON.stringify(action)} is not one pr-event.yml records` };
  }
  const bodyFrom = typeof data.body_from === "string" ? data.body_from : undefined;
  return { number, action, bodyFrom };
}

// The head repository and branch come from GitHub, not the artifact, and a
// fork can only open a PR from a branch of its own, so a claimed number for
// someone else's PR fails here. The SHA is not compared: a push made while
// the run was queued moves the PR head without making it a different PR.
function matchesRun(pr, run) {
  const prRepo = pr.head?.repo?.full_name;
  const runRepo = run.head_repository?.full_name;
  return Boolean(prRepo) && prRepo === runRepo && pr.head.ref === run.head_branch;
}

// The PR author can re-run PR Event on a closed PR (an edit does it) and
// record that as `closed`. GitHub creates the run as the event happens, so a
// genuine close is one whose run was created within minutes of closed_at.
function isCloseEvent(pr, run) {
  if (pr.state !== "closed" || !pr.closed_at) return false;
  const lag = Date.parse(run.created_at) - Date.parse(pr.closed_at);
  return lag >= -CLOCK_SKEW_MS && lag <= CLOSE_EVENT_WINDOW_MS;
}

// Where resolvePrEvent leaves the event for the job's later steps. Not an env
// var or step output: the PR body and the previous body can each be 65536
// characters, past the 128 KiB Linux allows a single environment variable.
function resolvedEventPath() {
  return path.join(process.env.RUNNER_TEMP || os.tmpdir(), "pr-event-resolved.json");
}

// Reads the downloaded artifact, writes { action, pr, bodyFrom, closeEvent }
// for loadResolvedEvent, and publishes the step outputs the consumer
// workflows gate on: number, action, base_ref, state, merged, author_type and
// close_event. Returns that event, or null after publishing nothing when
// there is no PR to act on.
async function resolvePrEvent({
  github,
  context,
  core,
  readFile = (p) => fs.readFileSync(p, "utf8"),
  writeFile = (p, data) => fs.writeFileSync(p, data),
}) {
  const run = context.payload.workflow_run;
  let raw;
  try {
    raw = readFile(EVENT_PATH);
  } catch (e) {
    core.info(`Run ${run.id} recorded no PR event (${e.code || e.message}); nothing to do.`);
    return null;
  }
  const recorded = parseRecordedEvent(raw);
  if (recorded.error) {
    core.warning(`Ignoring the PR event recorded by run ${run.id}: ${recorded.error}.`);
    return null;
  }

  const { owner, repo } = context.repo;
  let pr;
  try {
    ({ data: pr } = await github.rest.pulls.get({ owner, repo, pull_number: recorded.number }));
  } catch (e) {
    core.warning(`Looking up PR #${recorded.number} failed: ${e.message}`);
    return null;
  }
  if (!matchesRun(pr, run)) {
    core.warning(
      `Run ${run.id} came from ${run.head_repository?.full_name}:${run.head_branch}, but PR ` +
        `#${pr.number} is from ${pr.head?.repo?.full_name}:${pr.head?.ref}; ignoring it.`,
    );
    return null;
  }

  const closeEvent = recorded.action === "closed" && isCloseEvent(pr, run);
  const event = { action: recorded.action, pr, bodyFrom: recorded.bodyFrom, closeEvent };
  core.info(`Run ${run.id}: ${recorded.action} on PR #${pr.number} (${pr.state}).`);
  writeFile(resolvedEventPath(), JSON.stringify(event));
  core.setOutput("number", String(pr.number));
  core.setOutput("action", recorded.action);
  core.setOutput("base_ref", pr.base.ref);
  core.setOutput("state", pr.state);
  core.setOutput("merged", String(Boolean(pr.merged)));
  core.setOutput("author_type", pr.user?.type ?? "");
  core.setOutput("close_event", String(closeEvent));
  return event;
}

// The event resolvePrEvent resolved earlier in the same job.
function loadResolvedEvent({ readFile = (p) => fs.readFileSync(p, "utf8") } = {}) {
  return JSON.parse(readFile(resolvedEventPath()));
}

module.exports = {
  EVENT_PATH,
  MAX_EVENT_BYTES,
  CLOSE_EVENT_WINDOW_MS,
  parseRecordedEvent,
  matchesRun,
  isCloseEvent,
  resolvePrEvent,
  loadResolvedEvent,
};
