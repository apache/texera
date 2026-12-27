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

// Unit tests for pr-event.js, run by test_pr_event.sh. The recorded event is
// what a fork can write into the PR Event artifact, so most cases feed it
// something a well-behaved pr-event.yml would never produce.

"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  MAX_EVENT_BYTES,
  CLOSE_EVENT_WINDOW_MS,
  parseRecordedEvent,
  matchesRun,
  isCloseEvent,
  resolvePrEvent,
  loadResolvedEvent,
} = require("./pr-event.js");

const FORK = "alice/texera";

function run({ repo = FORK, branch = "fix/thing", createdAt = "2026-12-04T10:00:30Z" } = {}) {
  return {
    id: 77,
    event: "pull_request",
    head_sha: "abc123",
    head_branch: branch,
    head_repository: repo === null ? null : { full_name: repo },
    created_at: createdAt,
  };
}

function pull({
  number = 42,
  repo = FORK,
  branch = "fix/thing",
  state = "open",
  merged = false,
  closedAt = null,
  userType = "User",
} = {}) {
  return {
    number,
    state,
    merged,
    closed_at: closedAt,
    user: { login: "alice", type: userType },
    base: { ref: "main" },
    head: { ref: branch, sha: "abc123", repo: repo === null ? null : { full_name: repo } },
  };
}

test("parseRecordedEvent", async (t) => {
  await t.test("accepts what pr-event.yml records", () => {
    assert.deepEqual(parseRecordedEvent('{"number": 42, "action": "edited", "body_from": "old"}'), {
      number: 42,
      action: "edited",
      bodyFrom: "old",
    });
    assert.deepEqual(parseRecordedEvent('{"number": 7, "action": "synchronize"}'), {
      number: 7,
      action: "synchronize",
      bodyFrom: undefined,
    });
  });

  await t.test("an empty previous body is still a previous body", () => {
    assert.equal(parseRecordedEvent('{"number": 1, "action": "edited", "body_from": ""}').bodyFrom, "");
  });

  for (const [name, raw] of [
    ["not JSON", "{number: 42"],
    ["empty", ""],
    ["null", "null"],
    ["an array", "[42, \"opened\"]"],
    ["a bare number", "42"],
  ]) {
    await t.test(`rejects ${name}`, () => {
      assert.ok(parseRecordedEvent(raw).error);
    });
  }

  for (const [name, number] of [
    ["a string number", '"42"'],
    ["zero", "0"],
    ["a negative number", "-3"],
    ["a fraction", "4.5"],
    ["an unsafe integer", "9007199254740993"],
    ["a missing number", null],
  ]) {
    await t.test(`rejects ${name}`, () => {
      const fields = number === null ? '"action": "opened"' : `"number": ${number}, "action": "opened"`;
      assert.ok(parseRecordedEvent(`{${fields}}`).error);
    });
  }

  for (const action of ["labeled", "OPENED", "", "__proto__", "constructor", 1, null]) {
    await t.test(`rejects the action ${JSON.stringify(action)}`, () => {
      assert.ok(parseRecordedEvent(JSON.stringify({ number: 1, action })).error);
    });
  }

  await t.test("drops a body_from that is not a string", () => {
    assert.equal(parseRecordedEvent('{"number": 1, "action": "edited", "body_from": {"x": 1}}').bodyFrom, undefined);
  });

  await t.test("rejects a record over the size cap, accepts one at it", () => {
    const pad = (n) => JSON.stringify({ number: 1, action: "edited", body_from: "x".repeat(n) });
    const overhead = pad(0).length;
    assert.ok(parseRecordedEvent(pad(MAX_EVENT_BYTES - overhead + 1)).error);
    assert.equal(parseRecordedEvent(pad(MAX_EVENT_BYTES - overhead)).number, 1);
  });

  await t.test("accepts the largest body GitHub allows, as pr-event.yml escapes it", () => {
    const body = "\u{1F600}".repeat(65536);
    const escaped = body.replace(/[\ud800-\udfff]/g, (c) => `\\u${c.charCodeAt(0).toString(16)}`);
    const raw = `{"number": 1, "action": "edited", "body_from": "${escaped}"}`;
    assert.equal(parseRecordedEvent(raw).bodyFrom, body);
  });

  await t.test("measures the cap in bytes, not UTF-16 units", () => {
    const overhead = JSON.stringify({ number: 1, action: "edited", body_from: "" }).length;
    const raw = JSON.stringify({ number: 1, action: "edited", body_from: "é".repeat(MAX_EVENT_BYTES - overhead) });
    assert.equal(raw.length, MAX_EVENT_BYTES);
    assert.ok(parseRecordedEvent(raw).error);
  });
});

test("matchesRun", async (t) => {
  await t.test("matches the PR whose head the run came from", () => {
    assert.equal(matchesRun(pull(), run()), true);
  });

  await t.test("still matches after a newer push moved the head", () => {
    const pr = pull();
    pr.head.sha = "def456";
    assert.equal(matchesRun(pr, run()), true);
  });

  await t.test("refuses another fork's PR claimed by number", () => {
    assert.equal(matchesRun(pull({ repo: "mallory/texera" }), run()), false);
  });

  await t.test("refuses another branch of the same fork", () => {
    assert.equal(matchesRun(pull({ branch: "other" }), run()), false);
  });

  await t.test("refuses when either head repository is gone", () => {
    assert.equal(matchesRun(pull({ repo: null }), run()), false);
    assert.equal(matchesRun(pull(), run({ repo: null })), false);
    assert.equal(matchesRun(pull({ repo: null }), run({ repo: null })), false);
  });
});

test("isCloseEvent", async (t) => {
  const closed = (closedAt) => pull({ state: "closed", merged: true, closedAt });

  await t.test("a run created as the PR closed is the close", () => {
    assert.equal(isCloseEvent(closed("2026-12-04T10:00:00Z"), run()), true);
  });

  await t.test("a run created just before closed_at is within clock skew", () => {
    assert.equal(isCloseEvent(closed("2026-12-04T10:01:00Z"), run()), true);
  });

  await t.test("an edit to a long-closed PR recorded as `closed` is not the close", () => {
    assert.equal(isCloseEvent(closed("2026-11-01T00:00:00Z"), run()), false);
  });

  await t.test("the window boundary", () => {
    const at = (ms) => new Date(Date.parse("2026-12-04T10:00:30Z") - ms).toISOString();
    assert.equal(isCloseEvent(closed(at(CLOSE_EVENT_WINDOW_MS)), run()), true);
    assert.equal(isCloseEvent(closed(at(CLOSE_EVENT_WINDOW_MS + 1000)), run()), false);
  });

  await t.test("a close that happened well after the run is a later close", () => {
    assert.equal(isCloseEvent(closed("2026-12-04T10:30:00Z"), run()), false);
  });

  await t.test("an open PR, or one without closed_at, never is", () => {
    assert.equal(isCloseEvent(pull(), run()), false);
    assert.equal(isCloseEvent(pull({ state: "closed" }), run()), false);
  });
});

test("resolvePrEvent", async (t) => {
  function harness({ raw, pr = pull(), lookupError = null, workflowRun = run() } = {}) {
    const outputs = {};
    const logs = { info: [], warning: [] };
    const calls = [];
    const github = {
      rest: {
        pulls: {
          get: async (args) => {
            calls.push(args);
            if (lookupError) throw lookupError;
            return { data: pr };
          },
        },
      },
    };
    const core = {
      setOutput: (k, v) => {
        outputs[k] = v;
      },
      info: (m) => logs.info.push(m),
      warning: (m) => logs.warning.push(m),
    };
    const context = { repo: { owner: "apache", repo: "texera" }, payload: { workflow_run: workflowRun } };
    const readFile = () => {
      if (raw === undefined) {
        const e = new Error("no such file");
        e.code = "ENOENT";
        throw e;
      }
      return raw;
    };
    const written = {};
    const writeFile = (p, data) => {
      written[p] = data;
    };
    return { args: { github, context, core, readFile, writeFile }, outputs, logs, calls, written };
  }

  await t.test("publishes the live PR, not anything from the artifact", async () => {
    const h = harness({
      raw: '{"number": 42, "action": "edited", "body_from": "Closes #1"}',
      pr: { ...pull(), title: "fix: live title", labels: [{ name: "frontend" }] },
    });
    const event = await resolvePrEvent(h.args);
    assert.deepEqual(h.calls, [{ owner: "apache", repo: "texera", pull_number: 42 }]);
    assert.equal(event.pr.title, "fix: live title");
    assert.equal(event.bodyFrom, "Closes #1");
    assert.equal(h.outputs.number, "42");
    assert.equal(h.outputs.action, "edited");
    assert.equal(h.outputs.base_ref, "main");
    assert.equal(h.outputs.state, "open");
    assert.equal(h.outputs.merged, "false");
    assert.equal(h.outputs.author_type, "User");
    assert.equal(h.outputs.close_event, "false");
    assert.equal(h.outputs.event, undefined);
    const files = Object.keys(h.written);
    assert.equal(files.length, 1);
    assert.deepEqual(JSON.parse(h.written[files[0]]), event);
    assert.deepEqual(loadResolvedEvent({ readFile: (p) => h.written[p] }), event);
  });

  await t.test("hands later steps a body too large for an environment variable", async () => {
    const body = "界".repeat(65536);
    const h = harness({ raw: JSON.stringify({ number: 42, action: "edited", body_from: body }), pr: { ...pull(), body } });
    await resolvePrEvent(h.args);
    const loaded = loadResolvedEvent({ readFile: (p) => h.written[p] });
    assert.equal(loaded.pr.body, body);
    assert.equal(loaded.bodyFrom, body);
  });

  await t.test("a genuine merge is a close event", async () => {
    const h = harness({
      raw: '{"number": 42, "action": "closed"}',
      pr: pull({ state: "closed", merged: true, closedAt: "2026-12-04T10:00:10Z" }),
    });
    await resolvePrEvent(h.args);
    assert.equal(h.outputs.merged, "true");
    assert.equal(h.outputs.close_event, "true");
  });

  await t.test("`closed` on a PR the API says is open is not a close event", async () => {
    const h = harness({ raw: '{"number": 42, "action": "closed"}' });
    await resolvePrEvent(h.args);
    assert.equal(h.outputs.close_event, "false");
  });

  await t.test("a missing artifact publishes nothing and makes no API call", async () => {
    const h = harness({});
    assert.equal(await resolvePrEvent(h.args), null);
    assert.deepEqual(h.outputs, {});
    assert.deepEqual(h.written, {});
    assert.deepEqual(h.calls, []);
    assert.equal(h.logs.warning.length, 0);
  });

  await t.test("a malformed artifact warns, publishes nothing and makes no API call", async () => {
    const h = harness({ raw: '{"number": "42; rm -rf /", "action": "opened"}' });
    assert.equal(await resolvePrEvent(h.args), null);
    assert.deepEqual(h.outputs, {});
    assert.deepEqual(h.calls, []);
    assert.equal(h.logs.warning.length, 1);
  });

  await t.test("another fork's PR number is refused", async () => {
    const h = harness({ raw: '{"number": 42, "action": "opened"}', pr: pull({ repo: "bob/texera" }) });
    assert.equal(await resolvePrEvent(h.args), null);
    assert.deepEqual(h.outputs, {});
    assert.deepEqual(h.written, {});
    assert.equal(h.logs.warning.length, 1);
  });

  await t.test("a failed PR lookup warns and publishes nothing", async () => {
    const h = harness({ raw: '{"number": 9999999, "action": "opened"}', lookupError: new Error("Not Found") });
    assert.equal(await resolvePrEvent(h.args), null);
    assert.deepEqual(h.outputs, {});
    assert.equal(h.logs.warning.length, 1);
  });
});
