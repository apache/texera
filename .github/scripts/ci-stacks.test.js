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

// Unit tests for ci-stacks.js, run by test_ci_stacks.sh. They check the real
// .github/labeler.yml parses, so a rule this parser does not understand fails
// here rather than silently building every stack on each PR.

"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("fs");
const path = require("path");
const {
  STACKS,
  LABEL_STACKS,
  globToRegExp,
  parseLabelerConfig,
  labelsForFiles,
  stacksForLabels,
} = require("./ci-stacks.js");

const LABELER = path.join(__dirname, "..", "labeler.yml");

test("globToRegExp", async (t) => {
  const cases = [
    ["frontend/**", "frontend/src/app.ts", true],
    ["frontend/**", "frontend", false],
    ["frontend/**", "frontend-react/x.ts", false],
    ["**/*.md", "README.md", true],
    ["**/*.md", "a/b/c/NOTES.md", true],
    ["**/*.md", "a/.github/x.md", true],
    ["**/*.md", "a/b.mdx", false],
    ["amber/**/*.py", "amber/x.py", true],
    ["amber/**/*.py", "amber/src/main/python/a/b.py", true],
    ["amber/**/*.py", "amberx/a.py", false],
    ["amber/**/*requirements*.txt", "amber/requirements-dev.txt", true],
    ["build.sbt", "build.sbt", true],
    ["build.sbt", "amber/build.sbt", false],
    [".asf.yaml", ".asf.yaml", true],
    [".asf.yaml", "xasf.yaml", false],
    ["a?c", "abc", true],
    ["a?c", "a/c", false],
    ["*.sql", "dir/x.sql", false],
  ];
  for (const [glob, file, want] of cases) {
    await t.test(`${glob} vs ${file}`, () => assert.equal(globToRegExp(glob).test(file), want));
  }
  await t.test("refuses syntax it does not implement", () => {
    for (const g of ["{a,b}/**", "[ab]/x", "!x/**", "a/**b", "+(a)", ""]) {
      assert.throws(() => globToRegExp(g), undefined, g);
    }
  });
});

test("parseLabelerConfig", async (t) => {
  await t.test("parses the real labeler.yml, with globs for every stack label", () => {
    const config = parseLabelerConfig(fs.readFileSync(LABELER, "utf8"));
    for (const label of Object.keys(LABEL_STACKS)) {
      if (label === "platform-integration") continue; // applied by hand (#6047)
      assert.ok(config[label]?.length > 0, `labeler.yml has no file rule for ${label}`);
    }
    assert.deepEqual(config.fix, []);
  });
  await t.test("comments, quotes and branch rules", () => {
    const config = parseLabelerConfig(`
# leading comment
"quoted":
  # a comment inside
  - changed-files:
      - any-glob-to-any-file:
          - 'a/**'   # trailing
          - "b/*.txt"
          - c.md
fix:
  - head-branch: '^fix'
feature:
  - head-branch:
      - '^feat'
`);
    assert.deepEqual(Object.keys(config), ["quoted", "fix", "feature"]);
    assert.deepEqual(labelsForFiles(config, ["b/x.txt"]), ["quoted"]);
    assert.deepEqual(labelsForFiles(config, ["c.md"]), ["quoted"]);
    assert.deepEqual(labelsForFiles(config, ["d"]), []);
  });
  await t.test("refuses what it does not understand", () => {
    const bad = {
      "all-globs matcher": "x:\n  - changed-files:\n      - all-globs-to-all-files:\n          - 'a'\n",
      "unknown rule": "x:\n  - author: bob\n",
      "duplicate label": "x:\n  - head-branch: a\ny:\n  - head-branch: b\nx:\n  - head-branch: c\n",
      "glob with braces": "x:\n  - changed-files:\n      - any-glob-to-any-file:\n          - '{a,b}'\n",
      "glob without a matcher": "x:\n  - changed-files:\n          - 'a'\n",
      "indent before label": "  - changed-files:\n",
      "empty": "# nothing\n",
    };
    for (const [why, text] of Object.entries(bad)) assert.throws(() => parseLabelerConfig(text), undefined, why);
  });
});

test("stacks for a change", async (t) => {
  const config = parseLabelerConfig(fs.readFileSync(LABELER, "utf8"));
  const stacks = (files, labels = []) =>
    [...stacksForLabels([...labelsForFiles(config, files), ...labels])].sort();
  await t.test("a frontend change builds the frontend", () => {
    assert.deepEqual(stacks(["frontend/src/app/app.component.ts"]), ["frontend"]);
  });
  await t.test("docs only builds nothing", () => {
    assert.deepEqual(stacks(["docs/guide.md", "README.md"]), []);
  });
  await t.test("a python change in amber runs the python stacks", () => {
    assert.deepEqual(stacks(["amber/src/main/python/core/x.py"]),
      ["amber-integration", "platform-integration", "pyamber", "workflow-to-python"]);
  });
  await t.test("a CI change builds everything", () => {
    assert.deepEqual(stacks([".github/workflows/build.yml"]), [...STACKS].sort());
  });
  await t.test("a label added by hand adds its stacks", () => {
    assert.deepEqual(stacks(["docs/x.md"], ["frontend"]), ["frontend"]);
  });
  await t.test("release and type labels add nothing", () => {
    assert.deepEqual(stacks([], ["release/v1.3", "fix", "no-backport-needed"]), []);
  });
});
