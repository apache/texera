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

// Picks the build stacks a change needs from the files it changes.
//
// The path rules stay in .github/labeler.yml, which Pull Request Labeler also
// applies, so the labels a PR shows and the stacks it builds come from one
// file. Precheck matches the diff against those rules itself instead of
// waiting for the labeler to apply them, then adds the labels already on the
// PR, so a label added by hand still asks for its stacks.
//
// labeler.yml is parsed here, not with a YAML library, because
// actions/github-script bundles none. The parser accepts only the shapes the
// file uses and throws on anything else; precheck then builds every stack.
// test_ci_stacks.sh checks that the real file parses.

"use strict";

// Label -> the stacks it requires. The run set is the union across labels.
// Labels not listed here (docs, dependencies, feature, fix, refactor,
// release/*) contribute no stacks. `dependencies` is intentionally a no-op:
// every dependency manifest the labeler matches lives under a component
// directory and is already covered by that component's label, including
// pyright-language-service/package.json.
//
// `platform-integration` mirrors `amber-integration`: it fires only the
// integration stack. No labeler rule applies it yet, because platform has no
// integration specs (#6047); it is applied by hand until then.
//
// amber-integration runs the Scala tests tagged
// @org.apache.texera.amber.tags.IntegrationTest (end-to-end specs that spawn
// Python UDF workers). The labeler attaches `pyamber` to any *.py change under
// amber/, so `engine` does not need to fire the pyamber stack itself, and
// `amber-integration` catches integration-spec edits so a test-only change does
// not run the full Scala-only amber stack.
//
// `workflow-to-python` is the Workflow-to-Python verification, which runs
// inside the workflow-compiling-service leg of platform-integration, so every
// label that fires it also fires platform-integration. It compares an operator
// run on the platform with its exported Python script, so it fires on a change
// that can move either result: operators and core types (`common`), amber's
// Python runtime and its Python dependencies (`pyamber`), and the translator,
// the verification framework and the protobuf the runtime imports
// (`workflow-to-python`).
const STACKS = [
  "frontend",
  "frontend-react",
  "amber",
  "amber-integration",
  "platform",
  "platform-integration",
  "workflow-to-python",
  "pyamber",
  "agent-service",
  "infra",
  "pyright-language-service",
];

const LABEL_STACKS = {
  frontend: ["frontend"],
  "frontend-react": ["frontend-react"],
  pyamber: ["amber-integration", "pyamber", "platform-integration", "workflow-to-python"],
  engine: ["amber", "amber-integration"],
  "amber-integration": ["amber-integration"],
  platform: ["platform", "platform-integration"],
  "platform-integration": ["platform-integration"],
  "workflow-to-python": ["platform-integration", "workflow-to-python"],
  "agent-service": ["agent-service"],
  "pyright-language-service": ["pyright-language-service"],
  common: ["amber", "amber-integration", "platform", "platform-integration", "workflow-to-python"],
  "ddl-change": ["amber", "amber-integration", "platform", "platform-integration"],
  infra: ["infra"],
  ci: STACKS,
};

// Same matching as actions/labeler, which uses minimatch with `dot: true`:
// `*` and `?` stay within one path segment, a `**` segment spans any number of
// segments, including none, and dotfiles match. Braces, character classes,
// negation and extglobs never appear in labeler.yml, so they are refused rather
// than half-supported.
function globToRegExp(glob) {
  if (typeof glob !== "string" || glob === "") {
    throw new Error(`glob ${JSON.stringify(glob)} is not a non-empty string`);
  }
  if (/[[\]{}!()+@\\]/.test(glob)) {
    throw new Error(`glob ${JSON.stringify(glob)} uses syntax this matcher does not support`);
  }
  const escape = (s) => s.replace(/[.^$|]/g, "\\$&");
  const parts = glob.split("/");
  let re = "";
  parts.forEach((part, i) => {
    const last = i === parts.length - 1;
    if (part === "**") {
      // `a/**` matches everything under a/; `a/**/b` also matches `a/b`.
      re += last ? ".*" : "(?:[^/]+/)*";
      return;
    }
    if (part.includes("**")) {
      throw new Error(`glob ${JSON.stringify(glob)} has ** inside a path segment`);
    }
    re += part
      .split("")
      .map((c) => (c === "*" ? "[^/]*" : c === "?" ? "[^/]" : escape(c)))
      .join("");
    if (!last) re += "/";
  });
  return new RegExp(`^${re}$`);
}

// Parses .github/labeler.yml into { label: [RegExp, ...] }, keeping only the
// `changed-files` / `any-glob-to-any-file` rules. A label whose rules are all
// of another kind (head-branch) maps to an empty list.
function parseLabelerConfig(text) {
  const config = {};
  let label = null;
  let ruleIndent = -1; // indent of the `- rule:` items under the current label
  let rule = null; // the current rule's name
  let matcherIndent = -1; // indent of `- any-glob-to-any-file:`, once seen
  text.split(/\r?\n/).forEach((raw, n) => {
    const fail = (why) => {
      throw new Error(`labeler.yml line ${n + 1}: ${why}: ${JSON.stringify(raw)}`);
    };
    // Comments: a whole-line comment, or ` #` after a value. No glob or label
    // in the file contains a `#`.
    const line = /^\s*#/.test(raw) ? "" : raw.replace(/\s+#.*$/, "");
    if (line.trim() === "") return;
    const indent = line.length - line.trimStart().length;
    const body = line.trim();

    if (indent === 0) {
      const m = body.match(/^(['"]?)([A-Za-z0-9_./-]+)\1:$/);
      if (!m) fail("expected a label key");
      label = m[2];
      if (Object.hasOwn(config, label)) fail(`label ${label} appears twice`);
      config[label] = [];
      ruleIndent = -1;
      rule = null;
      return;
    }
    if (label === null) fail("indented line before any label");
    if (ruleIndent === -1) ruleIndent = indent;

    if (indent === ruleIndent) {
      const m = body.match(/^-\s+([a-z-]+):(.*)$/);
      if (!m) fail("expected a `- rule:` item");
      rule = m[1];
      matcherIndent = -1;
      if (rule === "changed-files") {
        if (m[2].trim() !== "") fail("changed-files takes a list of matchers");
      } else if (rule !== "head-branch" && rule !== "base-branch") {
        fail(`unsupported rule ${rule}`);
      }
      return;
    }
    if (indent < ruleIndent) fail("line outdented past the rule list");

    if (rule !== "changed-files") {
      // A head-branch / base-branch pattern list item: no stacks.
      if (!/^-\s+\S/.test(body)) fail(`unexpected line under ${rule}`);
      return;
    }
    const matcher = body.match(/^-\s+([a-z-]+):$/);
    if (matcher) {
      if (matcher[1] !== "any-glob-to-any-file") fail(`unsupported matcher ${matcher[1]}`);
      matcherIndent = indent;
      return;
    }
    if (matcherIndent === -1 || indent <= matcherIndent) fail("glob outside any-glob-to-any-file");
    const item = body.match(/^-\s+'([^']+)'$/) || body.match(/^-\s+"([^"]+)"$/) ||
      body.match(/^-\s+([^'"\s]+)$/);
    if (!item) fail("expected a glob list item");
    try {
      config[label].push(globToRegExp(item[1]));
    } catch (e) {
      fail(e.message);
    }
  });
  if (Object.keys(config).length === 0) throw new Error("labeler.yml defines no labels");
  return config;
}

// The labels labeler.yml gives a change to `files`.
function labelsForFiles(config, files) {
  return Object.keys(config).filter((label) =>
    config[label].some((re) => files.some((f) => re.test(f))),
  );
}

function stacksForLabels(labels) {
  const stacks = new Set();
  for (const label of labels) {
    for (const stack of LABEL_STACKS[label] || []) stacks.add(stack);
  }
  return stacks;
}

module.exports = {
  STACKS,
  LABEL_STACKS,
  globToRegExp,
  parseLabelerConfig,
  labelsForFiles,
  stacksForLabels,
};
