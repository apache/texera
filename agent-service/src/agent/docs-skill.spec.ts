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

// The pages of the texera-docs skill are links into the repository's docs folder, and its guide
// lists them by hand, each with its address on the published site. These tests hold the three
// together. The one who meets a failure here may have moved a page of the documentation and not know
// this service, so a failure says which file it is about and what to do.

import { describe, expect, test } from "bun:test";
import { lstatSync, readdirSync, readlinkSync } from "node:fs";
import { posix } from "node:path";
import { fileURLToPath } from "node:url";
import questions from "./docs-questions.json";
import { loadSkills } from "./skills";
import { TOOL_NAME_GET_OPERATOR_SCHEMA, TOOL_NAME_LIST_OPERATOR_TYPES } from "./tools/operator-tools";
import { TOOL_NAME_LOAD_SKILL } from "./tools/skill-tools";

const SKILLS_DIR = fileURLToPath(new URL("../../skills", import.meta.url));
const REFERENCES_DIR = `${SKILLS_DIR}/texera-docs/references`;

/** The same folder and the skill's guide, as their paths in the repository. */
const REFERENCES = "agent-service/skills/texera-docs/references";
const GUIDE = "agent-service/skills/texera-docs/SKILL.md";

/**
 * Where the site publishes a page. It forwards to the current release, so the address of a page that
 * was added since that release gives a 404 until a release that has the page is the current one.
 */
const SITE = "https://texera.apache.org/docs/latest/";

const warned: unknown[][] = [];
const skill = loadSkills(SKILLS_DIR, { warn: (...line: unknown[]) => void warned.push(line) }).find(
  candidate => candidate.name === "texera-docs"
)!;

/** What the references folder holds, each by its path as the guide writes it. */
const linked = readdirSync(REFERENCES_DIR)
  .sort()
  .map(entry => `references/${entry}`);

/** The guide's lines for a page: its path, its address, and a few words on what it covers. */
const listed = [...skill.body.matchAll(/^- `(references\/[^`]+)` \((\S+)\): \S/gm)].map(([, file, url]) => ({
  file,
  url,
}));

/** The path in the repository that a file of the folder is a link to, such as docs/overview.md. */
function targetOf(file: string): string {
  const name = posix.basename(file);
  if (!lstatSync(`${REFERENCES_DIR}/${name}`).isSymbolicLink()) {
    throw new Error(
      `${REFERENCES}/${name} is not a link. It has to be a link to the page under docs/, so that there is one ` +
        "copy of it. On Windows, git writes a link as a text file unless core.symlinks is true."
    );
  }
  return posix.join(REFERENCES, readlinkSync(`${REFERENCES_DIR}/${name}`).replaceAll("\\", "/"));
}

describe("the texera-docs skill", () => {
  test("has only links that lead to a page of docs/", () => {
    expect(linked.length).toBeGreaterThan(0);
    const broken = linked
      .map(file => ({ file, target: targetOf(file) }))
      .filter(({ file, target }) => !target.startsWith("docs/") || !skill.files?.has(file))
      .map(
        ({ file, target }) =>
          `${REFERENCES}/${posix.basename(file)} is a link to ${target}, which is not a page of docs/. If the page ` +
          `was moved or renamed, point the link to its new path and correct its address in ${GUIDE}; if it was ` +
          "removed, remove the link and its line there."
      );
    expect(broken).toEqual([]);
    expect(warned).toEqual([]);
  });

  test("lists each of its pages once, with the page's address on the site", () => {
    expect(listed.map(({ file }) => file).sort()).toEqual(linked);
    for (const { file, url } of listed) {
      // docs/security/_index.md is published at security/, and docs/overview.md at overview/.
      const page = targetOf(file).replace(/^docs\/|(\/_index)?\.md$/g, "");
      expect([file, url]).toEqual([file, `${SITE}${page}/`]);
    }
  });

  test("gives the model pages with text, without their license header", () => {
    for (const [file, text] of skill.files!) {
      // Without real links, a file is only the path it should lead to.
      expect([file, text.length > 500]).toEqual([file, true]);
      expect([file, text.includes("Licensed to the Apache Software Foundation")]).toEqual([file, false]);
    }
  });

  test("names in backticks only its pages and tools the agent has", () => {
    const named = new Set([...skill.body.matchAll(/`([^`\n]+)`/g)].map(match => match[1]));
    // `file` is the argument of load_skill that takes a page's path.
    const others = [TOOL_NAME_LOAD_SKILL, "file", TOOL_NAME_LIST_OPERATOR_TYPES, TOOL_NAME_GET_OPERATOR_SCHEMA];
    expect([...named].sort()).toEqual([...linked, ...others].sort());
  });
});

describe("the documentation questions", () => {
  test("are questions a user may ask, each with the pages of the skill that answer it", () => {
    expect(new Set(questions.map(entry => entry.question)).size).toBe(questions.length);
    for (const { question, expected } of questions) {
      // A question, not a task: sent to the agent, a task would make it build a workflow.
      expect(question).toEndWith("?");
      // Any one of the expected pages answers the question.
      expect(expected.length).toBeGreaterThan(0);
      for (const file of expected) expect(linked).toContain(file);
    }
  });

  test("ask for every page of the skill at least once", () => {
    const asked = new Set(questions.flatMap(entry => entry.expected));
    expect(linked.filter(file => !asked.has(file))).toEqual([]);
  });
});
