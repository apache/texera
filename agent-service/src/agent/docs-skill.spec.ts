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

// The texera-docs skill lists pages of the repository's docs folder by hand. These tests read that
// folder, so a page that is added, moved, removed or filled in there fails here until the skill
// follows. The one who meets such a failure may know the documentation and not this service, so
// each of them says which page it is about and what to write where.

import { describe, expect, test } from "bun:test";
import { fileURLToPath } from "node:url";
import { loadDocsPages } from "./docs-pages";
import questions from "./docs-questions.json";
import { loadSkills } from "./skills";
import { createReadDocTool, DOC_RESULT_CHAR_LIMIT, TOOL_NAME_READ_DOC } from "./tools/docs-tools";

/** Both found from this file, and not through the settings the service reads them by. */
const REPO_DOCS_DIR = fileURLToPath(new URL("../../../docs", import.meta.url));
const SHIPPED_SKILLS_DIR = fileURLToPath(new URL("../../skills", import.meta.url));

/** The two files a failure here is mended in, as their paths in the repository. */
const SKILL_FILE = "agent-service/skills/texera-docs/SKILL.md";
const QUESTIONS_FILE = "agent-service/src/agent/docs-questions.json";

const OPERATORS_DIR = "reference/operators";

/** What the two loaders warn of: a page or a skill that is left out. */
const warned: unknown[][] = [];
const log = { warn: (...line: unknown[]) => void warned.push(line) };

const pages = loadDocsPages(REPO_DOCS_DIR, log)!;
const skill = loadSkills(SHIPPED_SKILLS_DIR, log).find(candidate => candidate.name === "texera-docs")!;

/** What `read_doc` takes besides a path: the skill may name these in backticks, and nothing else. */
const readDocArguments = Object.keys((createReadDocTool(pages) as any).inputSchema.shape);
/** Everything the skill writes in backticks that is not the tool or one of its arguments: paths. */
const paths = [...new Set([...skill.body.matchAll(/`([^`\n]+)`/g)].map(match => match[1]))].filter(
  name => name !== TOOL_NAME_READ_DOC && !readDocArguments.includes(name)
);
/** A directory is written with a slash at its end, as `read_doc` lists one. */
const listedDirectories = paths.filter(path => path.endsWith("/"));
const listedPages = paths.filter(path => !path.endsWith("/"));
/** The paths that have a line of their own, with what the page or the directory covers. */
const described = [...skill.body.matchAll(/^- `([^`]+)`: \S/gm)].map(match => match[1]);
/** The pages the skill names only to say that they have no text yet, on the line of `reference/_index`. */
const emptyLine = skill.body.split("\n").find(line => line.startsWith("- `reference/_index`: ")) ?? "";
const calledEmpty = [...emptyLine.slice(emptyLine.indexOf("empty for now")).matchAll(/`([^`]+)`/g)].map(
  match => match[1]
);

/** Fails with what is to be done, one line for each page or directory it is to be done for. */
function failWith(todo: string[]): void {
  if (todo.length > 0) throw new Error(todo.join("\n"));
}

describe("the texera-docs skill", () => {
  test("loads as a valid skill from pages that all load, and says when to load it", () => {
    expect(warned).toEqual([]);
    expect(skill.description).toContain("Texera documentation");
    expect(skill.description).toContain(
      "Load it before you answer a question about how Texera, one of its features or an operator works or is used"
    );
    // A question that does not name Texera is still about it: asked where their quota is shown, the
    // model answered that it has no tool for that, until the description said this.
    expect(skill.description).toContain("the user is in Texera, so such a question is about Texera");
    expect(skill.description).toContain("not for you to do it with a tool");
  });

  test("sends the model to read_doc and to no other tool, with the rules for answering", () => {
    // What the tool returns is said once, in the tool's description, and not again here.
    expect(skill.body).not.toContain("## Reading a page");
    for (const argument of ["section", "offset"]) expect(skill.body).not.toContain(`\`${argument}\``);
    expect(readDocArguments).toEqual(["path", "section", "offset"]);
    // Anything else in backticks is a path, which the tests below check.
    for (const path of paths) expect(path).toMatch(/^[A-Za-z0-9_-]+(\/[A-Za-z0-9_-]+)*\/?$/);
    const rules = skill.body.slice(skill.body.indexOf("## Rules\n"), skill.body.indexOf("## Pages\n"));
    expect(rules.split("\n").filter(line => line.startsWith("- "))).toEqual([
      "- Choose the pages below that can hold the answer, read them with `read_doc`, and answer from what they say, not from memory.",
      "- Give the link of each page you answer from, as `read_doc` returned it. Give no documentation link that `read_doc` did not return.",
      "- When the pages you read do not answer the question, say that the documentation does not cover it.",
      "- A question is not a request to change the workflow: do not add, modify, delete or execute an operator to answer one.",
    ]);
  });

  test("writes every page as read_doc returns it, and every directory as read_doc lists it", () => {
    expect(listedPages.length).toBeGreaterThan(0);
    expect(listedDirectories.length).toBeGreaterThan(0);
    failWith([
      // A page's path resolves to itself: the page exists, and this is how the tool's results name it.
      ...listedPages
        .filter(path => pages.resolve(path) !== path)
        .map(path => {
          const found = pages.resolve(path);
          return found === undefined
            ? `${SKILL_FILE} names the page \`${path}\`, and there is no docs/${path}.md. If the page was moved or renamed, write its new path there; if it was removed, take its line out.`
            : `${SKILL_FILE} names the page \`${path}\`, whose path is \`${found}\`: write it so.`;
        }),
      ...listedDirectories
        .filter(path => pages.directory(path) !== path.slice(0, -1))
        .map(
          path =>
            `${SKILL_FILE} names the directory \`${path}\`, and docs/${path} is not a directory with pages. If it was moved or renamed, write its new path there; if it was removed, take its line out.`
        ),
    ]);
  });

  test("describes each path once, on a line of its own, except the pages it calls empty", () => {
    expect(new Set(described).size).toBe(described.length);
    // The two directories are named in a sentence, to say where the pages listed after it are.
    expect(paths.filter(path => !described.includes(path)).sort()).toEqual(
      [...calledEmpty, "reference/operators/", "tutorials/"].sort()
    );
  });

  test("names every page outside the operator categories, so a new page is not forgotten", () => {
    // A page in a category directory is found by listing the directory. The root page is the
    // documentation's own table of contents, which the skill stands in for.
    const inCategory = (path: string) => path.startsWith(`${OPERATORS_DIR}/`) && path.split("/").length > 3;
    failWith(
      pages
        .pages()
        .map(page => page.path)
        .filter(path => !inCategory(path) && path !== "_index" && !listedPages.includes(path))
        .map(
          path =>
            `docs/${path}.md is a page the agent's texera-docs skill does not name, so the agent will not find it. Add a line for \`${path}\` under "## Pages" in ${SKILL_FILE}, with a few words on what the page covers.`
        )
    );
    // The operator pages are not named one by one: there are too many, and listing a directory finds them.
    expect(listedPages.filter(inCategory)).toEqual([]);
  });

  test("lists every operator category directory, so a new category is not forgotten", () => {
    const categories = pages.children(OPERATORS_DIR).dirs.map(dir => `${dir.path}/`);
    expect(categories.length).toBeGreaterThan(0);
    const listed = described.filter(path => path.startsWith(`${OPERATORS_DIR}/`) && path.endsWith("/"));
    failWith([
      ...categories
        .filter(category => !listed.includes(category))
        .map(
          category =>
            `docs/${category} is an operator category the agent's texera-docs skill does not list, so the agent will not find its operators. Add a line for \`${category}\` under "## Operator pages" in ${SKILL_FILE}, with a few words on the operators in it.`
        ),
      ...listed
        .filter(category => !categories.includes(category))
        .map(
          category =>
            `${SKILL_FILE} lists \`${category}\` as an operator category, and docs/${category} is not a directory directly under docs/${OPERATORS_DIR}/. Write the category's path there, or take the line out.`
        ),
    ]);
  });

  test("calls empty only pages that have no text, so it sends the model away from none that has", () => {
    expect(emptyLine).toContain("its pages are empty for now: ");
    expect(calledEmpty.length).toBeGreaterThan(0);
    failWith(
      calledEmpty
        // All such a page reads as is the description from its frontmatter. One that is gone fails above.
        .filter(path => pages.page(path) !== pages.pages().find(page => page.path === path)?.description)
        .map(
          path =>
            `docs/${path}.md has text now, and the agent's texera-docs skill still tells the agent it is empty. In ${SKILL_FILE}, take \`${path}\` out of the pages called "empty for now" on the line of \`reference/_index\`, and add a line for \`${path}\` under "## Pages", with a few words on what the page covers.`
        )
    );
  });
});

describe("the documentation questions", () => {
  test("are 25 questions a user may ask, each with its group and the pages that answer it", () => {
    expect(questions).toHaveLength(25);
    for (const entry of questions) {
      expect(Object.keys(entry)).toEqual(["group", "question", "expected"]);
      expect(["platform", "operator", "deploy"]).toContain(entry.group);
      // A question in a user's own words, not a task: sent to the agent, a task would make it build a workflow.
      expect(entry.question).toMatch(/\?$/);
      // Any one of the expected pages answers the question.
      expect(entry.expected.length).toBeGreaterThan(0);
      expect(new Set(entry.expected).size).toBe(entry.expected.length);
    }
    expect(new Set(questions.map(entry => entry.question)).size).toBe(questions.length);
  });

  test("each expect pages of the documentation, written as read_doc returns them", () => {
    failWith(
      questions.flatMap(({ question, expected }) =>
        expected
          .filter(path => pages.resolve(path) !== path)
          .map(
            path =>
              `${QUESTIONS_FILE} expects the page \`${path}\` for "${question}", and there is no docs/${path}.md under that very path. If the page was moved or renamed, write its new path there; if it was removed, give the question another page that answers it, or replace the question.`
          )
      )
    );
  });

  test("each expect pages the skill leads to: ones it names, or ones in a directory it lists", () => {
    for (const { expected } of questions) {
      for (const path of expected) {
        const reachable = listedPages.includes(path) || listedDirectories.some(dir => path.startsWith(dir));
        expect([path, reachable]).toEqual([path, true]);
      }
    }
  });
});

describe("read_doc on the repository's documentation", () => {
  // No page is at fault when this fails. The reader is: docs-pages.ts or tools/docs-tools.ts.
  test("returns every page to its end, a long one in parts that join into it, none much over the limit", async () => {
    const tool: any = createReadDocTool(pages);
    const wrong: string[] = [];
    for (const { path } of pages.pages()) {
      const heading = `${path} (${pages.url(path)})\n\n`;
      const list = `Sections:\n${pages.sectionList(path)}\n\n`;
      let text = "";
      let offset = 0;
      for (let calls = 1; ; calls++) {
        const out: string = await tool.execute(
          { path, ...(offset > 0 ? { offset } : {}) },
          { toolCallId: "t1", messages: [] }
        );
        if (!out.startsWith(heading)) {
          wrong.push(`${path}: a result that does not start with the page's path and link: ${out.slice(0, 80)}`);
          break;
        }
        // The first line and the line that says how to read on come on top of the limit.
        if (out.length > heading.length + DOC_RESULT_CHAR_LIMIT + 200) {
          wrong.push(`${path}: a result of ${out.length} characters at offset ${offset}`);
        }
        const more = out.match(
          /\n\[truncated, \d+ more characters\. Call read_doc again with the same path and offset (\d+) to continue\.\]$/
        );
        let shown = out.slice(heading.length, out.length - (more ? more[0].length : 0));
        if (offset === 0 && shown.startsWith(list)) shown = shown.slice(list.length);
        text += shown;
        if (!more) break;
        // The next part starts where this one stopped, or after the line break it was cut at.
        const next = Number(more[1]);
        if (next === offset + shown.length + 1) text += "\n";
        if (next <= offset || next > offset + shown.length + 1 || calls === 50) {
          wrong.push(`${path}: cannot be read on from offset ${offset}, which is followed by offset ${next}`);
          break;
        }
        offset = next;
      }
      // A directory's page is read together with the list of the pages under it.
      const whole = pages.page(path)!;
      const isIndex = path === "_index" || path.endsWith("/_index");
      if (isIndex ? !text.includes(whole) : text !== whole) wrong.push(`${path}: its parts do not join into the page`);
    }
    expect(wrong).toEqual([]);
  });
});
