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

import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { getSkills, loadSkills, parseSkill, SkillError } from "./skills";

/** A SKILL.md with the given frontmatter lines and body. */
const skillFile = (frontmatter: string[], body = "# Guide\n\nDo it this way.\n"): string =>
  ["---", ...frontmatter, "---", "", body].join("\n");

const VALID = skillFile(["name: my-skill", "description: What it covers. Load it before you do that."]);

/** The SkillError that parsing the file throws. Another error, or none, fails the test. */
const refusal = (dirName: string, text: string): SkillError => {
  try {
    parseSkill(dirName, text);
  } catch (error) {
    if (error instanceof SkillError) return error;
    throw error;
  }
  throw new Error("parseSkill took a file it has to refuse");
};

describe("parseSkill", () => {
  test("reads the name, the description and the body after the frontmatter", () => {
    expect(parseSkill("my-skill", VALID)).toEqual({
      name: "my-skill",
      description: "What it covers. Load it before you do that.",
      body: "# Guide\n\nDo it this way.",
    });
  });

  test("keeps a line of dashes in the body: only the first one closes the frontmatter", () => {
    const text = skillFile(["name: my-skill", "description: d"], "Before\n\n---\n\nname: not-a-field\n");
    expect(parseSkill("my-skill", text)).toEqual({
      name: "my-skill",
      description: "d",
      body: "Before\n\n---\n\nname: not-a-field",
    });
  });

  test("takes a delimiter line with white space after its dashes", () => {
    // An editor that leaves spaces at the end of a line must not make the skill vanish.
    const text = "--- \nname: my-skill\ndescription: d\n---\t \n\n# Guide\n";
    expect(parseSkill("my-skill", text)).toEqual({ name: "my-skill", description: "d", body: "# Guide" });
  });

  test.each([
    [
      "folded over several lines",
      ["description: >", "  What it covers.", "  Load it before you do that."],
      "What it covers. Load it before you do that.",
    ],
    [
      "in a literal block, whose line breaks become spaces",
      ["description: |", "  What it covers.", "  Load it before you do that."],
      "What it covers. Load it before you do that.",
    ],
    [
      "in double quotes, with an escaped quote and a colon inside",
      ['description: "Says \\"load it\\" first: a guide."'],
      'Says "load it" first: a guide.',
    ],
    ["in single quotes, with a doubled quote inside", ["description: 'It''s the guide.'"], "It's the guide."],
    ["without quotes, continued on an indented line", ["description: What it", "  covers."], "What it covers."],
    ["in quotes, with white space around the text", ['description: "  Covers it.  "'], "Covers it."],
    [
      "in quotes, with a tab and several spaces between its words",
      ['description: "Covers   it,\\tand that."'],
      "Covers it, and that.",
    ],
    ["without quotes, with a comment after it", ["description: Covers C# and F#. # comment"], "Covers C# and F#."],
  ])("reads a description written %s, on one line", (_, lines, description) => {
    expect(parseSkill("my-skill", skillFile(["name: my-skill", ...lines]))).toEqual({
      name: "my-skill",
      description,
      body: "# Guide\n\nDo it this way.",
    });
  });

  test("keeps the last value of a key that is written twice, as the parser does", () => {
    const text = skillFile(["name: other-skill", "description: first", "name: my-skill", "description: second"]);
    expect(parseSkill("my-skill", text)).toMatchObject({ name: "my-skill", description: "second" });
  });

  test("ignores the keys it does not use, comment lines and blank lines", () => {
    const text = skillFile([
      "# Licensed to the Apache Software Foundation (ASF) under one",
      "#",
      "#   http://www.apache.org/licenses/LICENSE-2.0",
      "",
      "name: my-skill",
      "license: Apache-2.0",
      "compatibility: Needs a computing unit",
      "allowed-tools: get_workflow get_operator_result",
      "description: d",
    ]);
    expect(parseSkill("my-skill", text)).toEqual({
      name: "my-skill",
      description: "d",
      body: "# Guide\n\nDo it this way.",
    });
  });

  test("ignores what the other keys hold, such as a name and a description nested under metadata", () => {
    const text = skillFile([
      "metadata:",
      "  author: texera",
      // A nested key is not the skill's own name or description.
      "  name: another-name",
      "  description: another description",
      "",
      "  # a comment inside the block",
      "  tags:",
      "    - udf",
      "    - python",
      "name: my-skill",
      "allowed-tools:   # a list, as some skills write it",
      "  - get_workflow",
      "  - get_operator_result",
      "description: d",
    ]);
    expect(parseSkill("my-skill", text)).toEqual({
      name: "my-skill",
      description: "d",
      body: "# Guide\n\nDo it this way.",
    });
  });

  test("reads a file with Windows line endings, and gives the body with plain ones", () => {
    // A checkout that converts line endings must not change what the model reads.
    expect(parseSkill("my-skill", VALID.replace(/\n/g, "\r\n"))).toEqual(parseSkill("my-skill", VALID));
    expect(parseSkill("my-skill", VALID.replace(/\n/g, "\r\n")).body).not.toContain("\r");
  });

  test("reads a file that starts with a byte order mark", () => {
    expect(parseSkill("my-skill", "\uFEFF" + VALID)).toEqual(parseSkill("my-skill", VALID));
  });

  test.each([
    ["no frontmatter", "# Guide\n\nDo it this way.\n", "frontmatter"],
    ["an empty file", "", "frontmatter"],
    ["text before the frontmatter", "<!-- header -->\n" + VALID, "frontmatter"],
    ["a blank line before the frontmatter", "\n" + VALID, "frontmatter"],
    ["frontmatter that is never closed", "---\nname: my-skill\ndescription: d\n\n# Guide\n", "frontmatter"],
    ["frontmatter with nothing in it", skillFile([]), "frontmatter"],
    ["frontmatter of comments only", skillFile(["# name: my-skill", ""]), "frontmatter"],
    ["frontmatter that is a list", skillFile(["- name: my-skill", "- description: d"]), "frontmatter"],
    ["frontmatter that is one line of text", skillFile(["my-skill"]), "frontmatter"],
    ["no name", skillFile(["description: d"]), "field"],
    ["an empty name", skillFile(["name:", "description: d"]), "field"],
    ["a whitespace-only name", skillFile(["name: ' '", "description: d"]), "field"],
    ["no description", skillFile(["name: my-skill"]), "field"],
    ["an empty description", skillFile(["name: my-skill", "description:"]), "field"],
    ["an empty quoted description", skillFile(["name: my-skill", 'description: ""']), "field"],
    ["a whitespace-only description", skillFile(["name: my-skill", 'description: "   "']), "field"],
    ["a description that is the YAML null", skillFile(["name: my-skill", "description: null"]), "field"],
    ["a name that YAML reads as a number", skillFile(["name: 123", "description: d"]), "field"],
    ["a name that YAML reads as a boolean", skillFile(["name: true", "description: d"]), "field"],
    ["a description that YAML reads as a number", skillFile(["name: my-skill", "description: 1e3"]), "field"],
    [
      "a description that is a list",
      skillFile(["name: my-skill", "description:", "  - What it covers.", "  - When to load it."]),
      "field",
    ],
    [
      "a description that is a mapping",
      skillFile(["name: my-skill", "description:", "  what: It covers this.", "  when: Before you do that."]),
      "field",
    ],
    ["a name that is a list", skillFile(["name:", "  - my-skill", "description: d"]), "field"],
    ["no body", "---\nname: my-skill\ndescription: d\n---\n", "empty-body"],
    ["a body of blank lines", "---\nname: my-skill\ndescription: d\n---\n\n  \n\t\n", "empty-body"],
  ] as const)("refuses %s", (_, text, kind) => {
    expect(refusal("my-skill", text).kind).toBe(kind);
  });

  test("names the field in the message of a field it refuses, and the first one when both are wrong", () => {
    expect(refusal("my-skill", skillFile(["name: 123", "description: d"])).message).toStartWith("name: ");
    expect(refusal("my-skill", skillFile(["name: my-skill"])).message).toStartWith("description: ");
    expect(refusal("my-skill", skillFile(["name: 123", "description: 456"])).message).toStartWith("name: ");
  });

  test("says which of the two frontmatter lines is missing", () => {
    expect(refusal("my-skill", "# Guide\n").message).toBe('SKILL.md does not start with a "---" line');
    expect(refusal("my-skill", "---\nname: my-skill\ndescription: d\n\n# Guide\n").message).toBe(
      'the frontmatter has no closing "---" line'
    );
  });

  test.each([
    ["a description without quotes that has a colon and a space in it", ["description: Covers a: b."]],
    ["a quote that is never closed", ['description: "Covers it.']],
    ["text after a closing quote", ['description: "Covers it." and more']],
    ["a tab as indentation", ["description: d", "metadata:", "\tauthor: texera"]],
  ])("refuses frontmatter that is not YAML, such as %s, and keeps the parser's error as the cause", (_, lines) => {
    const error = refusal("my-skill", skillFile(["name: my-skill", ...lines]));
    expect(error.kind).toBe("yaml");
    // The parser's own words differ between versions of Bun, so they are not spelled out here.
    expect(error.cause).toBeInstanceOf(Error);
    expect((error.cause as Error).message).not.toBe("");
  });

  test.each([
    ["an uppercase letter", "My-Skill"],
    ["a leading hyphen", "-my-skill"],
    ["a trailing hyphen", "my-skill-"],
    ["two hyphens in a row", "my--skill"],
    ["an underscore", "my_skill"],
    ["a space", "my skill"],
    ["a dot", "my.skill"],
    ["a letter outside a-z", "skíll"],
    ["65 characters", "a".repeat(65)],
  ])("refuses a name with %s", (_, name) => {
    // The directory has the same name, so the name itself is what is refused.
    const error = refusal(name, skillFile([`name: ${name}`, "description: d"]));
    expect(error.kind).toBe("field");
    expect(error.message).toStartWith("name: ");
  });

  test.each([["a"], ["skill2"], ["a-b-c"], ["2-fast"], ["a".repeat(64)]])("takes the name %s", name => {
    expect(parseSkill(name, skillFile([`name: ${name}`, "description: d"]))).toMatchObject({ name });
  });

  test("takes a name of digits only in quotes: without them YAML reads a number", () => {
    expect(parseSkill("7", skillFile(['name: "7"', "description: d"]))).toMatchObject({ name: "7" });
    expect(refusal("7", skillFile(["name: 7", "description: d"])).kind).toBe("field");
  });

  test("does not trim the name", () => {
    expect(refusal("my-skill", skillFile(['name: " my-skill"', "description: d"])).kind).toBe("field");
    // A name in a block ends with a line break.
    expect(refusal("my-skill", skillFile(["name: |", "  my-skill", "description: d"])).kind).toBe("field");
  });

  test("refuses a name that is not its directory's name", () => {
    const error = refusal("other-skill", VALID);
    expect(error.kind).toBe("name-mismatch");
    expect(error.message).toBe('name "my-skill" is not the name of its directory, "other-skill"');
    // A file system that ignores case must not let a differently cased directory through.
    expect(refusal("My-Skill", VALID).kind).toBe("name-mismatch");
  });

  test("takes a description of 1024 characters and refuses one of 1025", () => {
    const text = (length: number) => skillFile(["name: my-skill", `description: ${"d".repeat(length)}`]);
    expect(parseSkill("my-skill", text(1))).toMatchObject({ description: "d" });
    expect(parseSkill("my-skill", text(1024))).toMatchObject({ description: "d".repeat(1024) });
    const error = refusal("my-skill", text(1025));
    expect(error.kind).toBe("field");
    expect(error.message).toBe("description: has to be at most 1024 characters");
  });

  test("counts the description's limit after the trim, without the line break that ends a block", () => {
    const folded = (length: number) => skillFile(["name: my-skill", "description: >", `  ${"d".repeat(length)}`]);
    expect(parseSkill("my-skill", folded(1024))).toMatchObject({ description: "d".repeat(1024) });
    expect(refusal("my-skill", folded(1025)).kind).toBe("field");
  });

  test("counts the description's limit on the text as written, before the white space inside it becomes one space", () => {
    // 1,023 characters once its 600 spaces are one, and 1,622 as written.
    const spaced = `"${"d".repeat(511)}${" ".repeat(600)}${"d".repeat(511)}"`;
    expect(refusal("my-skill", skillFile(["name: my-skill", `description: ${spaced}`])).kind).toBe("field");
  });

  test("counts the description's limit in characters, not in bytes", () => {
    // "é" is one character and two bytes in UTF-8.
    const text = (length: number) => skillFile(["name: my-skill", `description: ${"é".repeat(length)}`]);
    expect(parseSkill("my-skill", text(1024))).toMatchObject({ description: "é".repeat(1024) });
    expect(refusal("my-skill", text(1025)).kind).toBe("field");
  });

  test("counts an emoji in the description as one character, though it is two UTF-16 units", () => {
    const text = (description: string) => skillFile(["name: my-skill", `description: ${description}`]);
    // 1024 characters, and 2048 in .length.
    expect(parseSkill("my-skill", text("😀".repeat(1024)))).toMatchObject({ description: "😀".repeat(1024) });
    // 1024 characters, and 1025 in .length: the emoji alone must not put it over the limit.
    expect(parseSkill("my-skill", text("d".repeat(1023) + "😀"))).toMatchObject({
      description: "d".repeat(1023) + "😀",
    });
    expect(refusal("my-skill", text("😀".repeat(1025))).kind).toBe("field");
  });
});

describe("loadSkills", () => {
  let dir: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "texera-skills-"));
  });

  afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  const addSkill = (name: string, text = skillFile([`name: ${name}`, `description: About ${name}.`])) => {
    mkdirSync(join(dir, name), { recursive: true });
    writeFileSync(join(dir, name, "SKILL.md"), text, "utf8");
  };

  const skillNamed = (name: string) => ({ name, description: `About ${name}.`, body: "# Guide\n\nDo it this way." });

  /** A logger that keeps what the loader warns with it. */
  const recordingLog = () => {
    const warned: unknown[][] = [];
    return { warned, warn: (...line: unknown[]) => void warned.push(line) };
  };

  /**
   * The skills the loader left out: for each, its directory and the kind of its SkillError, or
   * "unreadable" when the error came from reading the directory or the file.
   */
  const leftOut = (warned: unknown[][]): [string, string][] =>
    warned.map(([fields, message]) => {
      expect(message).toBe("skill left out");
      const { skill, err } = fields as { skill: string; err: unknown };
      expect(err).toBeInstanceOf(Error);
      return [skill, err instanceof SkillError ? err.kind : "unreadable"];
    });

  test("loads every skill, ordered by name whatever order they were created in", () => {
    for (const name of ["r-udf", "docs", "python-udf", "a2"]) addSkill(name);
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual(["a2", "docs", "python-udf", "r-udf"].map(skillNamed));
    expect(log.warned).toEqual([]);
  });

  test("leaves an invalid skill out with a warning that names its directory, and still loads the others", () => {
    addSkill("good");
    addSkill("no-name", skillFile(["description: d"]));
    addSkill("wrong-name", skillFile(["name: good", "description: d"]));
    addSkill("bare", "# Just a guide\n");
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual([skillNamed("good")]);
    // Nothing else says why a skill the service ships is missing from the prompt.
    expect(leftOut(log.warned)).toEqual([
      ["bare", "frontmatter"],
      ["no-name", "field"],
      ["wrong-name", "name-mismatch"],
    ]);
  });

  test("leaves a skill whose frontmatter is not YAML out, and still loads the others", () => {
    addSkill("good");
    addSkill("not-yaml", skillFile(["name: not-yaml", "description: Covers a: b."]));
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual([skillNamed("good")]);
    expect(leftOut(log.warned)).toEqual([["not-yaml", "yaml"]]);
  });

  test("skips a directory with no SKILL.md, and a plain file, without a warning", () => {
    addSkill("good");
    mkdirSync(join(dir, "notes", "references"), { recursive: true });
    writeFileSync(join(dir, "notes", "references", "page.md"), "# A page\n", "utf8");
    writeFileSync(join(dir, "README.md"), VALID, "utf8");
    writeFileSync(join(dir, "SKILL.md"), VALID, "utf8");
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual([skillNamed("good")]);
    expect(log.warned).toEqual([]);
  });

  test("looks one level down only: a SKILL.md deeper than that is not a skill", () => {
    addSkill("good");
    mkdirSync(join(dir, "group", "nested"), { recursive: true });
    writeFileSync(join(dir, "group", "nested", "SKILL.md"), skillFile(["name: nested", "description: d"]), "utf8");
    // The same inside a skill's own folder, where it keeps its other files.
    mkdirSync(join(dir, "good", "scripts"));
    writeFileSync(join(dir, "good", "scripts", "SKILL.md"), skillFile(["name: scripts", "description: d"]), "utf8");
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual([skillNamed("good")]);
    expect(log.warned).toEqual([]);
  });

  test("takes only a file named exactly SKILL.md, and says so when the name differs in case", () => {
    // A file system that ignores case would open skill.md as SKILL.md, and the skill would load on
    // Windows or macOS and vanish on Linux. The names are read from the directory, so the answer is
    // the same everywhere.
    addSkill("good");
    for (const [sub, file] of [
      ["lower", "skill.md"],
      ["mixed", "Skill.MD"],
    ]) {
      mkdirSync(join(dir, sub));
      writeFileSync(join(dir, sub, file), skillFile([`name: ${sub}`, "description: d"]), "utf8");
    }
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual([skillNamed("good")]);
    expect(leftOut(log.warned)).toEqual([
      ["lower", "file-name"],
      ["mixed", "file-name"],
    ]);
    expect(log.warned.map(([fields]) => (fields as { err: Error }).err.message)).toEqual([
      "its file is named skill.md, and has to be named SKILL.md",
      "its file is named Skill.MD, and has to be named SKILL.md",
    ]);
  });

  describe("with a link to a skill's folder", () => {
    let elsewhere: string;

    beforeEach(() => {
      elsewhere = mkdtempSync(join(tmpdir(), "texera-skills-target-"));
    });

    afterEach(() => {
      rmSync(elsewhere, { recursive: true, force: true });
    });

    /**
     * Links `<dir>/<name>` to a folder outside the skills directory that holds a valid skill of that
     * name. Returns the folder, or undefined where this user may not create links (Windows without
     * the privilege); the test then has nothing to check. A junction needs no privilege on Windows,
     * and the type is ignored elsewhere.
     */
    const linkSkill = (name: string): string | undefined => {
      const target = join(elsewhere, name);
      mkdirSync(target);
      writeFileSync(join(target, "SKILL.md"), skillFile([`name: ${name}`, `description: About ${name}.`]), "utf8");
      try {
        symlinkSync(target, join(dir, name), "junction");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "EPERM") return undefined;
        throw error;
      }
      return target;
    };

    test("loads the skill behind the link, under the link's name", () => {
      addSkill("good");
      if (linkSkill("linked") === undefined) return;
      const log = recordingLog();
      expect(loadSkills(dir, log)).toEqual(["good", "linked"].map(skillNamed));
      expect(log.warned).toEqual([]);
    });

    test("warns of a link whose folder is gone, and still loads the others", () => {
      addSkill("good");
      const target = linkSkill("dangling");
      if (target === undefined) return;
      rmSync(target, { recursive: true, force: true });
      const log = recordingLog();
      expect(loadSkills(dir, log)).toEqual([skillNamed("good")]);
      expect(leftOut(log.warned)).toEqual([["dangling", "unreadable"]]);
    });
  });

  describe("with a references folder", () => {
    const addFile = (skill: string, file: string, text: string) => {
      mkdirSync(join(dir, skill, "references"), { recursive: true });
      writeFileSync(join(dir, skill, "references", file), text, "utf8");
    };

    const filesOf = (skill: string, log = recordingLog()) =>
      loadSkills(dir, log).find(candidate => candidate.name === skill)?.files;

    test("reads its Markdown files, each by its path from the skill's folder, in the order of their names", () => {
      addSkill("docs");
      addSkill("plain");
      addFile("docs", "b.md", "Page B\n");
      addFile("docs", "a.md", "Page A\n");
      const log = recordingLog();
      expect([...filesOf("docs", log)!]).toEqual([
        ["references/a.md", "Page A"],
        ["references/b.md", "Page B"],
      ]);
      expect(filesOf("plain")).toBeUndefined();
      expect(log.warned).toEqual([]);
    });

    test("leaves out what is not a Markdown file directly in the folder, without a warning", () => {
      addSkill("docs");
      addFile("docs", "a.txt", "text");
      mkdirSync(join(dir, "docs", "references", "deeper"));
      writeFileSync(join(dir, "docs", "references", "deeper", "b.md"), "Page B", "utf8");
      const log = recordingLog();
      // With no file left the skill is as one that has no references folder.
      expect(loadSkills(dir, log)).toEqual([skillNamed("docs")]);
      expect(log.warned).toEqual([]);
    });

    test("drops the comment a file starts with, and keeps the frontmatter and a later comment", () => {
      addSkill("docs");
      addFile(
        "docs",
        "a.md",
        "<!--\n  ~ Licensed to the ASF\n-->\n\n---\ntitle: A\n---\n\nText\n\n<!-- kept -->\n\nMore\n"
      );
      expect(filesOf("docs")?.get("references/a.md")).toBe("---\ntitle: A\n---\n\nText\n\n<!-- kept -->\n\nMore");
    });

    test("reads a file with Windows line endings and a byte order mark as the same file without them", () => {
      addSkill("docs");
      addFile("docs", "a.md", "\uFEFF<!-- license -->\r\n\r\nOne\r\nTwo\r\n");
      expect(filesOf("docs")?.get("references/a.md")).toBe("One\nTwo");
    });

    test("warns of a file that cannot be read, and still loads the skill and its other files", () => {
      addSkill("docs");
      addFile("docs", "a.md", "Page A");
      mkdirSync(join(dir, "docs", "references", "odd.md"));
      const log = recordingLog();
      expect([...filesOf("docs", log)!.keys()]).toEqual(["references/a.md"]);
      expect(log.warned).toEqual([
        [{ skill: "docs", file: "references/odd.md", err: expect.any(Error) }, "skill file left out"],
      ]);
    });

    test("warns of a references entry that is not a folder, and still loads the skill", () => {
      addSkill("docs");
      writeFileSync(join(dir, "docs", "references"), "not a folder", "utf8");
      const log = recordingLog();
      expect(loadSkills(dir, log)).toEqual([skillNamed("docs")]);
      expect(log.warned).toEqual([
        [{ skill: "docs", file: "references", err: expect.any(Error) }, "skill file left out"],
      ]);
    });

    test("follows a link to a file, and warns of one whose file is gone", () => {
      addSkill("docs");
      addFile("docs", "a.md", "Page A");
      const page = join(dir, "page.md");
      writeFileSync(page, "Linked page", "utf8");
      try {
        symlinkSync(page, join(dir, "docs", "references", "linked.md"), "file");
      } catch (error) {
        // Windows without the privilege to create links: nothing to check.
        if ((error as NodeJS.ErrnoException).code === "EPERM") return;
        throw error;
      }
      expect(filesOf("docs")?.get("references/linked.md")).toBe("Linked page");
      rmSync(page);
      const log = recordingLog();
      expect([...filesOf("docs", log)!.keys()]).toEqual(["references/a.md"]);
      expect(log.warned).toEqual([
        [{ skill: "docs", file: "references/linked.md", err: expect.any(Error) }, "skill file left out"],
      ]);
    });
  });

  test("warns of a SKILL.md that cannot be read as a file, and still loads the others", () => {
    addSkill("good");
    mkdirSync(join(dir, "odd", "SKILL.md"), { recursive: true });
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual([skillNamed("good")]);
    expect(leftOut(log.warned)).toEqual([["odd", "unreadable"]]);
  });

  test("finds nothing in an empty directory", () => {
    const log = recordingLog();
    expect(loadSkills(dir, log)).toEqual([]);
    expect(log.warned).toEqual([]);
  });

  test("answers a directory that does not exist with no skills and one warning, not an error", () => {
    const missing = join(dir, "missing");
    const log = recordingLog();
    expect(loadSkills(missing, log)).toEqual([]);
    expect(log.warned).toEqual([[{ dir: missing, err: expect.any(Error) }, "cannot read the skills directory"]]);
  });

  test("answers a path that is a file the same way", () => {
    const file = join(dir, "skills.txt");
    writeFileSync(file, "not a directory", "utf8");
    const log = recordingLog();
    expect(loadSkills(file, log)).toEqual([]);
    expect(log.warned).toEqual([[{ dir: file, err: expect.any(Error) }, "cannot read the skills directory"]]);
  });
});

/** The skills folder the service ships, found from this file and not through the loader. */
const SHIPPED_SKILLS_DIR = fileURLToPath(new URL("../../skills", import.meta.url));

describe("the shipped skills", () => {
  const warned: unknown[][] = [];
  const skills = loadSkills(SHIPPED_SKILLS_DIR, { warn: (...line: unknown[]) => void warned.push(line) });
  const bodyOf = (name: string): string => skills.find(skill => skill.name === name)?.body ?? "";
  const headingsOf = (body: string): string[] => body.split("\n").filter(line => line.startsWith("#"));
  const rulesOf = (body: string): string[] => {
    const lines = body.split("\n");
    return lines.slice(lines.indexOf("### Important Rules") + 1).filter(line => line !== "");
  };

  test("are the Python and R UDF guides and the guide to the documentation, all valid", () => {
    // The one test that names every shipped skill: a new skill is added here.
    expect(warned).toEqual([]);
    expect(skills.map(skill => skill.name)).toEqual(["python-udf", "r-udf", "texera-docs"]);
  });

  test("each say in one line what they cover and when to load them", () => {
    for (const skill of skills) {
      expect(skill.description).not.toContain("\n");
      // What it covers, then a last sentence that says when to load it.
      expect(skill.description).toMatch(/^[A-Z].+\. Load it (before|when) [^.]+\.$/);
    }
    for (const name of ["python-udf", "r-udf"]) {
      const description = skills.find(skill => skill.name === name)!.description;
      expect(description).toMatch(/^How to write the code of an? (Python|R) UDF operator/);
      expect(description).toMatch(/ Load it before you write or change an? (Python|R) UDF's code\.$/);
    }
  });

  test("hold no frontmatter and no license header in what the model reads", () => {
    for (const skill of skills) {
      expect(skill.body).not.toContain("---");
      expect(skill.body).not.toContain("Licensed to the Apache Software Foundation");
      expect(skill.body).not.toContain("description:");
      expect(skill.body).not.toContain("\r");
    }
  });

  test("python-udf is the Python guide the system prompt used to hold", () => {
    const body = bodyOf("python-udf");
    expect(body).toStartWith(
      "# Python UDF Guide\n\n" +
        "Python UDF operators run user-defined Python code. There are 2 APIs to process data:\n\n" +
        "### Tuple API\n" +
        "Takes one input tuple from a port at a time. Returns an iterator of optional TupleLike instances.\n" +
        "Use cases: Functional operations applied to tuples one by one (map, reduce, filter).\n"
    );
    expect(headingsOf(body)).toEqual(["# Python UDF Guide", "### Tuple API", "### Table API", "### Important Rules"]);
    expect(body).toContain(
      [
        "Template:",
        "```python",
        "from pytexera import *",
        "",
        "class ProcessTupleOperator(UDFOperatorV2):",
        "    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:",
        "        yield tuple_",
        "```",
        "",
        "Example - Filter tuples by conditions:",
      ].join("\n")
    );
    expect(body).toContain(
      [
        "### Table API",
        "Consumes a whole Table (pandas DataFrame) from a port. Returns an iterator of optional TableLike instances.",
        "Use cases: Blocking operations that consume the whole table.",
        "",
        "Template:",
        "```python",
        "from pytexera import *",
        "",
        "class ProcessTableOperator(UDFTableOperator):",
        "    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:",
        "        yield table",
        "```",
        "",
        "Example - Filter DataFrame rows:",
      ].join("\n")
    );
    expect(body).toContain(
      '        m2 = (df["NET_VALUE"].notna()) & (df["NET_VALUE"] >= 0)\n        yield df[m1 & m2]\n```'
    );
    expect(rulesOf(body)).toEqual([
      "- DO NOT change the class name (ProcessTupleOperator or ProcessTableOperator).",
      "- Import packages explicitly (pandas, numpy, etc.).",
      '- Tuple is a Python dict. Access fields with tuple_["field"] ONLY (no .get/.set/.values).',
      "- Table is a pandas DataFrame.",
      "- Use yield to return results.",
      "- Handle None values carefully.",
      "- Do not cast types.",
      "- Keep each UDF focused on one task.",
      "- Only change the python code property, not other properties.",
      "- If adding extra columns, specify them in the Extra Output Columns property.",
      "- Prefer native operators over Python UDF when possible.",
    ]);
    expect(body.match(/```python\n/g)).toHaveLength(4);
  });

  test("r-udf is the R guide the system prompt used to hold", () => {
    const body = bodyOf("r-udf");
    expect(body).toStartWith(
      "# R UDF Guide\n\n" +
        "R UDF operators run user-defined R code. Two modes: Table API and Tuple API.\n\n" +
        "### Table API\n" +
        "Passes the entire input as an R data frame to your function and expects a data frame in return.\n"
    );
    expect(headingsOf(body)).toEqual(["# R UDF Guide", "### Table API", "### Tuple API", "### Important Rules"]);
    expect(body).toContain(
      ["Template:", "```r", "function(table, port) {", "  return(table)", "}", "```", ""].join("\n")
    );
    expect(body).toContain(
      [
        "### Tuple API",
        "Uses coro::generator to yield tuples (lists) one by one.",
        "",
        "Template:",
        "```r",
        "library(coro)",
        "",
        "coro::generator(function(tuple, port) {",
        "  yield(tuple)",
        "})",
        "```",
        "",
        "Example - Emit tuples that flag problematic status values:",
      ].join("\n")
    );
    expect(body).toContain('  if (!is.null(status) && status == "ERROR") {\n    yield(tuple)\n  }\n})\n```');
    expect(rulesOf(body)).toEqual([
      "- Return a function(table, port) for Table API; use coro::generator(function(tuple, port) { ... }) for Tuple API.",
      "- Load libraries explicitly with library().",
      "- Handle NA with is.na() before comparisons.",
      "- Use yield() inside generators for each tuple to emit.",
      "- Keep output schema consistent with Retain input columns and Extra output columns settings.",
      "- Keep scripts focused on one task.",
      "- Only modify the script code field unless necessary.",
    ]);
    expect(body.match(/```r\n/g)).toHaveLength(4);
  });
});

describe("getSkills", () => {
  test("gives the shipped skills", () => {
    expect(getSkills()).toEqual(loadSkills(SHIPPED_SKILLS_DIR));
    expect(getSkills().length).toBeGreaterThan(0);
  });

  test("reads the folder once, so every agent in the process gets the same list", () => {
    expect(getSkills()).toBe(getSkills());
  });
});
