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
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { _resetSkillsForTests, getSkills, loadSkills, parseSkill } from "./skills";

/** A SKILL.md with the given frontmatter lines and body. */
const skillFile = (frontmatter: string[], body = "# Guide\n\nDo it this way.\n"): string =>
  ["---", ...frontmatter, "---", "", body].join("\n");

const VALID = skillFile(["name: my-skill", "description: What it covers. Load it before you do that."]);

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
    ["double quotes", 'description: "Covers a: b. It\'s quoted."', "Covers a: b. It's quoted."],
    ["single quotes", "description: 'Says \"load it\" first.'", 'Says "load it" first.'],
    ["no quotes, split at the first colon only", "description: Covers a: b.", "Covers a: b."],
    ["quotes, with the spaces inside them as written", 'description: "  Covers it.  "', "  Covers it.  "],
    ["quotes, with a quote of the other kind at its end", "description: \"Covers 'it'\"", "Covers 'it'"],
    ["space around the colon and after the value", "description   :    Covers it.   ", "Covers it."],
    ["no quotes, with an apostrophe and a quoted word inside", 'description: It\'s "the" guide.', 'It\'s "the" guide.'],
  ])("reads a description in %s", (_, line, description) => {
    expect(parseSkill("my-skill", skillFile(["name: my-skill", line]))).toMatchObject({ description });
  });

  test.each([
    ["after a value without quotes", "description: Covers it. # TODO reword", "Covers it."],
    ["after a value without quotes, with a tab before it", "description: Covers it.\t# TODO", "Covers it."],
    ["after a value without quotes, with several spaces before it", "description: Covers it. \t  # TODO", "Covers it."],
    ["after a value in quotes", 'description: "Covers it."   # TODO reword', "Covers it."],
    ["with a second # in it", "description: Covers it. # one # two", "Covers it."],
  ])("leaves out a comment %s", (_, line, description) => {
    expect(parseSkill("my-skill", skillFile(["name: my-skill # the folder's name", line]))).toEqual({
      name: "my-skill",
      description,
      body: "# Guide\n\nDo it this way.",
    });
  });

  test.each([
    ["no space comes before", "description: Covers C# and F#.", "Covers C# and F#."],
    ["is inside quotes", 'description: "Covers it. # not a comment"', "Covers it. # not a comment"],
    ["is inside single quotes", "description: 'Step #1 # and #2'", "Step #1 # and #2"],
  ])("keeps a # that %s: it starts no comment", (_, line, description) => {
    expect(parseSkill("my-skill", skillFile(["name: my-skill", line]))).toMatchObject({ description });
  });

  test("reads a line with a very long run of spaces in good time", () => {
    // A comment pattern that tries every space of the run as the start of a comment takes seconds here.
    const line = `compatibility: Needs${" ".repeat(100_000)}a computing unit`;
    const started = performance.now();
    expect(parseSkill("my-skill", skillFile(["name: my-skill", "description: d", line]))).toMatchObject({
      name: "my-skill",
      description: "d",
    });
    expect(performance.now() - started).toBeLessThan(1_000);
  });

  test("takes a quoted name", () => {
    expect(parseSkill("my-skill", skillFile(['name: "my-skill"', "description: d"]))).toMatchObject({
      name: "my-skill",
    });
    expect(parseSkill("my-skill", skillFile(["name: 'my-skill'", "description: d"]))).toMatchObject({
      name: "my-skill",
    });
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

  test("ignores the indented lines under a key that has no value of its own, whatever they hold", () => {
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
      "\t- tab: indented",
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
    expect((parseSkill("my-skill", VALID.replace(/\n/g, "\r\n")) as any).body).not.toContain("\r");
  });

  test("reads a file that starts with a byte order mark", () => {
    expect(parseSkill("my-skill", "\uFEFF" + VALID)).toEqual(parseSkill("my-skill", VALID));
  });

  test.each([
    ["no frontmatter", "# Guide\n\nDo it this way.\n", 'SKILL.md does not start with a "---" line'],
    ["an empty file", "", 'SKILL.md does not start with a "---" line'],
    ["text before the frontmatter", "<!-- header -->\n" + VALID, 'SKILL.md does not start with a "---" line'],
    ["a blank line before the frontmatter", "\n" + VALID, 'SKILL.md does not start with a "---" line'],
    [
      "frontmatter that is never closed",
      "---\nname: my-skill\ndescription: d\n\n# Guide\n",
      'the frontmatter has no closing "---" line',
    ],
    ["no name", skillFile(["description: d"]), "the frontmatter has no name"],
    ["an empty name", skillFile(["name:", "description: d"]), "the frontmatter has no name"],
    ["no description", skillFile(["name: my-skill"]), "the frontmatter has no description"],
    ["an empty description", skillFile(["name: my-skill", "description:"]), "the frontmatter has no description"],
    [
      "an empty quoted description",
      skillFile(["name: my-skill", 'description: ""']),
      "the frontmatter has no description",
    ],
    [
      "a description in a literal block",
      skillFile(["name: my-skill", "description: |", "  What it covers."]),
      "description is a YAML block scalar, write its value on one line",
    ],
    [
      "a description in a folded block",
      skillFile(["name: my-skill", "description: >-", "  What it covers."]),
      "description is a YAML block scalar, write its value on one line",
    ],
    [
      "a whitespace-only description",
      skillFile(["name: my-skill", 'description: "   "']),
      "the frontmatter has no description",
    ],
    [
      "a description that is only a comment",
      skillFile(["name: my-skill", "description: # to be written"]),
      "the frontmatter has no description",
    ],
    [
      // In YAML this is the value; here a value has to be on its key's line.
      "a description that starts on the line after its key",
      skillFile(["name: my-skill", "description:", "  What it covers."]),
      "the frontmatter has no description",
    ],
    ["a whitespace-only name", skillFile(["name: ' '", "description: d"]), "the frontmatter has no name"],
    [
      "a name on the line after its key",
      skillFile(["name:", "  my-skill", "description: d"]),
      "the frontmatter has no name",
    ],
    [
      "a description that runs on to a second line",
      skillFile(["name: my-skill", "description: What it", "  covers."]),
      "description continues on the next line, write its value on one line",
    ],
    [
      // The second line looks like a nested key, and must not be skipped as one.
      "a description that runs on to a second line with a colon in it",
      skillFile([
        "name: my-skill",
        "description: How to write the code of a Python UDF operator, such as",
        "  PythonUDFV2: the tuple and table APIs.",
      ]),
      "description continues on the next line, write its value on one line",
    ],
    [
      "a quoted description that runs on to a second line",
      skillFile([
        "name: my-skill",
        'description: "How to write the code of a Python UDF operator, such as',
        '  PythonUDFV2: the tuple and table APIs."',
      ]),
      "description opens a quote it does not close on the same line",
    ],
    [
      "a description that runs on to a line that is not indented",
      skillFile(["name: my-skill", "description: What it", "covers."]),
      'frontmatter line "covers." is not "key: value"',
    ],
    [
      "a name that runs on to a second line",
      skillFile(["name: my-", "  skill", "description: d"]),
      "name continues on the next line, write its value on one line",
    ],
    [
      "a list under a key that has a value",
      skillFile(["name: my-skill", "description: d", "allowed-tools: get_workflow", "  - get_operator_result"]),
      "allowed-tools continues on the next line, write its value on one line",
    ],
    [
      "an indented line under a quoted empty value",
      skillFile(["name: my-skill", "description: d", 'license: ""', "  Apache-2.0"]),
      "license continues on the next line, write its value on one line",
    ],
    [
      "an indented line with no key above it",
      skillFile(["  name: my-skill", "description: d"]),
      'frontmatter line "  name: my-skill" is indented under no key',
    ],
    [
      "a description with quotes that do not match",
      skillFile(["name: my-skill", "description: \"Covers it.'"]),
      "description opens a quote it does not close on the same line",
    ],
    [
      "a description with a quote at its start only",
      skillFile(["name: my-skill", "description: 'Covers it."]),
      "description opens a quote it does not close on the same line",
    ],
    [
      "a description that is one quote",
      skillFile(["name: my-skill", 'description: "']),
      "description opens a quote it does not close on the same line",
    ],
    [
      "a description with text after its closing quote",
      skillFile(["name: my-skill", 'description: "Covers it." and more']),
      "description has text after its closing quote",
    ],
    [
      // YAML writes a quote inside single quotes as two; no escape is processed here, so it is refused.
      "a description with an escaped quote in it",
      skillFile(["name: my-skill", "description: 'It''s the guide.'"]),
      "description has text after its closing quote",
    ],
    [
      "a quoted description with a # right after its closing quote",
      skillFile(["name: my-skill", 'description: "Covers it."# TODO']),
      "description has text after its closing quote",
    ],
    [
      "a name that opens a quote and does not close it",
      skillFile(['name: "my-skill', "description: d"]),
      "name opens a quote it does not close on the same line",
    ],
    ["two names", skillFile(["name: my-skill", "name: my-skill", "description: d"]), "the frontmatter has name twice"],
    [
      "two descriptions",
      skillFile(["name: my-skill", "description: d", "description: e"]),
      "the frontmatter has description twice",
    ],
    ["no body", "---\nname: my-skill\ndescription: d\n---\n", "SKILL.md has no instructions after the frontmatter"],
    [
      "a body of blank lines",
      "---\nname: my-skill\ndescription: d\n---\n\n  \n\t\n",
      "SKILL.md has no instructions after the frontmatter",
    ],
  ])("refuses %s", (_, text, reason) => {
    expect(parseSkill("my-skill", text)).toBe(reason);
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
    expect(parseSkill(name, skillFile([`name: ${name}`, "description: d"]))).toBe(
      `name "${name}" must be 1 to 64 lowercase letters and digits, in groups joined by single hyphens`
    );
  });

  test.each([["a"], ["7"], ["skill2"], ["a-b-c"], ["2-fast"], ["a".repeat(64)]])("takes the name %s", name => {
    expect(parseSkill(name, skillFile([`name: ${name}`, "description: d"]))).toMatchObject({ name });
  });

  test("refuses a name that is not its directory's name", () => {
    expect(parseSkill("other-skill", VALID)).toBe('name "my-skill" is not the name of its directory, "other-skill"');
    // A file system that ignores case must not let a differently cased directory through.
    expect(parseSkill("My-Skill", VALID)).toBe('name "my-skill" is not the name of its directory, "My-Skill"');
  });

  test("takes a description of 1024 characters and refuses one of 1025", () => {
    const withDescription = (length: number) =>
      parseSkill("my-skill", skillFile(["name: my-skill", `description: ${"d".repeat(length)}`]));
    expect(withDescription(1)).toMatchObject({ description: "d" });
    expect(withDescription(1024)).toMatchObject({ description: "d".repeat(1024) });
    expect(withDescription(1025)).toBe("the description has 1025 characters, and at most 1024 are allowed");
  });

  test("counts the description's limit in characters, not in bytes", () => {
    // "é" is one character and two bytes in UTF-8.
    const withDescription = (length: number) =>
      parseSkill("my-skill", skillFile(["name: my-skill", `description: ${"é".repeat(length)}`]));
    expect(withDescription(1024)).toMatchObject({ description: "é".repeat(1024) });
    expect(withDescription(1025)).toBe("the description has 1025 characters, and at most 1024 are allowed");
  });

  test("counts an emoji in the description as one character, though it is two UTF-16 units", () => {
    const withDescription = (description: string) =>
      parseSkill("my-skill", skillFile(["name: my-skill", `description: ${description}`]));
    // 1024 characters, and 2048 in .length.
    expect(withDescription("😀".repeat(1024))).toMatchObject({ description: "😀".repeat(1024) });
    // 1024 characters, and 1025 in .length: the emoji alone must not put it over the limit.
    expect(withDescription("d".repeat(1023) + "😀")).toMatchObject({ description: "d".repeat(1023) + "😀" });
    // The message gives the count the limit is in, not 2050.
    expect(withDescription("😀".repeat(1025))).toBe(
      "the description has 1025 characters, and at most 1024 are allowed"
    );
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

  test("loads every skill, ordered by name whatever order they were created in", () => {
    for (const name of ["r-udf", "docs", "python-udf", "a2"]) addSkill(name);
    expect(loadSkills(dir)).toEqual({
      skills: ["a2", "docs", "python-udf", "r-udf"].map(name => ({
        name,
        description: `About ${name}.`,
        body: "# Guide\n\nDo it this way.",
      })),
      problems: [],
    });
  });

  test("leaves an invalid skill out with a problem that names its directory, and still loads the others", () => {
    addSkill("good");
    addSkill("no-name", skillFile(["description: d"]));
    addSkill("wrong-name", skillFile(["name: good", "description: d"]));
    addSkill("bare", "# Just a guide\n");
    const loaded = loadSkills(dir);
    expect(loaded.skills.map(skill => skill.name)).toEqual(["good"]);
    expect(loaded.problems).toEqual([
      'Skill "bare" is left out: SKILL.md does not start with a "---" line.',
      'Skill "no-name" is left out: the frontmatter has no name.',
      'Skill "wrong-name" is left out: name "good" is not the name of its directory, "wrong-name".',
    ]);
  });

  test("skips a directory with no SKILL.md, and a plain file, without a problem", () => {
    addSkill("good");
    mkdirSync(join(dir, "notes", "references"), { recursive: true });
    writeFileSync(join(dir, "notes", "references", "page.md"), "# A page\n", "utf8");
    writeFileSync(join(dir, "README.md"), VALID, "utf8");
    writeFileSync(join(dir, "SKILL.md"), VALID, "utf8");
    expect(loadSkills(dir)).toEqual({
      skills: [{ name: "good", description: "About good.", body: "# Guide\n\nDo it this way." }],
      problems: [],
    });
  });

  test("looks one level down only: a SKILL.md deeper than that is not a skill", () => {
    addSkill("good");
    mkdirSync(join(dir, "group", "nested"), { recursive: true });
    writeFileSync(join(dir, "group", "nested", "SKILL.md"), skillFile(["name: nested", "description: d"]), "utf8");
    // The same inside a skill's own folder, where it keeps its other files.
    mkdirSync(join(dir, "good", "references"));
    writeFileSync(
      join(dir, "good", "references", "SKILL.md"),
      skillFile(["name: references", "description: d"]),
      "utf8"
    );
    expect(loadSkills(dir)).toEqual({
      skills: [{ name: "good", description: "About good.", body: "# Guide\n\nDo it this way." }],
      problems: [],
    });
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
    expect(loadSkills(dir)).toEqual({
      skills: [{ name: "good", description: "About good.", body: "# Guide\n\nDo it this way." }],
      problems: [
        'Skill "lower" is left out: its file is named skill.md, and has to be named SKILL.md.',
        'Skill "mixed" is left out: its file is named Skill.MD, and has to be named SKILL.md.',
      ],
    });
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
      expect(loadSkills(dir)).toEqual({
        skills: ["good", "linked"].map(name => ({
          name,
          description: `About ${name}.`,
          body: "# Guide\n\nDo it this way.",
        })),
        problems: [],
      });
    });

    test("reports a link whose folder is gone, and still loads the others", () => {
      addSkill("good");
      const target = linkSkill("dangling");
      if (target === undefined) return;
      rmSync(target, { recursive: true, force: true });
      const loaded = loadSkills(dir);
      expect(loaded.skills.map(skill => skill.name)).toEqual(["good"]);
      expect(loaded.problems).toHaveLength(1);
      expect(loaded.problems[0]).toStartWith('Skill "dangling" is left out: its directory cannot be read (');
    });
  });

  test("reports a SKILL.md that cannot be read as a file, and still loads the others", () => {
    addSkill("good");
    mkdirSync(join(dir, "odd", "SKILL.md"), { recursive: true });
    const loaded = loadSkills(dir);
    expect(loaded.skills.map(skill => skill.name)).toEqual(["good"]);
    expect(loaded.problems).toHaveLength(1);
    expect(loaded.problems[0]).toStartWith('Skill "odd" is left out: SKILL.md cannot be read (');
  });

  test("finds nothing in an empty directory", () => {
    expect(loadSkills(dir)).toEqual({ skills: [], problems: [] });
  });

  test("answers a directory that does not exist with no skills and one problem, not an error", () => {
    const missing = join(dir, "missing");
    const loaded = loadSkills(missing);
    expect(loaded.skills).toEqual([]);
    expect(loaded.problems).toHaveLength(1);
    expect(loaded.problems[0]).toStartWith(`Cannot read the skills directory ${missing}: `);
  });

  test("answers a path that is a file the same way", () => {
    const file = join(dir, "skills.txt");
    writeFileSync(file, "not a directory", "utf8");
    const loaded = loadSkills(file);
    expect(loaded.skills).toEqual([]);
    expect(loaded.problems).toHaveLength(1);
    expect(loaded.problems[0]).toStartWith(`Cannot read the skills directory ${file}: `);
  });
});

/** The skills folder the service ships, found from this file and not through the loader. */
const SHIPPED_SKILLS_DIR = fileURLToPath(new URL("../../skills", import.meta.url));

describe("the shipped skills", () => {
  const { skills, problems } = loadSkills(SHIPPED_SKILLS_DIR);
  const bodyOf = (name: string): string => skills.find(skill => skill.name === name)?.body ?? "";
  const headingsOf = (body: string): string[] => body.split("\n").filter(line => line.startsWith("#"));
  const rulesOf = (body: string): string[] => {
    const lines = body.split("\n");
    return lines.slice(lines.indexOf("### Important Rules") + 1).filter(line => line !== "");
  };

  test("are the Python and R UDF guides, all valid", () => {
    expect(problems).toEqual([]);
    expect(skills.map(skill => skill.name)).toEqual(["python-udf", "r-udf"]);
  });

  test("each say in one line what they cover and when to load them", () => {
    for (const skill of skills) {
      expect(skill.description).not.toContain("\n");
      expect(skill.description).toMatch(/^How to write the code of an? (Python|R) UDF operator/);
      expect(skill.description).toMatch(/ Load it before you write or change an? (Python|R) UDF's code\.$/);
    }
  });

  test("have frontmatter that a full YAML parser reads the same way, as any other Agent Skills client would", () => {
    // The loader reads only a subset of YAML. A shipped file must stay inside it, so that, for
    // example, an unquoted description with ": " in it fails here and not in another client. The
    // frontmatter holds these two keys only: a description wrapped onto an unindented line reads as
    // a third key in YAML. A skill that adds an optional field, such as license, adds it here too.
    for (const skill of skills) {
      const text = readFileSync(join(SHIPPED_SKILLS_DIR, skill.name, "SKILL.md"), "utf8").replace(/\r\n/g, "\n");
      const frontmatter = text.slice("---\n".length, text.indexOf("\n---\n"));
      expect(Bun.YAML.parse(frontmatter)).toEqual({ name: skill.name, description: skill.description });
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
  let dir: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "texera-skills-"));
  });

  afterEach(() => {
    // Back to the shipped skills, which every other spec in the process reads.
    _resetSkillsForTests();
    rmSync(dir, { recursive: true, force: true });
  });

  const addSkill = (name: string) => {
    mkdirSync(join(dir, name), { recursive: true });
    writeFileSync(join(dir, name, "SKILL.md"), skillFile([`name: ${name}`, "description: d"]), "utf8");
  };

  /** A logger that keeps what getSkills logs with it. */
  const recordingLog = () => {
    const warned: string[] = [];
    const informed: unknown[][] = [];
    return {
      warned,
      informed,
      warn: (message: string) => void warned.push(message),
      info: (...line: unknown[]) => void informed.push(line),
    };
  };

  test("gives the shipped skills", () => {
    expect(getSkills()).toEqual(loadSkills(SHIPPED_SKILLS_DIR).skills);
    expect(getSkills().map(skill => skill.name)).toEqual(["python-udf", "r-udf"]);
  });

  test("reads the folder once, so every agent in the process gets the same list", () => {
    addSkill("first");
    _resetSkillsForTests(dir);
    const skills = getSkills();
    expect(skills.map(skill => skill.name)).toEqual(["first"]);
    // A skill added while the service runs does not change a prompt that is already cached.
    addSkill("added-later");
    expect(getSkills()).toBe(skills);
    _resetSkillsForTests(dir);
    expect(getSkills().map(skill => skill.name)).toEqual(["added-later", "first"]);
  });

  test("leaves an invalid skill out and keeps the valid ones", () => {
    addSkill("good");
    mkdirSync(join(dir, "bad"), { recursive: true });
    writeFileSync(join(dir, "bad", "SKILL.md"), "# No frontmatter\n", "utf8");
    _resetSkillsForTests(dir);
    expect(getSkills().map(skill => skill.name)).toEqual(["good"]);
  });

  test("logs a warning for each skill it leaves out, once and not on every call", () => {
    addSkill("good");
    for (const [name, text] of [
      ["bad", "# No frontmatter\n"],
      ["worse", skillFile(["name: worse"])],
    ]) {
      mkdirSync(join(dir, name), { recursive: true });
      writeFileSync(join(dir, name, "SKILL.md"), text, "utf8");
    }
    const log = recordingLog();
    _resetSkillsForTests(dir, log);
    expect(getSkills().map(skill => skill.name)).toEqual(["good"]);
    // Nothing else says why a skill the service ships is missing from the prompt.
    const warnings = [
      'Skill "bad" is left out: SKILL.md does not start with a "---" line.',
      'Skill "worse" is left out: the frontmatter has no description.',
    ];
    expect(log.warned).toEqual(warnings);
    expect(log.informed).toEqual([[{ skills: ["good"] }, "skills loaded"]]);
    getSkills();
    expect(log.warned).toEqual(warnings);
  });

  test("logs no warning when every skill is valid", () => {
    addSkill("first");
    addSkill("second");
    const log = recordingLog();
    _resetSkillsForTests(dir, log);
    getSkills();
    expect(log.warned).toEqual([]);
    // The same logger got the line that names the skills, so a warning would have reached it too.
    expect(log.informed).toEqual([[{ skills: ["first", "second"] }, "skills loaded"]]);
  });

  test("gives no skills, logs a warning, and does not throw, when the folder is missing", () => {
    const log = recordingLog();
    _resetSkillsForTests(join(dir, "missing"), log);
    expect(getSkills()).toEqual([]);
    expect(log.warned).toHaveLength(1);
    expect(log.warned[0]).toStartWith(`Cannot read the skills directory ${join(dir, "missing")}: `);
  });
});
