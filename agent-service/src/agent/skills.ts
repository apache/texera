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

// Skills are guides the agent loads only when a task needs them, so the system prompt holds one line
// per skill and not the guides themselves. They follow the Agent Skills format (agentskills.io): a
// folder per skill under agent-service/skills, with a SKILL.md that starts with YAML frontmatter
// (`name`, `description`) and continues with the instructions.

import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createLogger } from "../logger";

export interface Skill {
  /** What the agent loads the skill by. The same as the name of the skill's folder. */
  name: string;
  /** What the skill covers and when to load it. The system prompt lists it next to the name. */
  description: string;
  /** The instructions: SKILL.md without its frontmatter. This is what `load_skill` returns. */
  body: string;
}

export interface LoadedSkills {
  skills: Skill[];
  /** One line for each skill that was left out, or for a directory that could not be read. */
  problems: string[];
}

const SKILL_FILE = "SKILL.md";
const FRONTMATTER_DELIMITER = "---";
const MAX_NAME_LENGTH = 64;
const MAX_DESCRIPTION_LENGTH = 1024;
/** Lowercase letters and digits, in groups joined by single hyphens. */
const NAME_PATTERN = /^[a-z0-9]+(-[a-z0-9]+)*$/;
/** The frontmatter fields the loader reads. A skill may have others, which it ignores. */
const FIELDS = ["name", "description"] as const;

/**
 * Reads what is written after a key's colon, already trimmed. Gives the value and whether it was in
 * quotes, or why it cannot be read: the reason goes after the key's name in a problem line.
 */
function readValue(written: string): { value: string; quoted: boolean } | { problem: string } {
  const quote = written[0];
  if (quote === '"' || quote === "'") {
    const close = written.indexOf(quote, 1);
    if (close < 0) return { problem: "opens a quote it does not close on the same line" };
    // Only a comment may follow the closing quote. Anything else is a value YAML reads another way,
    // such as one with an escaped quote in it.
    if (!/^(\s+#.*)?$/.test(written.slice(close + 1))) return { problem: "has text after its closing quote" };
    return { value: written.slice(1, close), quoted: true };
  }
  if (quote === "|" || quote === ">") return { problem: "is a YAML block scalar, write its value on one line" };
  // Without quotes, a # at the start or after white space begins a comment. The pattern takes one
  // white space character and trimEnd the others: with \s+ a long run of spaces is tried from each
  // of its spaces, which takes seconds.
  return { value: written.replace(/(^|\s)#.*$/, "").trimEnd(), quoted: false };
}

/**
 * Parses one SKILL.md. Returns the skill, or a one-line reason it is not valid.
 *
 * The frontmatter is not read as full YAML, which would take a dependency for two fields. It is read
 * as a small subset of YAML, top-level `key: value` lines, and the common ways a line could be
 * misread are refused:
 * - A value is on its key's line. It is plain text, or text in one pair of quotes, which is taken as
 *   written between them: no escape is processed, and a quote of the same kind inside is refused.
 *   A `#` after white space starts a comment, which is left out.
 * - A block scalar (`|` or `>`), a value that continues on an indented line, and a quote that does
 *   not close on its line are refused.
 * - A key with nothing after its colon opens a block, such as `metadata:` with its entries or a key
 *   with a list. The indented lines under it are skipped, so a nested `name` is not the skill's
 *   name. `name` and `description` themselves need a value on their own line.
 * - Blank lines and comment lines are skipped, and every key but `name` and `description` is ignored.
 *
 * Some lines are still read differently from YAML and taken as written here, such as a plain value
 * that starts with `!`, `&` or `*` (a tag, an anchor or an alias in YAML), a plain `null` or `~`, a
 * backslash escape inside double quotes, and a plain value containing `: `, which YAML rejects. A
 * test in skills.spec.ts also reads every shipped SKILL.md with a full YAML parser, so the shipped
 * files cannot depend on these differences.
 */
export function parseSkill(dirName: string, text: string): Skill | string {
  // The body's line endings must not depend on how the file was checked out: the model reads it,
  // and a provider's prompt cache compares bytes.
  const lines = text
    .replace(/^\uFEFF/, "")
    .replace(/\r\n/g, "\n")
    .split("\n");
  if (lines[0].trimEnd() !== FRONTMATTER_DELIMITER) {
    return `${SKILL_FILE} does not start with a "${FRONTMATTER_DELIMITER}" line`;
  }
  const end = lines.findIndex((line, index) => index > 0 && line.trimEnd() === FRONTMATTER_DELIMITER);
  if (end < 0) return `the frontmatter has no closing "${FRONTMATTER_DELIMITER}" line`;

  const fields = new Map<string, string>();
  // The top-level key read last, and whether it opened a block: nothing was written after its colon.
  let lastKey: string | undefined;
  let lastKeyOpensBlock = false;
  for (const line of lines.slice(1, end)) {
    if (line.trim() === "" || line.trimStart().startsWith("#")) continue;
    if (/^\s/.test(line)) {
      if (lastKey === undefined) return `frontmatter line "${line}" is indented under no key`;
      // Under a key that has a value, an indented line is the rest of that value.
      if (!lastKeyOpensBlock) return `${lastKey} continues on the next line, write its value on one line`;
      continue;
    }
    const colon = line.indexOf(":");
    if (colon < 0) return `frontmatter line "${line}" is not "key: value"`;
    const key = line.slice(0, colon).trim();
    const read = readValue(line.slice(colon + 1).trim());
    if ("problem" in read) return `${key} ${read.problem}`;
    if (fields.has(key)) return `the frontmatter has ${key} twice`;
    fields.set(key, read.value);
    lastKey = key;
    lastKeyOpensBlock = !read.quoted && read.value === "";
  }
  for (const field of FIELDS) {
    if (!fields.get(field)?.trim()) return `the frontmatter has no ${field}`;
  }

  const name = fields.get("name")!;
  if (name.length > MAX_NAME_LENGTH || !NAME_PATTERN.test(name)) {
    return `name "${name}" must be 1 to ${MAX_NAME_LENGTH} lowercase letters and digits, in groups joined by single hyphens`;
  }
  if (name !== dirName) return `name "${name}" is not the name of its directory, "${dirName}"`;

  const description = fields.get("description")!;
  // The limit is in characters, so code points are counted: .length gives 2 for most emoji.
  const descriptionLength = [...description].length;
  if (descriptionLength > MAX_DESCRIPTION_LENGTH) {
    return `the description has ${descriptionLength} characters, and at most ${MAX_DESCRIPTION_LENGTH} are allowed`;
  }

  const body = lines
    .slice(end + 1)
    .join("\n")
    .trim();
  if (body === "") return `${SKILL_FILE} has no instructions after the frontmatter`;

  return { name, description, body };
}

const errorMessage = (error: unknown): string => (error instanceof Error ? error.message : String(error));

/**
 * Reads every `<dir>/<sub>/SKILL.md`. An invalid skill is left out, with a problem line that names
 * its directory, and the others still load. A directory that cannot be read gives no skills and one
 * problem line: the service runs without skills rather than not at all.
 *
 * A skill's directory may be a link to one. Its file has to be named exactly `SKILL.md`: the name
 * is looked up in the directory's listing and not opened by path, since a file system that ignores
 * case would also open `skill.md`, and the skill would then load on one machine and not on another.
 *
 * The skills come sorted by name, whatever order the file system lists them in. The system prompt
 * lists them in this order, and a provider's prompt cache needs the same bytes from every process.
 */
export function loadSkills(dir: string): LoadedSkills {
  let entries: string[];
  try {
    entries = readdirSync(dir).sort();
  } catch (error) {
    return { skills: [], problems: [`Cannot read the skills directory ${dir}: ${errorMessage(error)}`] };
  }

  const skills: Skill[] = [];
  const problems: string[] = [];
  const leaveOut = (sub: string, reason: string) => problems.push(`Skill "${sub}" is left out: ${reason}.`);
  for (const sub of entries) {
    let files: string[];
    try {
      // statSync follows a link, so a link to a directory counts as one. A plain file is not a skill.
      if (!statSync(join(dir, sub)).isDirectory()) continue;
      files = readdirSync(join(dir, sub));
    } catch (error) {
      leaveOut(sub, `its directory cannot be read (${errorMessage(error)})`);
      continue;
    }
    if (!files.includes(SKILL_FILE)) {
      const misnamed = files.find(file => file.toLowerCase() === SKILL_FILE.toLowerCase());
      if (misnamed) leaveOut(sub, `its file is named ${misnamed}, and has to be named ${SKILL_FILE}`);
      // A directory with no SKILL.md at all is not a skill.
      continue;
    }
    let parsed: Skill | string;
    try {
      parsed = parseSkill(sub, readFileSync(join(dir, sub, SKILL_FILE), "utf8"));
    } catch (error) {
      parsed = `${SKILL_FILE} cannot be read (${errorMessage(error)})`;
    }
    if (typeof parsed === "string") leaveOut(sub, parsed);
    else skills.push(parsed);
  }
  // A valid skill has its directory's name, so the skills are already in name order.
  return { skills, problems };
}

/** agent-service/skills, next to src. The Docker image copies it to the same place. */
const SHIPPED_SKILLS_DIR = fileURLToPath(new URL("../../skills", import.meta.url));

/** What getSkills logs with: the two methods of the service's logger that it calls. */
interface SkillsLog {
  warn(message: string): void;
  info(fields: object, message: string): void;
}

const serviceLog: SkillsLog = createLogger("Skills");

let skillsDir = SHIPPED_SKILLS_DIR;
let log = serviceLog;
let shippedSkills: readonly Skill[] | undefined;

/**
 * The skills shipped in agent-service/skills, read once per process and shared by every agent. A
 * skill does not change while the service runs, so the system prompt and the `load_skill` tool of
 * every agent agree on the list.
 */
export function getSkills(): readonly Skill[] {
  if (shippedSkills === undefined) {
    const { skills, problems } = loadSkills(skillsDir);
    for (const problem of problems) log.warn(problem);
    log.info({ skills: skills.map(skill => skill.name) }, "skills loaded");
    shippedSkills = skills;
  }
  return shippedSkills;
}

/**
 * Test-only: forgets the skills read so far, and reads the next ones from `dir`. A test that checks
 * what is logged passes its own `logger`.
 */
export function _resetSkillsForTests(dir: string = SHIPPED_SKILLS_DIR, logger: SkillsLog = serviceLog): void {
  skillsDir = dir;
  log = logger;
  shippedSkills = undefined;
}
