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
// (`name`, `description`) and continues with the instructions. The loading is the one the AI SDK's
// guide to the format describes (ai-sdk.dev/cookbook/guides/agent-skills): the frontmatter is read
// at startup, the prompt lists each name and description, and a tool returns the instructions.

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
 * Ends the reason for frontmatter the parser cannot read. The parser's message names no line and
 * no key, so the reason adds what is wrong in most such files. It says "most often" because it is
 * not taken from the error: it is the same whatever the parser threw.
 */
const QUOTING_HINT =
  "most often a value needs quotes, because it has a colon and a space in it or starts with a character such as [, {, @ or a backtick";

/**
 * Parses one SKILL.md. Returns the skill, or a one-line reason it is not valid.
 *
 * Bun's YAML parser reads the frontmatter, so a value may be written in any way YAML has for text:
 * plain, in quotes, or over several lines. YAML also reads some plain values as something other
 * than text, such as `123`, `true` and `null`. Those are refused for `name` and `description` and
 * not turned into text, which could differ from what the file says: `1e3` would become "1000".
 * Every other key is ignored, whatever it holds. Of a key written twice, the parser keeps the last.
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

  let frontmatter: unknown;
  try {
    frontmatter = Bun.YAML.parse(lines.slice(1, end).join("\n"));
  } catch (error) {
    // Whatever the parser throws becomes this skill's reason, so that one file cannot stop the
    // other skills or the service: text that is not YAML, and also a failure of the parser itself.
    // The message goes into a problem line, so a line break in it is made a space.
    return `the frontmatter cannot be read (${errorMessage(error).replace(/\s+/g, " ")}): ${QUOTING_HINT}`;
  }
  // With no key in it, only blank lines or comments, the frontmatter parses to null.
  if (frontmatter === null) return "the frontmatter is empty";
  if (typeof frontmatter !== "object" || Array.isArray(frontmatter)) {
    return "the frontmatter is not a mapping of keys to values";
  }

  const fields = new Map<string, string>();
  for (const field of FIELDS) {
    const value = (frontmatter as Record<string, unknown>)[field];
    // A key with nothing after its colon has the value null.
    if (value === undefined || value === null) return `the frontmatter has no ${field}`;
    if (typeof value === "object") {
      return `${field} is a ${Array.isArray(value) ? "list" : "mapping"}, and has to be text`;
    }
    if (typeof value !== "string") {
      return `${field} is the ${typeof value} ${value}, and has to be text: write it in quotes`;
    }
    if (value.trim() === "") return `the frontmatter has no ${field}`;
    fields.set(field, value);
  }

  // The name is not trimmed: it has to be its directory's name as it is written, and the pattern
  // refuses white space. A name in a block ends with a line break, which JSON.stringify writes as
  // \n in the reason and not as a break in it.
  const name = fields.get("name")!;
  if (name.length > MAX_NAME_LENGTH || !NAME_PATTERN.test(name)) {
    return `name ${JSON.stringify(name)} must be 1 to ${MAX_NAME_LENGTH} lowercase letters and digits, in groups joined by single hyphens`;
  }
  if (name !== dirName) return `name "${name}" is not the name of its directory, "${dirName}"`;

  // A description in a block (`>` or `|`) comes with the line break that ends the block.
  const description = fields.get("description")!.trim();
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
