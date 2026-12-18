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
import type { Logger } from "pino";
import { z } from "zod";
import { createLogger } from "../logger";

export interface Skill {
  /** What the agent loads the skill by. The same as the name of the skill's folder. */
  name: string;
  /** What the skill covers and when to load it, on one line. The system prompt lists it as it is. */
  description: string;
  /** The instructions: SKILL.md without its frontmatter. This is what `load_skill` returns. */
  body: string;
}

/** Why a skill's folder gives no skill. `kind` says which rule of the format it breaks. */
export class SkillError extends Error {
  constructor(
    readonly kind: "file-name" | "frontmatter" | "yaml" | "field" | "name-mismatch" | "empty-body",
    message: string,
    options?: ErrorOptions
  ) {
    super(message, options);
    this.name = "SkillError";
  }
}

const SKILL_FILE = "SKILL.md";
const FRONTMATTER_DELIMITER = "---";
const MAX_NAME_LENGTH = 64;
const MAX_DESCRIPTION_LENGTH = 1024;
/** Lowercase letters and digits, in groups joined by single hyphens. */
const NAME_PATTERN = /^[a-z0-9]+(-[a-z0-9]+)*$/;

/**
 * The two frontmatter fields the loader reads. A skill may have other keys, which are dropped.
 *
 * YAML reads some plain values as something other than text, such as `123`, `true` and `null`. The
 * schema refuses those and does not turn them into text, which could differ from what the file
 * says: `1e3` would become "1000".
 */
const Frontmatter = z.object({
  // The name is not trimmed: it has to be its directory's name as it is written.
  name: z
    .string()
    .max(MAX_NAME_LENGTH)
    .regex(NAME_PATTERN, "has to be lowercase letters and digits, in groups joined by single hyphens"),
  description: z
    .string()
    // A description in a block (`>` or `|`) comes with the line break that ends the block.
    .trim()
    .min(1, "has to say what the skill covers")
    // The limit is in characters, so code points are counted: .length gives 2 for most emoji.
    .refine(text => [...text].length <= MAX_DESCRIPTION_LENGTH, {
      message: `has to be at most ${MAX_DESCRIPTION_LENGTH} characters`,
    })
    // A description may be written over several lines. It is put on one line here, once, so that
    // whatever lists it can print it as it is.
    .transform(text => text.replace(/\s+/g, " ")),
});

/**
 * Parses one SKILL.md, and throws a SkillError when it is not a valid skill.
 *
 * Bun's YAML parser reads the frontmatter, so a value may be written in any way YAML has for text:
 * plain, in quotes, or over several lines. Of a key written twice, the parser keeps the last.
 */
export function parseSkill(dirName: string, text: string): Skill {
  // The body's line endings must not depend on how the file was checked out: the model reads it,
  // and a provider's prompt cache compares bytes.
  const lines = text
    .replace(/^\uFEFF/, "")
    .replace(/\r\n/g, "\n")
    .split("\n");
  if (lines[0].trimEnd() !== FRONTMATTER_DELIMITER) {
    throw new SkillError("frontmatter", `${SKILL_FILE} does not start with a "${FRONTMATTER_DELIMITER}" line`);
  }
  const end = lines.findIndex((line, index) => index > 0 && line.trimEnd() === FRONTMATTER_DELIMITER);
  if (end < 0) {
    throw new SkillError("frontmatter", `the frontmatter has no closing "${FRONTMATTER_DELIMITER}" line`);
  }

  let yaml: unknown;
  try {
    yaml = Bun.YAML.parse(lines.slice(1, end).join("\n"));
  } catch (cause) {
    throw new SkillError("yaml", "the frontmatter is not valid YAML", { cause });
  }
  const frontmatter = Frontmatter.safeParse(yaml);
  if (!frontmatter.success) {
    // An issue with no path is about the frontmatter as a whole: it is empty, or not a mapping.
    const { path, message } = frontmatter.error.issues[0];
    throw path.length === 0
      ? new SkillError("frontmatter", `the frontmatter has to be a mapping of keys to values (${message})`)
      : new SkillError("field", `${path.join(".")}: ${message}`);
  }
  const { name, description } = frontmatter.data;
  if (name !== dirName) {
    throw new SkillError("name-mismatch", `name "${name}" is not the name of its directory, "${dirName}"`);
  }

  const body = lines
    .slice(end + 1)
    .join("\n")
    .trim();
  if (body === "") throw new SkillError("empty-body", `${SKILL_FILE} has no instructions after the frontmatter`);

  return { name, description, body };
}

const serviceLog = createLogger("Skills");

/**
 * Reads every `<dir>/<sub>/SKILL.md`. A skill that is not valid or cannot be read is left out with
 * a warning that names its directory, and the others still load. A directory that cannot be read
 * gives no skills and one warning: the service runs without skills rather than not at all.
 *
 * A skill's directory may be a link to one. Its file has to be named exactly `SKILL.md`: the name
 * is looked up in the directory's listing and not opened by path, since a file system that ignores
 * case would also open `skill.md`, and the skill would then load on one machine and not on another.
 *
 * The skills come sorted by name, whatever order the file system lists them in. The system prompt
 * lists them in this order, and a provider's prompt cache needs the same bytes from every process.
 */
export function loadSkills(dir: string, log: Pick<Logger, "warn"> = serviceLog): Skill[] {
  let entries: string[];
  try {
    entries = readdirSync(dir).sort();
  } catch (err) {
    log.warn({ dir, err }, "cannot read the skills directory");
    return [];
  }

  const skills: Skill[] = [];
  for (const sub of entries) {
    try {
      // statSync follows a link, so a link to a directory counts as one. A plain file is not a skill.
      if (!statSync(join(dir, sub)).isDirectory()) continue;
      const files = readdirSync(join(dir, sub));
      if (!files.includes(SKILL_FILE)) {
        const misnamed = files.find(file => file.toLowerCase() === SKILL_FILE.toLowerCase());
        // A directory with no SKILL.md at all is not a skill.
        if (misnamed === undefined) continue;
        throw new SkillError("file-name", `its file is named ${misnamed}, and has to be named ${SKILL_FILE}`);
      }
      skills.push(parseSkill(sub, readFileSync(join(dir, sub, SKILL_FILE), "utf8")));
    } catch (err) {
      log.warn({ skill: sub, err }, "skill left out");
    }
  }
  // A valid skill has its directory's name, so the skills are already in name order.
  return skills;
}

/** agent-service/skills, next to src. The Docker image copies it to the same place. */
const SHIPPED_SKILLS_DIR = fileURLToPath(new URL("../../skills", import.meta.url));

let shippedSkills: readonly Skill[] | undefined;

/**
 * The skills shipped in agent-service/skills, read once per process. The service reads them when it
 * starts, so a skill that is left out is in the startup log. A skill does not change while the
 * service runs, so every agent gets the same list.
 */
export function getSkills(): readonly Skill[] {
  if (shippedSkills === undefined) {
    shippedSkills = loadSkills(SHIPPED_SKILLS_DIR);
    serviceLog.info({ skills: shippedSkills.map(skill => skill.name) }, "skills loaded");
  }
  return shippedSkills;
}
