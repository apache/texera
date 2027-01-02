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

// How the agent reads a skill. The system prompt holds one line per skill, its name and what it
// covers. `load_skill` returns the skill's guide when a task needs it, and then, one at a time, the
// files the guide names.

import { tool } from "ai";
import { z } from "zod";
import type { Skill } from "../skills";
import { createErrorResult } from "./tools-utility";

export const TOOL_NAME_LOAD_SKILL = "load_skill";

/** Call it with at least one skill: with none there is nothing to load, and the agent leaves the tool out. */
export function createLoadSkillTool(skills: readonly Skill[]) {
  const names = skills.map(skill => skill.name);
  return tool({
    // When to load a skill is said once, in the Skills section of the system prompt.
    description: "Return the guide of the skill with this name or, given a file, one of the files its guide names.",
    inputSchema: z.object({
      // The names are the schema, so the model is offered only skills that exist.
      name: z
        .enum(names as [string, ...string[]])
        .describe("The skill's name, as the Skills section of the system prompt lists it."),
      // Null and an empty text count as absent: some models send them for an argument they leave out.
      file: z
        .string()
        .nullish()
        .describe("The path of a file the skill's guide names, as the guide writes it. Leave it out for the guide."),
    }),
    execute: async ({ name, file }) => {
      const skill = skills.find(candidate => candidate.name === name);
      if (!skill) return createErrorResult(`No such skill: ${name}. The skills are: ${names.join(", ")}.`);
      if (!file) return skill.body;
      // The files were read when the service started. A path is only looked up among them and never
      // opened, so no path leads out of the skill.
      const text = skill.files?.get(file);
      if (text !== undefined) return text;
      const paths = [...(skill.files?.keys() ?? [])];
      return createErrorResult(
        paths.length > 0
          ? `No such file in ${name}: ${file}. Its files are: ${paths.join(", ")}.`
          : `${name} has no files, only its guide. Call ${TOOL_NAME_LOAD_SKILL} with its name alone.`
      );
    },
  });
}
