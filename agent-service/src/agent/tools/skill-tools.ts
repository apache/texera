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
// covers, and `load_skill` returns the skill's guide when a task needs it.

import { tool } from "ai";
import { z } from "zod";
import type { Skill } from "../skills";
import { createErrorResult } from "./tools-utility";

export const TOOL_NAME_LOAD_SKILL = "load_skill";

/** Call it with at least one skill: with none there is nothing to load, and the agent leaves the tool out. */
export function createLoadSkillTool(skills: readonly Skill[]) {
  const names = skills.map(skill => skill.name);
  return tool({
    description:
      "Load a skill: a guide for one kind of task, listed with its name in the Skills section of the system " +
      "prompt. When a task matches a skill's line there, load it before you act; the guide then stays in the " +
      "conversation, so load each skill once.",
    inputSchema: z.object({
      // The names are the schema, so the model is offered only skills that exist.
      name: z
        .enum(names as [string, ...string[]])
        .describe("The skill's name, as the Skills section of the system prompt lists it."),
    }),
    execute: async ({ name }) => {
      const skill = skills.find(candidate => candidate.name === name);
      if (!skill) return createErrorResult(`No such skill: ${name}. The skills are: ${names.join(", ")}.`);
      return skill.body;
    },
  });
}
