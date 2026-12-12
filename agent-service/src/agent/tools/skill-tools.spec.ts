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

import { describe, expect, test } from "bun:test";
import { parseSkill, type Skill } from "../skills";
import { createLoadSkillTool, TOOL_NAME_LOAD_SKILL } from "./skill-tools";

const SKILLS: Skill[] = [
  { name: "python-udf", description: "How to write a Python UDF.", body: "# Python UDF Guide\n\nYield tuples." },
  { name: "r-udf", description: "How to write an R UDF.", body: "# R UDF Guide\n\nReturn a data frame." },
];

const run = async (agentTool: any, args: Record<string, unknown>) =>
  agentTool.execute(args, { toolCallId: "test-call", messages: [] });

describe("load_skill", () => {
  const loadSkill = createLoadSkillTool(SKILLS);
  const inputSchema = loadSkill.inputSchema as any;

  test("is named load_skill", () => {
    expect(TOOL_NAME_LOAD_SKILL).toBe("load_skill");
  });

  test("returns the body of the skill it is asked for, and of no other", async () => {
    expect(await run(loadSkill, { name: "python-udf" })).toBe("# Python UDF Guide\n\nYield tuples.");
    expect(await run(loadSkill, { name: "r-udf" })).toBe("# R UDF Guide\n\nReturn a data frame.");
  });

  test("returns the instructions without the frontmatter of the file they came from", async () => {
    const file = [
      "---",
      "# Licensed to the Apache Software Foundation (ASF) under one",
      "name: python-udf",
      'description: "How to write a Python UDF: the APIs and the rules."',
      "---",
      "",
      "# Python UDF Guide",
      "",
      "Yield tuples.",
      "",
    ].join("\n");
    const skill = parseSkill("python-udf", file) as Skill;
    expect(await run(createLoadSkillTool([skill]), { name: "python-udf" })).toBe("# Python UDF Guide\n\nYield tuples.");
  });

  test("takes the name of a skill it holds", () => {
    expect(inputSchema.safeParse({ name: "python-udf" }).success).toBe(true);
    expect(inputSchema.safeParse({ name: "r-udf" }).success).toBe(true);
  });

  test("takes an input with a field it does not know, and drops the field", () => {
    // A model that adds a field of its own still gets the guide.
    expect(inputSchema.safeParse({ name: "r-udf", reason: "to write R code" })).toEqual({
      success: true,
      data: { name: "r-udf" },
    });
  });

  test.each([
    ["a name that is not a skill", { name: "java-udf" }],
    ["a name in another case", { name: "Python-UDF" }],
    ["an empty name", { name: "" }],
    ["no name", {}],
    ["a name that is not a string", { name: 1 }],
    ["a list of names", { name: ["python-udf", "r-udf"] }],
  ])("refuses %s", (_, input) => {
    expect(inputSchema.safeParse(input).success).toBe(false);
  });

  test("names the skills that exist when it refuses a name", () => {
    const refused = inputSchema.safeParse({ name: "java-udf" });
    const message = refused.error.issues.map((issue: any) => issue.message).join("\n");
    expect(message).toContain("python-udf");
    expect(message).toContain("r-udf");
  });

  test("answers with an error, not a thrown one, when a name gets past the schema", async () => {
    // An error result, as every other tool gives.
    expect(await run(loadSkill, { name: "java-udf" })).toBe(
      "[ERROR] No such skill: java-udf. The skills are: python-udf, r-udf."
    );
  });

  test("says where the skills are listed, when to load one, and to load each one once", () => {
    // The same instruction as the Skills section of the system prompt gives, in the same words.
    expect(loadSkill.description).toBe(
      "Load a skill: a guide for one kind of task, listed with its name in the Skills section of the system " +
        "prompt. When a task matches a skill's line there, load it before you act; the guide then stays in the " +
        "conversation, so load each skill once."
    );
    expect(inputSchema.shape.name.description).toContain("Skills section of the system prompt");
  });

  test("offers only the skills it was built with", () => {
    const onlyR = createLoadSkillTool([SKILLS[1]]).inputSchema as any;
    expect(onlyR.safeParse({ name: "r-udf" }).success).toBe(true);
    expect(onlyR.safeParse({ name: "python-udf" }).success).toBe(false);
  });
});
