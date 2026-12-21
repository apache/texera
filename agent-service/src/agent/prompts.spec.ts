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
import { buildSystemPrompt } from "./prompts";
import { getSkills, type Skill } from "./skills";

describe("buildSystemPrompt", () => {
  const prompt = buildSystemPrompt(getSkills());

  test("sends the model to the two operator tools, and describes no operator type itself", () => {
    expect(prompt).toContain("`list_operator_types` names every operator type");
    expect(prompt).toContain("`get_operator_schema` gives the properties");
    // Neither a line per type nor a schema: both used to be written here. The Skills section is
    // left out of the check, since a skill with a one-word name has a line of the same shape.
    expect(buildSystemPrompt([])).not.toMatch(/^- [A-Za-z][A-Za-z0-9]*: /m);
    expect(prompt).not.toContain("```json");
    expect(prompt).not.toContain("{{");
  });

  test("stays within its budget, so no list of types or schemas grows back into it", () => {
    // The prompt was 27 KB with the schemas of 18 operator types in it, and 219 KB with all of them.
    // The two UDF guides were another 3.8 KB of it, until they became skills.
    expect(new TextEncoder().encode(prompt).length).toBeLessThan(6_500);
  });

  test("holds no UDF guide: each is a skill the model loads when it needs it", () => {
    expect(prompt).not.toContain("UDF Guide");
    expect(prompt).not.toContain("class ProcessTupleOperator");
    expect(prompt).not.toContain("class ProcessTableOperator");
    expect(prompt).not.toContain("coro::generator");
    expect(prompt).not.toContain("### Important Rules");
    expect(prompt).not.toContain("```python");
    expect(prompt).not.toContain("```r");
    // No skill's instructions are in the prompt, only its line.
    for (const skill of getSkills()) expect(prompt).not.toContain(skill.body);
  });

  test("ends with the Skills section: how to load a skill, then one line per shipped skill, by name", () => {
    const skills = getSkills();
    expect(skills.map(skill => skill.name)).toEqual(["python-udf", "r-udf"]);
    const section = prompt.slice(prompt.indexOf("## Skills\n"));
    expect(section).toBe(
      "## Skills\n\n" +
        "A skill is a guide for one kind of task. When a task matches a skill's line below, call `load_skill` " +
        "with its name before you act; the guide then stays in the conversation, so load each skill once.\n" +
        `- python-udf: ${skills[0].description}\n` +
        `- r-udf: ${skills[1].description}\n`
    );
    expect(section).toContain("- python-udf: How to write the code of a Python UDF operator");
    expect(section).toContain("- r-udf: How to write the code of an R UDF operator");
    // The section comes once, after everything else, under a blank line.
    expect(prompt.split("## Skills").length).toBe(2);
    expect(prompt).toContain("types you have not used yet.\n\n## Skills\n");
  });

  test("lists the skills it is given, one line each in the order given", () => {
    const skills: Skill[] = [
      { name: "b-skill", description: "Covers b. Load it before b.", body: "BODY-B" },
      { name: "a-skill", description: "Covers a.", body: "BODY-A" },
    ];
    const listed = buildSystemPrompt(skills);
    expect(listed).toEndWith(
      "so load each skill once.\n- b-skill: Covers b. Load it before b.\n- a-skill: Covers a.\n"
    );
    expect(listed).not.toContain("BODY-A");
    expect(listed).not.toContain("BODY-B");
    expect(listed).not.toContain("python-udf");
    // Everything before the section is the same whatever the skills are.
    expect(listed.slice(0, listed.indexOf("## Skills"))).toBe(prompt.slice(0, prompt.indexOf("## Skills")));
  });

  test("lists a description as the skill holds it, with its backticks, markdown and spaces", () => {
    // The loader puts a description on one line, so the prompt does not clean it again.
    const listed = buildSystemPrompt([
      { name: "a-skill", description: "Covers `yield`  and **tables**.", body: "BODY-A" },
    ]);
    expect(listed).toEndWith("so load each skill once.\n- a-skill: Covers `yield`  and **tables**.\n");
  });

  test("says nothing about skills when there are none: no section, no load_skill, no principle", () => {
    const bare = buildSystemPrompt([]);
    expect(bare).not.toContain("## Skills");
    expect(bare).not.toContain("load_skill");
    // Nothing in it points at a skill, so nothing points at something that is not there.
    expect(bare).not.toMatch(/skill/i);
    expect(bare).toBe(prompt.slice(0, prompt.indexOf("\n## Skills")));
    expect(bare).toEndWith("types you have not used yet.\n");
  });

  test("holds no principle that sends the model to documentation, which no tool loads", () => {
    expect(prompt).not.toContain("Read documentation first");
    expect(prompt).not.toMatch(/load documentation/i);
    // No principle stands in for it: the Skills section itself says when to load a skill.
    expect(prompt).not.toContain("Load the skill first");
    expect(prompt.slice(0, prompt.indexOf("## Skills"))).not.toMatch(/skill/i);
    // The other ten principles are as they were, and the two around the removed one now meet.
    expect(prompt.match(/^- \*\*.+?\*\*: /gm)).toHaveLength(10);
    expect(prompt).toContain(
      "- **Build incrementally**: Link new operators to existing ones. Never recreate data already in the workflow.\n" +
        "- **Refine or fix operator in place by modifying operators**: "
    );
  });

  test("sends the model to the read tools for the workflow, and gives no format for the conversation", () => {
    // The conversation reaches the model as native messages and nothing else is written into it, so
    // the prompt describes only what get_workflow returns.
    expect(prompt).toContain("## Reading the Workflow");
    expect(prompt).toContain("Call `get_workflow` to see it");
    expect(prompt).toContain("### Operator `<operator_id>` (<operator_type>)");
    expect(prompt).toContain("Result: <whether the operator has a result, see below>");
    expect(prompt).toContain("`outdated, ...` when the operator or one it reads from changed after its last execution");
    expect(prompt).toContain("`get_operator_result` returns an operator's latest result");
    expect(prompt).not.toContain("Current Dataflow");
    expect(prompt).not.toContain("## Context Format");
    expect(prompt).not.toContain("# Completed Tasks");
    expect(prompt).not.toContain("# Ongoing Task");
    expect(prompt).not.toContain("### Turn");
  });

  test("sends the model to get_execution for an execution it did not start", () => {
    expect(prompt).toContain("## Executions");
    expect(prompt).toContain("`get_execution` returns its current or last execution there, whoever started it");
    expect(prompt).toContain("It executes nothing and returns no records.");
  });
});
