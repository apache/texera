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

import { afterEach, beforeEach, describe, expect, spyOn, test } from "bun:test";
import { TexeraAgent } from "./texera-agent";
import { buildSystemPrompt } from "./prompts";
import { AgentState, INITIAL_STEP_ID, type ReActStep } from "../types/agent";
import { MockLanguageModelV4 } from "ai/test";
import { WorkflowSystemMetadata } from "./util/workflow-system-metadata";
import { OperatorState, type OperatorExecutionSummary, type Tuple } from "../types/execution";
import { getSkills, type Skill } from "./skills";
import { DocsPages, getDocsPages } from "./docs-pages";

/**
 * The documentation every agent here reads: one page held in memory, so no test depends on
 * TEXERA_DOCS_DIR of the machine it runs on, or on the wording of a page of the repository.
 */
const docsPages = new DocsPages([
  {
    path: "overview",
    title: "Overview",
    description: "What Texera is",
    body: "\nTexera runs workflows of operators.\n\n## Datasets\n\nA dataset holds files.\n",
  },
]);

/**
 * These tests cover the agent's bookkeeping — the ReAct step tree, settings, and client set — which
 * `sendMessage` maintains but which is entirely separate from talking to a model. The constructor
 * only stores the model reference, so a placeholder is enough to build a real agent.
 */
function makeAgent(): TexeraAgent {
  return new TexeraAgent({
    model: {} as any,
    modelType: "test-model",
    agentId: "agent-1",
    agentName: "Agent 1",
    userToken: "user-token",
    ownerUid: 1,
    docsPages,
  });
}

function makeStep(id: string, parentId: string | undefined, extra: Partial<ReActStep> = {}): ReActStep {
  return {
    id,
    parentId,
    messageId: "msg-1",
    stepId: 0,
    timestamp: 0,
    role: "agent",
    content: "",
    isBegin: false,
    isEnd: false,
    ...extra,
  };
}

/** `addStep` and `head` are the agent's own internals; sendMessage is the only public writer. */
function addStep(agent: TexeraAgent, step: ReActStep): void {
  (agent as any).addStep(step);
}

function setHead(agent: TexeraAgent, id: string): void {
  (agent as any).head = id;
}

/** A step whose tool call reported a result, as the LLM loop would record it. */
function toolStep(id: string, toolName: string, output: unknown, isError = false): ReActStep {
  return makeStep(id, INITIAL_STEP_ID, {
    toolCalls: [{ toolName, toolCallId: "call-1", input: {} }],
    toolResults: [{ toolCallId: "call-1", output, isError }],
  });
}

/** An engine-style Tuple (all-string schema) built from a column->value record. */
function recordToTuple(row: Record<string, unknown>): Tuple {
  return {
    schema: { attributes: Object.keys(row).map(name => ({ attributeName: name, attributeType: "string" })) },
    fields: Object.values(row),
  };
}

/** A completed operator whose sampled rows are `rows`, indexed from 0 — the shape the execution
 *  adapter produces, so a cached result can be seeded without a backend call. */
function completedSummary(rows: Record<string, unknown>[]): OperatorExecutionSummary {
  return {
    state: OperatorState.COMPLETED,
    errorMessages: [],
    resultSummary: {
      resultMode: { type: "PaginationMode" },
      sampleTuples: rows.map((row, i) => [i, recordToTuple(row)] as const),
      totalTuplesCount: rows.length,
    },
  };
}

describe("TexeraAgent", () => {
  let agent: TexeraAgent;

  beforeEach(() => {
    agent = makeAgent();
  });

  describe("construction", () => {
    test("starts available, at the initial step, with no steps of its own", () => {
      expect(agent.getState()).toBe(AgentState.AVAILABLE);
      expect(agent.getHead()).toBe(INITIAL_STEP_ID);
      expect(agent.getAllSteps()).toEqual([]);
      expect(agent.getVisibleReActSteps()).toEqual([]);
    });
  });

  describe("getAncestorPath", () => {
    test("walks from the root down to the requested step", () => {
      addStep(agent, makeStep("a", INITIAL_STEP_ID));
      addStep(agent, makeStep("b", "a"));

      expect(agent.getAncestorPath("b")).toEqual([INITIAL_STEP_ID, "a", "b"]);
    });

    test("defaults to the current head", () => {
      addStep(agent, makeStep("a", INITIAL_STEP_ID));
      setHead(agent, "a");

      expect(agent.getAncestorPath()).toEqual([INITIAL_STEP_ID, "a"]);
    });

    test("returns an unknown id on its own rather than an empty path", () => {
      expect(agent.getAncestorPath("ghost")).toEqual(["ghost"]);
    });
  });

  describe("getVisibleReActSteps", () => {
    test("shows only the branch the head sits on", () => {
      // Two branches off the same parent: regenerating an answer leaves the abandoned branch in
      // stepsById, and it must not reappear in the conversation the user sees.
      addStep(agent, makeStep("a", INITIAL_STEP_ID));
      addStep(agent, makeStep("b", "a"));
      addStep(agent, makeStep("c", "a"));

      setHead(agent, "b");
      expect(agent.getVisibleReActSteps().map(s => s.id)).toEqual(["a", "b"]);

      setHead(agent, "c");
      expect(agent.getVisibleReActSteps().map(s => s.id)).toEqual(["a", "c"]);
    });

    test("hides the synthetic initial step", () => {
      addStep(agent, makeStep("a", INITIAL_STEP_ID));
      setHead(agent, "a");

      expect(agent.getVisibleReActSteps().map(s => s.id)).not.toContain(INITIAL_STEP_ID);
    });

    test("getAllSteps keeps the abandoned branch that getVisibleReActSteps drops", () => {
      addStep(agent, makeStep("a", INITIAL_STEP_ID));
      addStep(agent, makeStep("b", "a"));
      addStep(agent, makeStep("c", "a"));
      setHead(agent, "b");

      expect(
        agent
          .getAllSteps()
          .map(s => s.id)
          .sort()
      ).toEqual(["a", "b", "c"]);
    });
  });

  describe("getReActStepsByOperatorIds", () => {
    test("returns every step when no operator is named", () => {
      // An empty filter means "no filter", not "match nothing" — the opposite reading would make
      // the UI show an empty history whenever no operator is selected.
      addStep(agent, toolStep("s1", "addOperator", "Added operator op-7"));

      expect(agent.getReActStepsByOperatorIds([]).map(s => s.id)).toEqual(["s1"]);
    });

    test("matches an operator added through the tool's text output", () => {
      addStep(agent, toolStep("s1", "addOperator", "Added operator op-7"));
      addStep(agent, toolStep("s2", "addOperator", "Added operator op-8"));

      expect(agent.getReActStepsByOperatorIds(["op-7"]).map(s => s.id)).toEqual(["s1"]);
    });

    test("matches an operator modified through the tool's text output", () => {
      addStep(agent, toolStep("s1", "modifyOperator", "Operator op-8 modified"));

      expect(agent.getReActStepsByOperatorIds(["op-8"]).map(s => s.id)).toEqual(["s1"]);
    });

    test("matches an operator reported as structured JSON", () => {
      addStep(agent, toolStep("s1", "addCodeOperator", JSON.stringify({ operatorId: "op-9" })));

      expect(agent.getReActStepsByOperatorIds(["op-9"]).map(s => s.id)).toEqual(["s1"]);
    });

    test("ignores a tool result that failed", () => {
      addStep(agent, toolStep("s1", "addOperator", "Added operator op-7", true));

      expect(agent.getReActStepsByOperatorIds(["op-7"])).toEqual([]);
    });

    test("ignores an add message produced by a tool that does not add", () => {
      // The operator id is only trusted when the tool name agrees with the message, so a delete
      // tool echoing "Added operator" in its output cannot claim that operator.
      addStep(agent, toolStep("s1", "deleteOperator", "Added operator op-7"));

      expect(agent.getReActStepsByOperatorIds(["op-7"])).toEqual([]);
    });

    test("ignores a modify message produced by a tool that does not modify", () => {
      addStep(agent, toolStep("s1", "deleteOperator", "Operator op-8 modified"));

      expect(agent.getReActStepsByOperatorIds(["op-8"])).toEqual([]);
    });

    test("accepts JSON only from the exactly-named add and modify tools", () => {
      // The text path accepts any tool whose name contains "add", but the JSON path requires an
      // exact name. Pinning the asymmetry so that narrowing or widening one path is a visible change.
      addStep(agent, toolStep("s1", "addSomethingElse", JSON.stringify({ operatorId: "op-9" })));

      expect(agent.getReActStepsByOperatorIds(["op-9"])).toEqual([]);
    });

    test("skips a step with no tool results at all", () => {
      addStep(agent, makeStep("s1", INITIAL_STEP_ID, { content: "just talking" }));

      expect(agent.getReActStepsByOperatorIds(["op-7"])).toEqual([]);
    });
  });

  describe("settings", () => {
    test("applies only the fields given and leaves the rest alone", () => {
      const before = agent.getSettings();

      agent.updateSettings({ maxSteps: 99 });

      const after = agent.getSettings();
      expect(after.maxSteps).toBe(99);
      expect(after.toolTimeoutMs).toBe(before.toolTimeoutMs);
      expect(after.maxOperatorResultCharLimit).toBe(before.maxOperatorResultCharLimit);
    });

    test("clamps maxSteps to a minimum of 1 and truncates fractions", () => {
      agent.updateSettings({ maxSteps: 0 });
      expect(agent.getSettings().maxSteps).toBe(1);

      agent.updateSettings({ maxSteps: -5 });
      expect(agent.getSettings().maxSteps).toBe(1);

      agent.updateSettings({ maxSteps: 2.5 });
      expect(agent.getSettings().maxSteps).toBe(2);
    });

    test("returns a new settings object (mutating primitive fields does not stick)", () => {
      agent.getSettings().maxSteps = 12345;

      expect(agent.getSettings().maxSteps).not.toBe(12345);
    });

    test("a disabled tool is reported as disabled in the system info", () => {
      agent.updateSettings({ disabledTools: new Set(["deleteOperator"]) });

      const info = agent.getSystemInfo().tools.find(t => t.name === "deleteOperator");
      expect(info?.enabled).toBe(false);
    });

    test("the two read tools cannot be disabled, since nothing else shows the workflow", () => {
      agent.updateSettings({ disabledTools: new Set(["get_workflow", "get_operator_result"]) });

      const enabled = Object.fromEntries(agent.getSystemInfo().tools.map(t => [t.name, t.enabled]));
      expect(enabled.get_workflow).toBe(true);
      expect(enabled.get_operator_result).toBe(true);
    });
  });

  describe("clients", () => {
    test("tracks and drops subscribers", () => {
      const ws = { id: 1 };

      agent.addClient(ws);
      expect(agent.getClients().has(ws)).toBe(true);

      agent.removeClient(ws);
      expect(agent.getClients().has(ws)).toBe(false);
    });
  });

  describe("lifecycle", () => {
    test("a new step is announced to the registered callback", () => {
      const seen: string[] = [];
      agent.setStepCallback(step => seen.push(step.id));

      addStep(agent, makeStep("a", INITIAL_STEP_ID));

      expect(seen).toEqual(["a"]);
    });

    test("clearHistory rewinds to the initial step but keeps the agent usable", () => {
      addStep(agent, makeStep("a", INITIAL_STEP_ID));
      setHead(agent, "a");

      agent.clearHistory();

      expect(agent.getHead()).toBe(INITIAL_STEP_ID);
      expect(agent.getAllSteps()).toEqual([]);
      expect(agent.getAncestorPath()).toEqual([INITIAL_STEP_ID]);
    });

    test("stop on an idle agent is a no-op", () => {
      agent.stop();

      expect(agent.getState()).toBe(AgentState.AVAILABLE);
    });

    test("stop moves a generating agent into the stopping state", () => {
      (agent as any).state = AgentState.GENERATING;

      agent.stop();

      expect(agent.getState()).toBe(AgentState.STOPPING);
    });

    test("destroy drops the steps, the results and the subscribers", () => {
      addStep(agent, makeStep("a", INITIAL_STEP_ID));
      agent.getWorkflowResultState().set("op-1", INITIAL_STEP_ID, completedSummary([{ a: 1 }]));
      agent.addClient({ id: 1 });

      agent.destroy();

      expect(agent.getAllSteps()).toEqual([]);
      expect(agent.getReActSteps()).toEqual([]);
      expect(agent.getWorkflowResultState().getAllVisible().size).toBe(0);
      expect(agent.getClients().size).toBe(0);
    });

    test("destroy on an idle agent leaves it available", () => {
      agent.destroy();

      expect(agent.getState()).toBe(AgentState.AVAILABLE);
    });
  });
});

/** What the agent's get_operator_result tool returns for an operator. */
async function operatorResultOf(agent: TexeraAgent, operatorId: string): Promise<string> {
  return await (agent as any).tools.get_operator_result.execute({ operatorId }, {});
}

describe("TexeraAgent result lookup", () => {
  test("get_operator_result reads the result visible from the current step", async () => {
    const agent = makeAgent();
    agent.getWorkflowState().addOperator(srcOp("op-1") as any);
    agent.getWorkflowResultState().set("op-1", INITIAL_STEP_ID, completedSummary([{ a: 1 }, { a: 2 }]));

    expect(await operatorResultOf(agent, "op-1")).toBe(
      "Latest result of operator op-1:\nOutput table shape: (2, 1)\n\ta\n0\t1\n1\t2"
    );
  });

  test("get_operator_result ignores a result outside the current step's ancestry", async () => {
    const agent = makeAgent();
    agent.getWorkflowState().addOperator(srcOp("op-1") as any);
    agent.getWorkflowResultState().set("op-1", "unrelated-step", completedSummary([{ a: 1 }]));

    expect(await operatorResultOf(agent, "op-1")).toBe(
      "Operator op-1 has no result: it has not been executed in this conversation."
    );
  });

  test("a result goes out of date when its operator or one it reads from changes, not one after it", async () => {
    const agent = makeAgent();
    const ws = agent.getWorkflowState();
    ws.addOperator(srcOp("src", { fileName: "a.csv" }) as any);
    ws.addOperator({ ...srcOp("mid"), inputPorts: [{ portID: "input-0" }] } as any);
    ws.addOperator({ ...srcOp("out"), inputPorts: [{ portID: "input-0" }] } as any);
    const link = (from: string, to: string) =>
      ({
        linkID: `${from}->${to}`,
        source: { operatorID: from, portID: "output-0" },
        target: { operatorID: to, portID: "input-0" },
      }) as any;
    ws.addLink(link("src", "mid"));
    ws.addLink(link("mid", "out"));
    // Filed the way an execution files it: with what the result depended on.
    (agent as any).recordResult("mid", INITIAL_STEP_ID, completedSummary([{ a: 1 }]));

    ws.updateOperatorProperties("out", { anything: 1 });
    ws.updateOperatorDisplayName("mid", "renamed");
    expect(await operatorResultOf(agent, "mid")).toStartWith("Latest result of operator mid:");

    ws.updateOperatorProperties("src", { fileName: "b.csv" });
    expect(await operatorResultOf(agent, "mid")).toBe(
      "Operator mid's latest result is outdated: it or an operator it reads from changed after that execution. " +
        "Execute it again for a current result."
    );
  });
});

/**
 * LanguageModelV4FinishReason is an object, not a string: a bare `finishReason: "stop"` runs fine
 * under `bun test` but fails `tsc --noEmit`, so the mocks below build it through here.
 */
const finish = (unified: "stop" | "tool-calls" | "length") => ({ unified, raw: undefined });

/**
 * LanguageModelV4Usage is nested. A flat `{ inputTokens: 11 }` is silently discarded, and every
 * usage assertion then passes against a gutted mapping — so usage is always built through here.
 * `totalTokens` is deliberately absent: the SDK derives it.
 */
const usage = (i: number, o: number) => ({
  inputTokens: { total: i, noCache: i, cacheRead: 0, cacheWrite: 0 },
  outputTokens: { total: o, text: o, reasoning: 0 },
});

const textModel = (text: string, i = 11, o = 7) =>
  new MockLanguageModelV4({
    doGenerate: async () => ({
      content: [{ type: "text" as const, text }],
      // `as const` on both: without it these widen to `string` and the mock no longer satisfies
      // LanguageModelV4GenerateResult, which `bun test` accepts but `tsc --noEmit` rejects.
      finishReason: finish("stop"),
      usage: usage(i, o),
      warnings: [],
    }),
  });

/**
 * The prompt one model call received, reduced to what these tests compare: the system text, each
 * user message's text, the assistant's text and tool calls, and each tool result with its tool.
 */
function promptOf(call: any): any[] {
  return call.prompt.map((m: any) => {
    switch (m.role) {
      case "system":
        return { system: m.content };
      case "user":
        return { user: m.content.map((p: any) => p.text).join("") };
      case "assistant":
        return {
          assistant: m.content.map((p: any) => (p.type === "text" ? p.text : { call: p.toolName, input: p.input })),
        };
      case "tool":
        return { tool: m.content.map((p: any) => ({ result: p.toolName, output: p.output })) };
      default:
        return m;
    }
  });
}

/** The last of a list of model messages. */
function lastOf(messages: any[] | undefined): any {
  return messages?.[messages.length - 1];
}

/** The tool results in a list of model messages, each as its tool's name and what the model reads. */
function toolOutputsOf(messages: any[] | undefined): any[] {
  return (messages ?? [])
    .filter(m => m.role === "tool")
    .flatMap(m => m.content.map((p: any) => [p.toolName, p.output]));
}

/** A model that answers each call in turn from the given list: a tool call, or a final text. */
function scriptedModel(replies: Array<{ call: string; input: Record<string, unknown> } | string>) {
  let n = 0;
  return new MockLanguageModelV4({
    doGenerate: async () => {
      const reply = replies[Math.min(n++, replies.length - 1)];
      if (typeof reply === "string")
        return {
          content: [{ type: "text", text: reply }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      return {
        content: [{ type: "tool-call", toolCallId: "c" + n, toolName: reply.call, input: JSON.stringify(reply.input) }],
        finishReason: finish("tool-calls"),
        usage: usage(1, 1),
        warnings: [],
      } as any;
    },
  });
}

/** Lets the compile request succeed with no schemas, so a workflow with operators compiles. */
function compileOk() {
  fetchSpy.mockImplementation((async (u: any) => {
    urls.push(String(u));
    return { ok: true, json: async () => ({ operatorOutputSchemas: {}, operatorErrors: {} }) } as any;
  }) as any);
}

/** Sibling of makeAgent() that takes a stand-in model, so sendMessage runs with no network.
 *  Every agent built here is tracked and destroyed from `afterEach` rather than per test: a
 *  failing assertion would skip an in-test `destroy()`, and a pending auto-persist debounce
 *  could then fire after the fetch spy is restored and issue a real request. */
const liveAgents: TexeraAgent[] = [];
function makeAgentWith(model: any, skills?: readonly Skill[], docs: DocsPages | null = docsPages): TexeraAgent {
  const agent = new TexeraAgent({
    model,
    modelType: "test-model",
    agentId: "agent-1",
    agentName: "Agent 1",
    systemPrompt: "SYS-XYZ",
    userToken: "user-token",
    ownerUid: 1,
    skills,
    docsPages: docs,
  });
  liveAgents.push(agent);
  return agent;
}

/** A source operator. `inputPorts: []` matters — a non-empty one fails validateOperatorConnection
 *  and masks the delegate-mode assertions behind a validation error. */
const srcOp = (id: string, props: Record<string, any> = {}) => ({
  operatorID: id,
  operatorType: "CSVFileScan",
  operatorVersion: "1.0",
  operatorProperties: props,
  inputPorts: [],
  outputPorts: [{ portID: "output-0" }],
  showAdvanced: false,
});

/**
 * A tripwire rather than a stub: with an empty workflow and no delegate config, sendMessage makes
 * no network calls at all, and the tests below assert that. Tests that do need I/O install their
 * own implementation over it.
 */
let fetchSpy: any;
let urls: string[];

beforeEach(() => {
  urls = [];
  fetchSpy = spyOn(globalThis, "fetch").mockImplementation((async (u: any) => {
    urls.push(String(u));
    throw new Error("unexpected fetch");
  }) as any);
});
afterEach(() => {
  // Destroy before restoring the spy — destruction is what cancels a pending auto-persist.
  for (const agent of liveAgents.splice(0)) agent.destroy();
  fetchSpy.mockRestore();
});

describe("initialize", () => {
  let saved: unknown;

  beforeEach(() => {
    // An operator metadata store that has not loaded yet, so initialize() fetches it.
    saved = (WorkflowSystemMetadata as any).instance;
    (WorkflowSystemMetadata as any).instance = undefined;
  });

  afterEach(() => {
    (WorkflowSystemMetadata as any).instance = saved;
  });

  test("sets the system prompt even when the operator metadata cannot be fetched", async () => {
    // The fetch tripwire makes the metadata request fail, as when the backend is briefly down.
    const agent = makeAgent();
    await agent.initialize();
    expect(WorkflowSystemMetadata.getInstance().isInitialized()).toBe(false);
    expect(agent.getSystemInfo().systemPrompt).toBe(buildSystemPrompt(getSkills()));
    expect(agent.getSettings().systemPrompt).toBe(buildSystemPrompt(getSkills()));
  });

  test("sets a system prompt that lists every skill load_skill takes, and holds no guide", async () => {
    const agent = makeAgent();
    await agent.initialize();
    const prompt = agent.getSystemInfo().systemPrompt;
    const names = getSkills().map(skill => skill.name);
    expect(names.length).toBeGreaterThan(0);
    expect(prompt).toContain("\n## Skills\n");
    for (const name of names) expect(prompt).toContain(`\n- ${name}: `);
    expect(prompt).not.toContain("UDF Guide");
    expect(agent.getSystemInfo().tools.map(t => t.name)).toContain("load_skill");
  });
});

/**
 * sendMessage was the largest untested region in the file. Everything it needs is in-process:
 * `ai/test` supplies a model that never reaches the network, so the ReAct loop, its usage
 * accounting, its branch bookkeeping and its failure paths can all be driven directly.
 *
 * One shape to know when adding tests here: a tool call's `input` must be a JSON *string*, e.g.
 * `{ type: "tool-call", toolCallId: "c1", toolName: "modifyOperator", input: JSON.stringify(...) }`.
 */
describe("sendMessage", () => {
  test("records the turn as a linear two-step branch", async () => {
    const model = textModel("hello there");
    const agent = makeAgentWith(model);
    const res = await agent.sendMessage("12345678", "feedback");
    const steps = agent.getAllSteps();
    expect(res.response).toBe("hello there");
    expect(res.stopped).toBe(false);
    expect(res.error).toBeUndefined();
    expect(res.messages).toEqual([{ role: "assistant", content: [{ type: "text", text: "hello there" }] }]);
    expect(res.usage).toEqual({ inputTokens: 11, outputTokens: 7, totalTokens: 18 });
    expect(steps.map(s => [s.role, s.stepId, s.content, s.isBegin, s.isEnd])).toEqual([
      ["user", 0, "12345678", true, true],
      ["agent", 1, "hello there", true, true],
    ]);
    expect(steps[0].usage).toEqual({ inputTokens: 2, outputTokens: 0, totalTokens: 2 });
    expect(steps[0].messageSource).toBe("feedback");
    expect(steps[0].parentId).toBe(INITIAL_STEP_ID);
    expect(steps[1].parentId).toBe(steps[0].id);
    expect(agent.getHead()).toBe(steps[1].id);
    expect(agent.getAncestorPath()).toEqual([INITIAL_STEP_ID, steps[0].id, steps[1].id]);
    expect(steps[0].id).toMatch(/^step-agent-1-1-\d+$/);
    expect(steps[1].id).toMatch(/^step-agent-1-2-\d+$/);
    expect(steps[0].messageId).toMatch(/^msg-agent-1-1-\d+$/);
    expect(agent.getState()).toBe(AgentState.AVAILABLE);
    expect((agent as any).abortController).toBeNull();
    expect(urls).toEqual([]);
  });

  test("pins the call options and sends the user's message as it is", async () => {
    const model = textModel("ok");
    const agent = makeAgentWith(model);
    await agent.sendMessage("raw-user-text");
    const call = (model as any).doGenerateCalls[0];
    expect(call.temperature).toBe(0.2);
    expect(call.providerOptions).toEqual({
      openai: { parallelToolCalls: false },
      anthropic: { disableParallelToolUse: true },
      mistral: { parallelToolCalls: false },
    });
    expect(call.abortSignal).toBeInstanceOf(AbortSignal);
    expect(call.abortSignal.aborted).toBe(false);
    expect(call.tools.map((t: any) => t.name)).toEqual([
      "get_workflow",
      "get_operator_result",
      "list_operator_types",
      "get_operator_schema",
      "load_skill",
      "read_doc",
      "deleteOperator",
      "addOperator",
      "modifyOperator",
    ]);
    expect(promptOf(call)).toEqual([{ system: "SYS-XYZ" }, { user: "raw-user-text" }]);
    expect(agent.getAllSteps()[1].inputMessages).toEqual([{ role: "user", content: "raw-user-text" }]);
  });

  test("keeps a tool call and its whole result as native messages for the next step", async () => {
    const model = scriptedModel([{ call: "deleteOperator", input: { operatorId: "ghost" } }, "done"]);
    const agent = makeAgentWith(model);
    await agent.sendMessage("delete it");
    expect(promptOf((model as any).doGenerateCalls[1])).toEqual([
      { system: "SYS-XYZ" },
      { user: "delete it" },
      { assistant: [{ call: "deleteOperator", input: { operatorId: "ghost" } }] },
      {
        tool: [{ result: "deleteOperator", output: { type: "text", value: "[ERROR] Operator ghost not found" } }],
      },
    ]);
    // What the step detail shows is what the model received.
    expect(agent.getAllSteps()[2].inputMessages).toEqual([
      { role: "user", content: "delete it" },
      {
        role: "assistant",
        content: [{ type: "tool-call", toolCallId: "c1", toolName: "deleteOperator", input: { operatorId: "ghost" } }],
      },
      {
        role: "tool",
        content: [
          {
            type: "tool-result",
            toolCallId: "c1",
            toolName: "deleteOperator",
            output: { type: "text", value: "[ERROR] Operator ghost not found" },
          },
        ],
      },
    ]);
  });

  test("sends only the conversation's own messages, each call beginning with the previous call's input", async () => {
    const vSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
      isValid: true,
    } as any);
    try {
      const model = scriptedModel([
        { call: "get_workflow", input: {} },
        { call: "modifyOperator", input: { operatorId: "op1", summary: "renamed" } },
        "done",
        "again",
      ]);
      const agent = makeAgentWith(model);
      agent.getWorkflowState().addOperator(srcOp("op1") as any);
      compileOk();
      await agent.sendMessage("first");
      await agent.sendMessage("second");
      const calls = (model as any).doGenerateCalls.map(promptOf);
      expect(calls).toHaveLength(4);
      // The workflow has an operator, yet nothing but the user's words starts the conversation.
      expect(calls[0]).toEqual([{ system: "SYS-XYZ" }, { user: "first" }]);
      // The model sees the workflow because it asked for it.
      const listing = calls[1][3].tool[0].output.value;
      expect(calls[1]).toEqual([
        { system: "SYS-XYZ" },
        { user: "first" },
        { assistant: [{ call: "get_workflow", input: {} }] },
        { tool: [{ result: "get_workflow", output: { type: "text", value: listing } }] },
      ]);
      expect(listing).toStartWith("## Operators\n\n### Operator `op1` (CSVFileScan)\nSummary: op1\n");
      expect(listing).toContain("Result: none, not executed");
      // Nothing already sent changes, so a provider's prompt cache can reuse each call's input as the
      // start of the next one, across steps and across turns.
      for (let i = 1; i < calls.length; i++) expect(calls[i].slice(0, calls[i - 1].length)).toEqual(calls[i - 1]);
      expect(calls[3].slice(calls[2].length)).toEqual([{ assistant: ["done"] }, { user: "second" }]);
      // Every user message is one the user sent.
      const userMessages = calls[3].filter((m: any) => "user" in m).map((m: any) => m.user);
      expect(userMessages).toEqual(["first", "second"]);
      // What the step detail shows is what the model received.
      expect(lastOf(agent.getAllSteps()[2].inputMessages)).toEqual({
        role: "tool",
        content: [
          {
            type: "tool-result",
            toolCallId: "c1",
            toolName: "get_workflow",
            output: { type: "text", value: listing },
          },
        ],
      });
    } finally {
      vSpy.mockRestore();
    }
  });

  test("two-step tool run: per-step + summed usage, tool projection, rolling snapshots", async () => {
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        if (n === 1)
          return {
            content: [
              {
                type: "tool-call",
                toolCallId: "c1",
                toolName: "deleteOperator",
                input: JSON.stringify({ operatorId: "ghost" }),
              },
            ],
            finishReason: finish("tool-calls"),
            usage: usage(100, 10),
            warnings: [],
          } as any;
        return {
          content: [{ type: "text", text: "done" }],
          finishReason: finish("stop"),
          usage: usage(200, 20),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    const res = await agent.sendMessage("delete it");
    const steps = agent.getAllSteps();
    expect(res.usage).toEqual({ inputTokens: 300, outputTokens: 30, totalTokens: 330 });
    expect(res.response).toBe("done");
    expect(steps[1].usage).toEqual({ inputTokens: 100, outputTokens: 10, totalTokens: 110 });
    expect(steps[2].usage).toEqual({ inputTokens: 200, outputTokens: 20, totalTokens: 220 });
    expect(steps[1].toolCalls).toEqual([
      { toolName: "deleteOperator", toolCallId: "c1", input: { operatorId: "ghost" } },
    ]);
    expect(steps[1].toolResults).toEqual([
      { toolCallId: "c1", output: "[ERROR] Operator ghost not found", isError: true },
    ]);
    expect(steps[1].content).toBe("");
    expect(steps.map(s => [s.stepId, s.isBegin, s.isEnd])).toEqual([
      [0, true, true],
      [1, true, false],
      [2, false, true],
    ]);
    expect(steps[2].parentId).toBe(steps[1].id);
    expect(toolOutputsOf(steps[2].inputMessages)).toEqual([
      ["deleteOperator", { type: "text", value: "[ERROR] Operator ghost not found" }],
    ]);
    expect(urls).toEqual([]);
  });

  test("rolling before/after snapshots across a mutating step", async () => {
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        if (n === 1)
          return {
            content: [
              {
                type: "tool-call",
                toolCallId: "c1",
                toolName: "deleteOperator",
                input: JSON.stringify({ operatorId: "op1" }),
              },
            ],
            finishReason: finish("tool-calls"),
            usage: usage(1, 1),
            warnings: [],
          } as any;
        return {
          content: [{ type: "text", text: "x" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    agent.getWorkflowState().addOperator(srcOp("op1") as any);
    fetchSpy.mockImplementation((async (u: any) => {
      urls.push(String(u));
      return { ok: true, json: async () => ({ operatorOutputSchemas: {}, operatorErrors: {} }) } as any;
    }) as any);
    await agent.sendMessage("del");
    const steps = agent.getAllSteps();
    const counts = steps.map(s => [
      s.role,
      s.beforeWorkflowContent?.operators.length,
      s.afterWorkflowContent?.operators.length,
    ]);
    expect(counts).toEqual([
      ["user", 1, 1],
      ["agent", 1, 0],
      ["agent", 0, 0],
    ]);
    expect(steps[1].toolResults).toEqual([{ toolCallId: "c1", output: "Deleted operator: op1", isError: false }]);
    expect(toolOutputsOf(steps[2].inputMessages)).toEqual([
      ["deleteOperator", { type: "text", value: "Deleted operator: op1" }],
    ]);
  });

  // Each thrown value, with the SDK's own wording of it, which is what the model reads.
  test.each([
    [new Error("The operation was aborted."), "Error: The operation was aborted."],
    ["tool failed", "tool failed"],
    [null, "unknown error"],
  ])("preserves a thrown tool error in stored JSON and subsequent context: %p", async (thrown, readByModel) => {
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        return {
          content:
            n === 1
              ? [
                  {
                    type: "tool-call",
                    toolCallId: "c1",
                    toolName: "deleteOperator",
                    input: JSON.stringify({ operatorId: "ghost" }),
                  },
                ]
              : [{ type: "text", text: "done" }],
          finishReason: finish(n === 1 ? "tool-calls" : "stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    const throwingTool = spyOn((agent as any).tools.deleteOperator, "execute").mockImplementation(async () => {
      throw thrown;
    });
    try {
      await agent.sendMessage("delete it");
      const steps = agent.getAllSteps();
      const expected = thrown instanceof Error ? thrown.message : String(thrown);
      expect(steps[1].toolResults).toEqual([{ toolCallId: "c1", output: expected, isError: true }]);
      expect(JSON.parse(JSON.stringify(steps))[1].toolResults[0].output).toBe(expected);
      expect(toolOutputsOf(steps[2].inputMessages)).toEqual([
        ["deleteOperator", { type: "error-text", value: readByModel }],
      ]);
    } finally {
      throwingTool.mockRestore();
    }
  });

  test("a length-limited tool call is not executed and appears as failed on the next turn", async () => {
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        return {
          content:
            n === 1
              ? [
                  {
                    type: "tool-call",
                    toolCallId: "c1",
                    toolName: "deleteOperator",
                    input: JSON.stringify({ operatorId: "ghost" }),
                  },
                ]
              : [{ type: "text", text: "done" }],
          finishReason: finish(n === 1 ? "length" : "stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    const execute = spyOn((agent as any).tools.deleteOperator, "execute");
    try {
      await agent.sendMessage("delete it");
      expect(execute).not.toHaveBeenCalled();
      expect(agent.getAllSteps()[1].toolResults).toEqual([]);
      // The SDK refuses a conversation in which a call has no result, so the step is kept with a
      // failed one, and the next turn runs.
      const res = await agent.sendMessage("continue");
      expect(res.error).toBeUndefined();
      expect(promptOf((model as any).doGenerateCalls[1])).toEqual([
        { system: "SYS-XYZ" },
        { user: "delete it" },
        { assistant: [{ call: "deleteOperator", input: { operatorId: "ghost" } }] },
        {
          tool: [
            {
              result: "deleteOperator",
              output: {
                type: "error-text",
                value: 'This call did not run: the response that made it ended with finish reason "length".',
              },
            },
          ],
        },
        { user: "continue" },
      ]);
    } finally {
      execute.mockRestore();
    }
  });

  test("leaves disabled tools out of the model call but still lists them", async () => {
    const model = textModel("ok");
    const agent = makeAgentWith(model);
    agent.updateSettings({ disabledTools: new Set(["modifyOperator", "get_workflow", "get_operator_result"]) });
    await agent.sendMessage("go");
    const call = (model as any).doGenerateCalls[0];
    expect(call.tools.map((t: any) => t.name)).toEqual([
      "get_workflow",
      "get_operator_result",
      "list_operator_types",
      "get_operator_schema",
      "load_skill",
      "read_doc",
      "deleteOperator",
      "addOperator",
    ]);
    expect(agent.getSystemInfo().tools.map(t => [t.name, t.enabled])).toEqual([
      ["get_workflow", true],
      ["get_operator_result", true],
      ["list_operator_types", true],
      ["get_operator_schema", true],
      ["load_skill", true],
      ["read_doc", true],
      ["deleteOperator", true],
      ["addOperator", true],
      ["modifyOperator", false],
    ]);
  });

  test("a disabled tool does not run when the model calls it anyway", async () => {
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        if (n === 1)
          return {
            content: [
              {
                type: "tool-call",
                toolCallId: "c1",
                toolName: "deleteOperator",
                input: JSON.stringify({ operatorId: "op1" }),
              },
            ],
            finishReason: finish("tool-calls"),
            usage: usage(1, 1),
            warnings: [],
          } as any;
        return {
          content: [{ type: "text", text: "x" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    agent.updateSettings({ disabledTools: new Set(["deleteOperator"]) });
    agent.getWorkflowState().addOperator(srcOp("op1") as any);
    fetchSpy.mockImplementation((async (u: any) => {
      urls.push(String(u));
      return { ok: true, json: async () => ({ operatorOutputSchemas: {}, operatorErrors: {} }) } as any;
    }) as any);
    await agent.sendMessage("del");
    expect(agent.getWorkflowState().getOperator("op1")).toBeDefined();
  });

  /**
   * A turn the step limit cuts short ends on a tool call, with no answer from the model. The agent
   * then closes the turn itself, with a step that says why it stopped and what the user can do.
   */
  describe("step limit notice", () => {
    const notice = (limit: string) =>
      `I stopped because I reached the limit of ${limit} for one message, so the task may be unfinished. ` +
      "Send another message to continue, or raise the limit in the agent's settings.";

    /**
     * A model that calls a tool on each of its first `toolCalls` calls and then answers "done".
     * `reason` is the finish reason it reports along with a tool call, and `onCall` is called at
     * the start of every call with the call's number.
     */
    const toolCallingModel = (
      toolCalls: number,
      options: { reason?: "tool-calls" | "stop" | "length"; onCall?: (n: number) => void } = {}
    ) => {
      let n = 0;
      return new MockLanguageModelV4({
        doGenerate: async () => {
          n++;
          if (n > 50) throw new Error("runaway");
          options.onCall?.(n);
          const callsTool = n <= toolCalls;
          return {
            content: callsTool
              ? [
                  {
                    type: "tool-call",
                    toolCallId: "c" + n,
                    toolName: "deleteOperator",
                    input: JSON.stringify({ operatorId: "ghost" }),
                  },
                ]
              : [{ type: "text", text: "done" }],
            finishReason: finish(callsTool ? (options.reason ?? "tool-calls") : "stop"),
            usage: usage(1, 1),
            warnings: [],
          } as any;
        },
      });
    };

    test("closes a turn the limit cut short with a step that says so", async () => {
      const agent = makeAgentWith(toolCallingModel(Infinity));
      agent.updateSettings({ maxSteps: 3 });
      // The server streams a step to the chat as it is announced, so what is announced is what
      // the user sees.
      const announced: ReActStep[] = [];
      agent.setStepCallback(step => announced.push({ ...step }));
      const res = await agent.sendMessage("go");
      const steps = agent.getAllSteps();
      expect(steps.map(s => [s.role, s.stepId, s.content, s.isBegin, s.isEnd])).toEqual([
        ["user", 0, "go", true, true],
        ["agent", 1, "", true, false],
        ["agent", 2, "", false, false],
        ["agent", 3, "", false, false],
        ["agent", 4, notice("3 steps"), false, true],
      ]);
      expect(steps[4].toolCalls).toBeUndefined();
      expect(steps[4].parentId).toBe(steps[3].id);
      expect(steps[4].messageId).toBe(steps[0].messageId);
      expect(agent.getHead()).toBe(steps[4].id);
      expect(announced.at(-1)).toEqual(steps[4]);
      expect(res.stopped).toBe(false);
      expect(res.error).toBeUndefined();
      expect(agent.getState()).toBe(AgentState.AVAILABLE);
    });

    test("stops a looping model at the default step limit", async () => {
      // Nothing sets maxSteps here, so the default is all that bounds a model that never stops
      // calling tools.
      const model = toolCallingModel(Infinity);
      const agent = makeAgentWith(model);
      expect(agent.getSettings().maxSteps).toBe(25);
      await agent.sendMessage("go");
      expect(model.doGenerateCalls).toHaveLength(25);
      expect(agent.getAllSteps().at(-1)?.content).toBe(notice("25 steps"));
    });

    test("adds nothing when the model answers on the last allowed step", async () => {
      const agent = makeAgentWith(toolCallingModel(2));
      agent.updateSettings({ maxSteps: 3 });
      await agent.sendMessage("go");
      expect(agent.getAllSteps().map(s => [s.stepId, s.content, s.isEnd])).toEqual([
        [0, "go", true],
        [1, "", false],
        [2, "", false],
        [3, "done", true],
      ]);
    });

    test("names the limit the turn started with, in the singular for one step", async () => {
      let agent!: TexeraAgent;
      // A limit saved while the turn is in flight applies from the next message on.
      const model = toolCallingModel(Infinity, { onCall: () => agent.updateSettings({ maxSteps: 7 }) });
      agent = makeAgentWith(model);
      agent.updateSettings({ maxSteps: 1 });
      await agent.sendMessage("go");
      expect(agent.getAllSteps().map(s => s.content)).toEqual(["go", "", notice("1 step")]);
      await agent.sendMessage("go on");
      expect(agent.getAllSteps().at(-1)?.content).toBe(notice("7 steps"));
    });

    test("still appears when the provider reports a tool call as a plain stop", async () => {
      // The AI SDK goes on whenever a step's tool calls were executed, whatever finish reason the
      // provider gave, so the limit is what ends this turn too.
      const agent = makeAgentWith(toolCallingModel(Infinity, { reason: "stop" }));
      agent.updateSettings({ maxSteps: 2 });
      await agent.sendMessage("go");
      expect(agent.getAllSteps().at(-1)?.content).toBe(notice("2 steps"));
    });

    test("adds nothing when a cut-off tool call ends the turn on the last allowed step", async () => {
      // The call was never executed, so the turn would have ended here under any limit.
      const agent = makeAgentWith(toolCallingModel(Infinity, { reason: "length" }));
      agent.updateSettings({ maxSteps: 1 });
      await agent.sendMessage("go");
      expect(agent.getAllSteps().map(s => [s.stepId, s.content, s.isEnd])).toEqual([
        [0, "go", true],
        [1, "", true],
      ]);
    });

    test.each([
      ["before the limit", 1, ["go", "", "Generation stopped by user."]],
      ["on the last allowed step", 2, ["go", "", "", "Generation stopped by user."]],
    ])("ends a turn the user stops %s as stopped, without the notice", async (_when, stopAtCall, contents) => {
      // On the last allowed step the AI SDK returns normally rather than throwing, since no further
      // model call sees the abort. The turn still has to end as stopped.
      let agent!: TexeraAgent;
      const model = toolCallingModel(Infinity, {
        onCall: n => {
          if (n === stopAtCall) agent.stop();
        },
      });
      agent = makeAgentWith(model);
      agent.updateSettings({ maxSteps: 2 });
      const res = await agent.sendMessage("go");
      expect(agent.getAllSteps().map(s => s.content)).toEqual(contents);
      expect(res.stopped).toBe(true);
      expect(agent.getHead()).toBe(agent.getAllSteps().at(-1)!.id);
    });

    test("the next turn reads the notice as the last assistant message of the turn it closed", async () => {
      const model = toolCallingModel(Infinity);
      const agent = makeAgentWith(model);
      agent.updateSettings({ maxSteps: 2 });
      await agent.sendMessage("go");
      await agent.sendMessage("continue");
      const prompt = promptOf((model as any).doGenerateCalls[2]);
      expect(prompt.slice(-2)).toEqual([{ assistant: [notice("2 steps")] }, { user: "continue" }]);
      expect(JSON.stringify(prompt).split(notice("2 steps")).length).toBe(2);
    });
  });

  test("the two operator tools cannot be switched off", async () => {
    // The prompt sends the model to them, and nothing else describes an operator type.
    const model = textModel("ok");
    const agent = makeAgentWith(model);
    agent.updateSettings({ disabledTools: new Set(["list_operator_types", "get_operator_schema", "addOperator"]) });
    await agent.sendMessage("go");
    const call = (model as any).doGenerateCalls[0];
    expect(call.tools.map((t: any) => t.name)).toEqual([
      "get_workflow",
      "get_operator_result",
      "list_operator_types",
      "get_operator_schema",
      "load_skill",
      "read_doc",
      "deleteOperator",
      "modifyOperator",
    ]);
    expect(
      agent
        .getSystemInfo()
        .tools.filter(t => !t.enabled)
        .map(t => t.name)
    ).toEqual(["addOperator"]);
  });

  describe("skills", () => {
    const pythonGuide = (): string => getSkills().find(skill => skill.name === "python-udf")!.body;

    test("load_skill cannot be switched off", async () => {
      // The prompt sends the model to it, and nothing else holds a skill's guide.
      const model = textModel("ok");
      const agent = makeAgentWith(model);
      agent.updateSettings({ disabledTools: new Set(["load_skill", "modifyOperator"]) });
      await agent.sendMessage("go");
      const call = (model as any).doGenerateCalls[0];
      expect(call.tools.map((t: any) => t.name)).toEqual([
        "get_workflow",
        "get_operator_result",
        "list_operator_types",
        "get_operator_schema",
        "load_skill",
        "read_doc",
        "deleteOperator",
        "addOperator",
      ]);
      expect(agent.getSystemInfo().tools.map(t => [t.name, t.enabled])).toEqual([
        ["get_workflow", true],
        ["get_operator_result", true],
        ["list_operator_types", true],
        ["get_operator_schema", true],
        ["load_skill", true],
        ["read_doc", true],
        ["deleteOperator", true],
        ["addOperator", true],
        ["modifyOperator", false],
      ]);
    });

    test("the model is offered load_skill with the shipped skills as the only names it takes", async () => {
      const model = textModel("ok");
      const agent = makeAgentWith(model);
      await agent.sendMessage("go");
      const offered = (model as any).doGenerateCalls[0].tools.find((t: any) => t.name === "load_skill");
      expect(offered.description).toBe("Return the guide of the skill with this name.");
      expect(offered.inputSchema.properties.name.enum).toEqual(getSkills().map(skill => skill.name));
      expect(offered.inputSchema.required).toEqual(["name"]);
      // The tools tab of the agent panel shows the same description.
      expect(agent.getSystemInfo().tools.find(t => t.name === "load_skill")?.description).toBe(offered.description);
    });

    test("the prompt the model reads lists exactly the skills that load_skill takes in the same call", async () => {
      const model = textModel("ok");
      const agent = makeAgentWith(model);
      await agent.initialize();
      await agent.sendMessage("go");
      const call = (model as any).doGenerateCalls[0];
      const system: string = promptOf(call)[0].system;
      const listed = system
        .slice(system.indexOf("\n## Skills\n"))
        .split("\n")
        .filter(line => line.startsWith("- "))
        .map(line => line.slice(2, line.indexOf(": ")));
      const offered = call.tools.find((t: any) => t.name === "load_skill");
      expect(listed).toEqual(offered.inputSchema.properties.name.enum);
      expect(listed).toEqual(getSkills().map(skill => skill.name));
    });

    test("a loaded skill's guide stays in the conversation, where every later model call reads it", async () => {
      const model = scriptedModel([{ call: "load_skill", input: { name: "python-udf" } }, "done", "again"]);
      const agent = makeAgentWith(model);
      await agent.sendMessage("write a python udf");
      await agent.sendMessage("and another");
      const guide = pythonGuide();
      expect(guide).toStartWith("# Python UDF Guide\n");
      expect(guide).toContain("class ProcessTupleOperator(UDFOperatorV2):");
      expect(guide).toContain("### Important Rules");
      const calls = (model as any).doGenerateCalls.map(promptOf);
      expect(calls).toHaveLength(3);
      // No guide reaches the model before it asks for one.
      expect(calls[0]).toEqual([{ system: "SYS-XYZ" }, { user: "write a python udf" }]);
      expect(calls[1]).toEqual([
        { system: "SYS-XYZ" },
        { user: "write a python udf" },
        { assistant: [{ call: "load_skill", input: { name: "python-udf" } }] },
        { tool: [{ result: "load_skill", output: { type: "text", value: guide } }] },
      ]);
      // The next turn still begins with it, so the model does not load the skill again.
      expect(calls[2]).toEqual([...calls[1], { assistant: ["done"] }, { user: "and another" }]);
      // The step keeps the guide as the call's result, and it is not an error.
      const steps = agent.getAllSteps();
      expect(steps[1].toolCalls).toEqual([{ toolName: "load_skill", toolCallId: "c1", input: { name: "python-udf" } }]);
      expect(steps[1].toolResults).toEqual([{ toolCallId: "c1", output: guide, isError: false }]);
      expect(toolOutputsOf(steps[2].inputMessages)).toEqual([["load_skill", { type: "text", value: guide }]]);
      // Loading a skill reads no backend.
      expect(urls).toEqual([]);
    });

    test("load_skill refuses a name that is not a skill, and the model reads which names are", async () => {
      const model = scriptedModel([{ call: "load_skill", input: { name: "java-udf" } }, "done"]);
      const agent = makeAgentWith(model);
      await agent.sendMessage("write a java udf");
      const refused = agent.getAllSteps()[1].toolResults?.[0];
      expect(refused?.isError).toBe(true);
      expect(String(refused?.output)).toContain("python-udf");
      expect(String(refused?.output)).toContain("r-udf");
      const nextPrompt = JSON.stringify(promptOf((model as any).doGenerateCalls[1]));
      expect(nextPrompt).toContain("python-udf");
      expect(nextPrompt).toContain("r-udf");
      // No guide came back.
      expect(nextPrompt).not.toContain("UDF Guide");
    });

    test("an agent given its own skills lists them in its prompt and takes them in load_skill, and no others", async () => {
      const custom: Skill[] = [{ name: "custom", description: "Covers custom tasks.", body: "CUSTOM GUIDE" }];
      const model = scriptedModel([{ call: "load_skill", input: { name: "custom" } }, "done"]);
      const agent = makeAgentWith(model, custom);
      await agent.initialize();
      await agent.sendMessage("go");
      const call = (model as any).doGenerateCalls[0];
      expect(promptOf(call)[0].system).toBe(buildSystemPrompt(custom));
      expect(promptOf(call)[0].system).toEndWith("\n- custom: Covers custom tasks.\n");
      expect(call.tools.find((t: any) => t.name === "load_skill").inputSchema.properties.name.enum).toEqual(["custom"]);
      expect(agent.getAllSteps()[1].toolResults).toEqual([
        { toolCallId: "c1", output: "CUSTOM GUIDE", isError: false },
      ]);
    });

    test("an agent given no skills offers no load_skill tool, and its prompt has no Skills section", async () => {
      const model = textModel("ok");
      const agent = makeAgentWith(model, []);
      await agent.initialize();
      await agent.sendMessage("go");
      const call = (model as any).doGenerateCalls[0];
      expect(call.tools.map((t: any) => t.name)).toEqual([
        "get_workflow",
        "get_operator_result",
        "list_operator_types",
        "get_operator_schema",
        "read_doc",
        "deleteOperator",
        "addOperator",
        "modifyOperator",
      ]);
      expect(agent.getSystemInfo().tools.map(t => t.name)).not.toContain("load_skill");
      expect(agent.getSystemInfo().systemPrompt).toBe(buildSystemPrompt([]));
      expect(agent.getSystemInfo().systemPrompt).not.toContain("## Skills");
      expect(promptOf(call)[0].system).not.toContain("load_skill");
    });
  });

  describe("documentation", () => {
    test("read_doc cannot be switched off", async () => {
      // The texera-docs skill sends the model to it, and nothing else holds a page.
      const model = textModel("ok");
      const agent = makeAgentWith(model);
      agent.updateSettings({ disabledTools: new Set(["read_doc", "modifyOperator"]) });
      await agent.sendMessage("go");
      const call = (model as any).doGenerateCalls[0];
      const names: string[] = call.tools.map((t: any) => t.name);
      expect(names).toContain("read_doc");
      expect(names).not.toContain("modifyOperator");
      expect(agent.getSystemInfo().tools.filter(t => !t.enabled)).toHaveLength(1);
      const offered = call.tools.find((t: any) => t.name === "read_doc");
      expect(offered.description).toStartWith("Read a page of the Texera documentation.");
      expect(offered.inputSchema.required).toEqual(["path"]);
      // The tools tab of the agent panel shows the same description.
      expect(agent.getSystemInfo().tools.find(t => t.name === "read_doc")?.description).toBe(offered.description);
    });

    test("an offset the schema refuses comes back to the model as an error, and the conversation goes on", async () => {
      const model = scriptedModel([{ call: "read_doc", input: { path: "overview", offset: -1 } }, "done"]);
      const agent = makeAgentWith(model);
      const result = await agent.sendMessage("read on");
      expect(result.response).toBe("done");
      const refused = agent.getAllSteps()[1].toolResults?.[0];
      expect(refused?.isError).toBe(true);
      // The error names the argument, and the next model call reads it.
      expect(String(refused?.output)).toContain("offset");
      const next = promptOf((model as any).doGenerateCalls[1]);
      expect(JSON.stringify(next[next.length - 1])).toContain("offset");
    });

    test("a page read_doc returns stays in the conversation, where the next model call reads it", async () => {
      const model = scriptedModel([{ call: "read_doc", input: { path: "overview" } }, "done"]);
      const agent = makeAgentWith(model);
      await agent.sendMessage("what is a dataset?");
      const result = agent.getAllSteps()[1].toolResults?.[0];
      expect(result?.isError).toBe(false);
      // The page under its path and its link on the published site.
      const page =
        "overview (https://texera.apache.org/docs/latest/overview/)\n\n" +
        "Texera runs workflows of operators.\n\n## Datasets\n\nA dataset holds files.";
      expect(result?.output).toBe(page);
      const calls = (model as any).doGenerateCalls.map(promptOf);
      expect(calls).toHaveLength(2);
      expect(calls[1]).toEqual([
        { system: "SYS-XYZ" },
        { user: "what is a dataset?" },
        { assistant: [{ call: "read_doc", input: { path: "overview" } }] },
        { tool: [{ result: "read_doc", output: { type: "text", value: page } }] },
      ]);
      // Reading a page reads no backend, and changes nothing in the workflow.
      expect(urls).toEqual([]);
      expect(agent.getWorkflowState().getAllOperators()).toEqual([]);
    });

    test("the prompt lists the texera-docs skill, whose guide names read_doc", async () => {
      const model = scriptedModel([{ call: "load_skill", input: { name: "texera-docs" } }, "done"]);
      const agent = makeAgentWith(model);
      await agent.initialize();
      await agent.sendMessage("how do I upload a file?");
      const call = (model as any).doGenerateCalls[0];
      expect(promptOf(call)[0].system).toContain("\n- texera-docs: ");
      expect(call.tools.find((t: any) => t.name === "load_skill").inputSchema.properties.name.enum).toContain(
        "texera-docs"
      );
      const guide = agent.getAllSteps()[1].toolResults?.[0];
      expect(guide?.isError).toBe(false);
      expect(String(guide?.output)).toStartWith("# Texera Documentation\n");
      expect(String(guide?.output)).toContain("read them with `read_doc`");
    });

    test("an agent given no documentation offers no read_doc and no texera-docs skill, and keeps the other skills", async () => {
      const model = scriptedModel([{ call: "load_skill", input: { name: "texera-docs" } }, "done"]);
      const agent = makeAgentWith(model, undefined, null);
      await agent.initialize();
      await agent.sendMessage("how do I upload a file?");
      const call = (model as any).doGenerateCalls[0];
      // The tools: no read_doc, in the model call or in the tools tab.
      expect(call.tools.map((t: any) => t.name)).toEqual([
        "get_workflow",
        "get_operator_result",
        "list_operator_types",
        "get_operator_schema",
        "load_skill",
        "deleteOperator",
        "addOperator",
        "modifyOperator",
      ]);
      expect(agent.getSystemInfo().tools.map(t => t.name)).not.toContain("read_doc");
      // The prompt: no line for the skill, and nothing else that names the tool.
      const system: string = promptOf(call)[0].system;
      expect(system).toBe(agent.getSystemInfo().systemPrompt);
      expect(system).not.toContain("texera-docs");
      expect(system).not.toContain("read_doc");
      expect(system).toContain("\n- python-udf: ");
      expect(system).toContain("\n- r-udf: ");
      // load_skill: the skill is shipped, and is not among the names it takes.
      const shipped = getSkills().map(skill => skill.name);
      expect(shipped).toContain("texera-docs");
      const offered = call.tools.find((t: any) => t.name === "load_skill").inputSchema.properties.name.enum;
      expect(offered).toEqual(shipped.filter(name => name !== "texera-docs"));
      // The model that asks for it anyway is refused, and reads no guide to a tool it does not have.
      const refused = agent.getAllSteps()[1].toolResults?.[0];
      expect(refused?.isError).toBe(true);
      expect(String(refused?.output)).not.toContain("# Texera Documentation");
      expect(JSON.stringify(promptOf((model as any).doGenerateCalls[1]))).not.toContain("read_doc");
    });

    test("an agent given no documentation and only the texera-docs skill has no skill left", async () => {
      const only: Skill[] = [{ name: "texera-docs", description: "Covers the documentation.", body: "GUIDE" }];
      const model = textModel("ok");
      const agent = makeAgentWith(model, only, null);
      await agent.initialize();
      await agent.sendMessage("go");
      const names: string[] = (model as any).doGenerateCalls[0].tools.map((t: any) => t.name);
      expect(names).not.toContain("load_skill");
      expect(names).not.toContain("read_doc");
      expect(agent.getSystemInfo().systemPrompt).toBe(buildSystemPrompt([]));
    });

    test("an agent given no documentation setting reads the service's", async () => {
      const model = textModel("ok");
      const agent = new TexeraAgent({
        model,
        modelType: "test-model",
        agentId: "agent-1",
        agentName: "Agent 1",
        ownerUid: 1,
      });
      liveAgents.push(agent);
      await agent.sendMessage("go");
      const names: string[] = (model as any).doGenerateCalls[0].tools.map((t: any) => t.name);
      // Whether or not this machine has the documentation, the tool is there when the pages are.
      expect(names.includes("read_doc")).toBe(getDocsPages() !== null);
    });
  });

  describe("operator types", () => {
    const op = (operatorType: string, description: string) => ({
      operatorType,
      jsonSchema: { type: "object", properties: {} },
      additionalMetadata: {
        userFriendlyName: operatorType,
        operatorDescription: description,
        inputPorts: [],
        outputPorts: [{}],
      },
    });
    let saved: unknown;

    beforeEach(() => {
      saved = (WorkflowSystemMetadata as any).instance;
      (WorkflowSystemMetadata as any).instance = undefined;
      WorkflowSystemMetadata.getInstance().loadFromMetadata({
        operators: [op("Split", "Split data to two different ports"), op("CSVFileScan", "Read a CSV file")],
      } as any);
    });

    afterEach(() => {
      (WorkflowSystemMetadata as any).instance = saved;
    });

    test("an agent with default settings lists the types, then looks up and adds any of them", async () => {
      // No list of allowed types stands between the agent and the metadata.
      const agent = makeAgentWith(
        scriptedModel([
          { call: "list_operator_types", input: {} },
          { call: "get_operator_schema", input: { operatorTypes: ["Split"] } },
          { call: "addOperator", input: { operatorId: "op1", operatorType: "Split", properties: {}, summary: "s" } },
          "done",
        ])
      );
      compileOk();
      await agent.sendMessage("split the data");
      const [listed, lookedUp, added] = agent.getAllSteps().slice(1, 4);
      expect(listed.toolResults?.[0]?.output).toBe(
        "CSVFileScan: Read a CSV file\nSplit: Split data to two different ports"
      );
      expect(JSON.parse(String(lookedUp.toolResults?.[0]?.output))).toEqual({
        Split: { description: "Split data to two different ports", properties: {}, required: [] },
      });
      expect(added.toolResults?.[0]?.isError).toBeFalsy();
      expect(
        agent
          .getWorkflowState()
          .getAllOperators()
          .map(o => o.operatorType)
      ).toEqual(["Split"]);
    });

    test("the lookup and the add tool refuse a type that does not exist", async () => {
      const agent = makeAgentWith(
        scriptedModel([
          { call: "get_operator_schema", input: { operatorTypes: ["Pivot"] } },
          { call: "addOperator", input: { operatorId: "op1", operatorType: "Pivot", properties: {}, summary: "s" } },
          "done",
        ])
      );
      await agent.sendMessage("pivot the data");
      const [lookedUp, added] = agent.getAllSteps().slice(1, 3);
      // Both answer in the same shape, as every tool does.
      expect(lookedUp.toolResults?.[0]).toMatchObject({
        isError: true,
        output: "[ERROR] No such operator types: Pivot. list_operator_types names the types that exist.",
      });
      expect(added.toolResults?.[0]?.isError).toBe(true);
      expect(String(added.toolResults?.[0]?.output)).toStartWith(
        '[ERROR] Unknown operator type: "Pivot". list_operator_types names the types that exist.'
      );
      expect(agent.getWorkflowState().getAllOperators()).toEqual([]);
    });

    test("a lookup of more than 20 types is refused with a hint to ask again", async () => {
      const model = scriptedModel([
        { call: "get_operator_schema", input: { operatorTypes: Array.from({ length: 21 }, () => "Split") } },
        "done",
      ]);
      const agent = makeAgentWith(model);
      await agent.sendMessage("look up everything");
      const lookedUp = agent.getAllSteps()[1];
      expect(lookedUp.toolResults?.[0]?.isError).toBe(true);
      expect(String(lookedUp.toolResults?.[0]?.output)).toContain(
        "Ask for at most 20 operator types in one call, then call again for the rest."
      );
      // The model reads the hint in the next call, and no schema came back.
      const nextPrompt = JSON.stringify(promptOf((model as any).doGenerateCalls[1]));
      expect(nextPrompt).toContain("Ask for at most 20 operator types in one call, then call again for the rest.");
      expect(nextPrompt).not.toContain("Split data to two different ports");
    });
  });

  test("caps the loop at maxSteps", async () => {
    // The cap is the only thing standing between a looping model and an unbounded run.
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        if (n > 20) throw new Error("runaway");
        return {
          content: [
            {
              type: "tool-call",
              toolCallId: "c" + n,
              toolName: "deleteOperator",
              input: JSON.stringify({ operatorId: "ghost" }),
            },
          ],
          finishReason: finish("tool-calls"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    agent.updateSettings({ maxSteps: 2 });
    await agent.sendMessage("go");
    expect(n).toBe(2);
    // The user's message, the two model steps the limit allows, and the notice that it was reached.
    expect(agent.getAllSteps().map(s => s.stepId)).toEqual([0, 1, 2, 3]);
  });

  test("second turn chains on and reads turn 1 as native messages", async () => {
    const model = textModel("a", 1, 1);
    const agent = makeAgentWith(model);
    await agent.sendMessage("one");
    const headAfter1 = agent.getHead();
    await agent.sendMessage("two");
    const steps = agent.getAllSteps();
    expect(steps.map(s => s.stepId)).toEqual([0, 1, 0, 1]);
    expect(steps[2].parentId).toBe(headAfter1);
    expect(steps[0].messageId).not.toBe(steps[2].messageId);
    expect(steps[2].messageId).toMatch(/^msg-agent-1-2-\d+$/);
    expect(steps[3].id).toMatch(/^step-agent-1-4-\d+$/);
    expect(promptOf((model as any).doGenerateCalls[1])).toEqual([
      { system: "SYS-XYZ" },
      { user: "one" },
      { assistant: ["a"] },
      { user: "two" },
    ]);
  });

  test("abandoned branch is invisible to the model", async () => {
    // Branches are how a retried turn discards its predecessor; if the abandoned one still reached
    // the prompt the model would answer against history the user already rejected.
    const model = textModel("a", 1, 1);
    const agent = makeAgentWith(model);
    await agent.sendMessage("first");
    (agent as any).head = agent.getAllSteps()[0].id;
    await agent.sendMessage("second");
    expect(promptOf((model as any).doGenerateCalls[1])).toEqual([
      { system: "SYS-XYZ" },
      { user: "first" },
      { user: "second" },
    ]);
    expect(agent.getAllSteps().length).toBe(4);
    expect(agent.getVisibleReActSteps().length).toBe(3);
  });

  test("a stopped turn keeps its finished steps and tells the next turn it was stopped", async () => {
    let agent!: TexeraAgent;
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        if (n === 1) {
          agent.stop();
          return {
            content: [
              {
                type: "tool-call",
                toolCallId: "c1",
                toolName: "deleteOperator",
                input: JSON.stringify({ operatorId: "ghost" }),
              },
            ],
            finishReason: finish("tool-calls"),
            usage: usage(1, 1),
            warnings: [],
          } as any;
        }
        return {
          content: [{ type: "text", text: "ok" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    agent = makeAgentWith(model);
    await agent.sendMessage("go");
    await agent.sendMessage("next");
    expect(promptOf((model as any).doGenerateCalls[1])).toEqual([
      { system: "SYS-XYZ" },
      { user: "go" },
      { assistant: [{ call: "deleteOperator", input: { operatorId: "ghost" } }] },
      {
        tool: [{ result: "deleteOperator", output: { type: "text", value: "[ERROR] Operator ghost not found" } }],
      },
      { assistant: ["Generation stopped by user."] },
      { user: "next" },
    ]);
  });

  test("a failed turn's error is part of the next turn's history", async () => {
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        if (n++ === 0) throw new Error("nope");
        return {
          content: [{ type: "text", text: "ok" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    await agent.sendMessage("one");
    await agent.sendMessage("two");
    expect(promptOf((model as any).doGenerateCalls[1])).toEqual([
      { system: "SYS-XYZ" },
      { user: "one" },
      { assistant: ["Error: nope"] },
      { user: "two" },
    ]);
  });

  test("clearHistory leaves nothing of the earlier turns for the model", async () => {
    const model = textModel("a", 1, 1);
    const agent = makeAgentWith(model);
    await agent.sendMessage("one");
    agent.clearHistory();
    await agent.sendMessage("two");
    expect(promptOf((model as any).doGenerateCalls[1])).toEqual([{ system: "SYS-XYZ" }, { user: "two" }]);
  });

  test("compiles nothing until the model asks; get_workflow then compiles with the user's token", async () => {
    const model = scriptedModel([{ call: "get_workflow", input: {} }, "ok"]);
    const agent = makeAgentWith(model);
    agent.getWorkflowState().addOperator(srcOp("op-1", { fileName: "f.csv" }) as any);
    agent.getWorkflowResultState().set("op-1", INITIAL_STEP_ID, completedSummary([{ a: 1 }, { a: 2 }]));
    let compileHeaders: any;
    fetchSpy.mockImplementation((async (u: any, init: any) => {
      urls.push(String(u));
      compileHeaders = init?.headers;
      return {
        ok: true,
        json: async () => ({
          operatorOutputSchemas: { "op-1": { "0_0": [{ attributeName: "a", attributeType: "integer" }] } },
          operatorErrors: {},
        }),
      } as any;
    }) as any);
    const res = await agent.sendMessage("look");
    expect(res.error).toBeUndefined();
    // One compile, made by the one get_workflow call, not one per model call.
    expect(urls).toEqual(["http://localhost:9090/api/compile"]);
    expect(compileHeaders.Authorization).toBe("Bearer user-token");
    const listing = agent.getAllSteps()[1].toolResults?.[0].output as string;
    expect(listing).toContain("Output Schema: [a: integer]");
    expect(listing).toContain("Properties:\n  fileName: f.csv");
    // The listing says the operator has a result and its size; the records are left to get_operator_result.
    expect(listing).toContain("Result: 2 rows, 1 column");
    expect(listing).not.toContain("Output table shape");
  });

  test("a plan that cannot be built still gets listed, without schemas, and the turn answers", async () => {
    const model = scriptedModel([{ call: "get_workflow", input: {} }, "still-here"]);
    const agent = makeAgentWith(model);
    const ws = agent.getWorkflowState();
    ws.addOperator({ ...srcOp("src"), outputPorts: undefined } as any);
    ws.addOperator({ ...srcOp("dst"), inputPorts: [{ portID: "input-0" }] } as any);
    ws.addLink({
      linkID: "l1",
      source: { operatorID: "src", portID: "output-0" },
      target: { operatorID: "dst", portID: "input-0" },
    } as any);
    const res = await agent.sendMessage("hi");
    expect(res.response).toBe("still-here");
    expect(res.error).toBeUndefined();
    const listing = agent.getAllSteps()[1].toolResults?.[0].output as string;
    expect(listing).toContain("### Operator `src` (CSVFileScan)");
    expect(listing).toContain("No schemas: compiling the workflow failed (");
    expect(urls).toEqual([]);
  });

  test("reports a model failure as an error step", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw new Error("model exploded");
      },
    });
    const agent = makeAgentWith(model);
    const res = await agent.sendMessage("hi");
    const steps = agent.getAllSteps();
    expect(res).toEqual({
      response: "",
      messages: [],
      usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
      stopped: false,
      error: "model exploded",
    });
    expect(steps.map(s => [s.role, s.stepId, s.content, s.isBegin, s.isEnd])).toEqual([
      ["user", 0, "hi", true, true],
      ["agent", 1, "Error: model exploded", false, true],
    ]);
    expect(agent.getHead()).toBe(steps[1].id);
    expect(agent.getState()).toBe(AgentState.AVAILABLE);
    expect((agent as any).abortController).toBeNull();
    expect((agent as any).currentMessageId).toBeUndefined();
  });

  test("a non-Error throw is stringified", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw "just-a-string";
      },
    });
    const agent = makeAgentWith(model);
    const res = await agent.sendMessage("hi");
    expect(res.error).toBe("just-a-string");
    expect(agent.getAllSteps()[1].content).toBe("Error: just-a-string");
  });

  test.each([null, undefined, false, 0, ""])("a falsy throw resolves as an error step: %p", async thrown => {
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw thrown;
      },
    });
    const agent = makeAgentWith(model);
    const res = await agent.sendMessage("hi");
    const expected = String(thrown);
    expect(res).toEqual({
      response: "",
      messages: [],
      usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
      stopped: false,
      error: expected,
    });
    expect(agent.getAllSteps()[1].content).toBe(`Error: ${expected}`);
  });

  test("a failed turn stays on the branch", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw new Error("nope");
      },
    });
    const agent = makeAgentWith(model);
    await agent.sendMessage("one");
    const headAfter1 = agent.getHead();
    await agent.sendMessage("two");
    expect(agent.getAllSteps()[2].parentId).toBe(headAfter1);
    expect(agent.getVisibleReActSteps().length).toBe(4);
  });

  test("reports a cancelled run as stopped and swallows the real error", async () => {
    let agent!: TexeraAgent;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        agent.stop();
        throw new Error("real-provider-failure");
      },
    });
    agent = makeAgentWith(model);
    const res = await agent.sendMessage("hi");
    const steps = agent.getAllSteps();
    expect(res).toEqual({
      response: "",
      messages: [],
      usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
      stopped: true,
    });
    expect(res.error).toBeUndefined();
    expect(steps.map(s => [s.role, s.stepId, s.content, s.isBegin, s.isEnd])).toEqual([
      ["user", 0, "hi", true, true],
      ["agent", 1, "Generation stopped by user.", false, true],
    ]);
    expect(JSON.stringify(steps)).not.toContain("real-provider-failure");
    expect(agent.getHead()).toBe(steps[1].id);
    expect(agent.getState()).toBe(AgentState.AVAILABLE);
  });

  test("an AbortError-named provider error reads as a user stop", async () => {
    // Providers signal cancellation by name rather than by type, so the name is what has to be read.
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw Object.assign(new Error("boom"), { name: "AbortError" });
      },
    });
    const agent = makeAgentWith(model);
    const res = await agent.sendMessage("hi");
    expect(res.stopped).toBe(true);
    expect(res.error).toBeUndefined();
    expect(agent.getAllSteps()[1].content).toBe("Generation stopped by user.");
  });

  test("stop() mid-run prevents the next model call and keeps the partial step", async () => {
    // Stopping has to be observable at the next step boundary, and the work already done has to
    // survive - otherwise pressing stop silently discards the turn.
    let agent!: TexeraAgent;
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        agent.stop();
        return {
          content: [
            {
              type: "tool-call",
              toolCallId: "c" + n,
              toolName: "deleteOperator",
              input: JSON.stringify({ operatorId: "ghost" }),
            },
          ],
          finishReason: finish("tool-calls"),
          usage: usage(5, 5),
          warnings: [],
        } as any;
      },
    });
    agent = makeAgentWith(model);
    const res = await agent.sendMessage("go");
    expect(n).toBe(1);
    expect(res.stopped).toBe(true);
    expect(res.usage.totalTokens).toBe(0);
    expect(res.messages).toEqual([]);
    expect(agent.getAllSteps().map(s => [s.role, s.stepId, s.isEnd])).toEqual([
      ["user", 0, true],
      ["agent", 1, false],
      ["agent", 2, true],
    ]);
    expect(agent.getHead()).toBe(agent.getAllSteps()[2].id);
  });

  test("destroy() mid-run aborts the run and prevents the next model call", async () => {
    // Deleting an agent destroys it. A run still in flight must not go on calling the model and
    // executing operators with the user's token after the agent is gone.
    let agent!: TexeraAgent;
    let signal: AbortSignal | undefined;
    const announced: string[] = [];
    const model = new MockLanguageModelV4({
      doGenerate: async ({ abortSignal }) => {
        signal = abortSignal;
        agent.destroy();
        return {
          content: [
            { type: "tool-call", toolCallId: "c1", toolName: "deleteOperator", input: '{"operatorId":"ghost"}' },
          ],
          finishReason: finish("tool-calls"),
          usage: usage(5, 5),
          warnings: [],
        } as any;
      },
    });
    agent = makeAgentWith(model);
    agent.setStepCallback(step => announced.push(step.content));
    const deleteExecute = spyOn((agent as any).tools.deleteOperator, "execute");
    const res = await agent.sendMessage("go");
    expect(signal?.aborted).toBe(true);
    expect(model.doGenerateCalls).toHaveLength(1);
    expect(res.stopped).toBe(true);
    expect(res.messages).toEqual([]);
    // The tool call in the answer that raced the destroy does not run.
    expect(deleteExecute).not.toHaveBeenCalled();
    // Steps the run records after the destroy reach no subscriber and are not kept.
    expect(announced).toEqual(["go"]);
    expect(agent.getAllSteps()).toEqual([]);
    expect(agent.getState()).toBe(AgentState.AVAILABLE);
  });

  test("mid-run state is GENERATING", async () => {
    let release!: () => void;
    const gate = new Promise<void>(r => (release = r));
    const observed: string[] = [];
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        await gate;
        return {
          content: [{ type: "text", text: "x" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    const p = agent.sendMessage("hi");
    await new Promise(r => setTimeout(r, 5));
    observed.push(agent.getState());
    release();
    await p;
    expect(observed).toEqual([AgentState.GENERATING]);
    expect(agent.getState()).toBe(AgentState.AVAILABLE);
  });

  test("a second sendMessage while one is in flight is rejected, not interleaved (#8711)", async () => {
    let release!: () => void;
    const gate = new Promise<void>(r => (release = r));
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        await gate;
        return {
          content: [{ type: "text", text: "x" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    const first = agent.sendMessage("first");

    expect(agent.getState()).toBe(AgentState.GENERATING);
    await expect(agent.sendMessage("second")).rejects.toThrow("busy");

    release();
    await first;
    expect(agent.getState()).toBe(AgentState.AVAILABLE);
  });

  test("a stop while idle does not wedge the next sendMessage", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: async () =>
        ({
          content: [{ type: "text", text: "x" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        }) as any,
    });
    const agent = makeAgentWith(model);

    agent.stop();
    expect(agent.getState()).toBe(AgentState.AVAILABLE);

    const res = await agent.sendMessage("after idle stop");
    expect(res.error).toBeUndefined();
    expect(agent.getState()).toBe(AgentState.AVAILABLE);
  });
});

/**
 * With a delegate config the agent talks to the backend, so these drive it through `fetch`.
 *
 * One trap. Setting a delegate config makes the first turn refresh from the backend, and that
 * refresh replaces the whole workflow — so operators have to arrive through `dispatch`'s stub
 * rather than being seeded on the agent. Destruction, which is what cancels the auto-persist
 * debounce, is centralized in the root `afterEach` so it runs even when a test fails mid-way.
 */
describe("delegate mode", () => {
  const wfBody = (ops: any[]) => ({
    wid: 7,
    name: "w",
    content: {
      operators: ops,
      links: [],
      operatorPositions: {},
      commentBoxes: [],
      settings: { dataTransferBatchSize: 400 },
    },
  });

  /** Routes each backend call the agent makes to a canned body, and records the URL. */
  function dispatch(execBody: any, seed: any = srcOp("op-1")) {
    fetchSpy.mockImplementation((async (u: any) => {
      const url = String(u);
      urls.push(url);
      if (url.includes("/api/compile"))
        return { ok: true, json: async () => ({ operatorOutputSchemas: {}, operatorErrors: {} }) } as any;
      if (url.includes("/api/workflow/persist")) return { ok: true, json: async () => wfBody([]) } as any;
      if (url.includes("/api/workflow/")) return { ok: true, json: async () => wfBody([seed]) } as any;
      return { ok: true, json: async () => execBody } as any;
    }) as any);
  }

  /** A completed run in the backend's legacy sync-execution wire shape, which
   *  `adaptLegacySyncExecutionResult` validates and converts into OperatorExecutionSummary values.
   *  The field is `operators`, not `operatorResults`: a body the schema rejects is recorded as a
   *  FAILED result, so the tests below check the adapted state and not only the step key. */
  const okExec = {
    success: true,
    state: "Completed",
    operators: {
      "op-1": {
        state: "Completed",
        inputTuples: 0,
        outputTuples: 1,
        resultMode: "table",
        totalRowCount: 1,
        result: [{ z: 9 }],
      },
    },
  };

  test("compiles with the delegating user's token (compile service is JWT-protected)", async () => {
    dispatch(okExec);
    const compileHeaders: unknown[] = [];
    const routed = fetchSpy.getMockImplementation()!;
    fetchSpy.mockImplementation((async (u: any, init?: RequestInit) => {
      if (String(u).includes("/api/compile")) compileHeaders.push(init?.headers);
      return routed(u, init);
    }) as any);
    const agent = makeAgentWith(scriptedModel([{ call: "get_workflow", input: {} }, "ok"]));
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7 });
    await agent.sendMessage("go");
    expect(compileHeaders).toEqual([{ Authorization: "Bearer tok", "Content-Type": "application/json" }]);
  });

  test("refreshes the workflow once, on the first turn only", async () => {
    dispatch(okExec);
    const model = textModel("ok", 1, 1);
    const agent = makeAgentWith(model);
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7 });
    await agent.sendMessage("one");
    const retrieves = () => urls.filter(u => u.includes("/api/workflow/7")).length;
    expect(retrieves()).toBe(1);
    expect(
      agent
        .getWorkflowState()
        .getAllOperators()
        .map((o: any) => o.operatorID)
    ).toEqual(["op-1"]);
    expect(agent.getAllSteps()[0].beforeWorkflowContent?.operators.length).toBe(1);
    await agent.sendMessage("two");
    expect(retrieves()).toBe(1);
  });

  test("a failed refresh is swallowed", async () => {
    fetchSpy.mockImplementation((async (u: any) => {
      urls.push(String(u));
      return { ok: false, status: 500, statusText: "err", text: async () => "boom" } as any;
    }) as any);
    const model = textModel("still-ok", 1, 1);
    const agent = makeAgentWith(model);
    agent.getWorkflowState().addOperator(srcOp("local-op") as any);
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7 });
    const res = await agent.sendMessage("hi");
    expect(res.response).toBe("still-ok");
    expect(
      agent
        .getWorkflowState()
        .getAllOperators()
        .map((o: any) => o.operatorID)
    ).toEqual(["local-op"]);
  });

  test("modifyOperator executes the operator inside the call, so a later turn still reads the result", async () => {
    dispatch(okExec);
    const vSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
      isValid: true,
    } as any);
    try {
      const model = scriptedModel([{ call: "modifyOperator", input: { operatorId: "op-1", summary: "renamed" } }, "d"]);
      const agent = makeAgentWith(model);
      agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "w" });
      await agent.sendMessage("modify it");
      const steps = agent.getAllSteps();
      // The tool call is the only thing that executes the operator: nothing executes it again after the step.
      expect(urls.filter(u => u.includes("/api/execution/7/0/run"))).toHaveLength(1);
      // The call changed the workflow, so its result is filed under the step that made the call.
      const entry = agent.getWorkflowResultState().get("op-1");
      expect(entry?.stepId).toBe(steps[1].id);
      expect(entry?.operatorInfo.state).toBe(OperatorState.COMPLETED);
      expect(entry?.operatorInfo.resultSummary?.totalTuplesCount).toBe(1);
      // The execution's result is part of the tool result, and a later turn finds it there;
      // get_workflow only says that the operator has a result and how big it is.
      const result = "Operator op-1 modified\nExecuted operator op-1\nOutput table shape: (1, 1)\n\tz\n0\t9";
      expect(steps[1].toolResults).toEqual([{ toolCallId: "c1", output: result, isError: false }]);
      await agent.sendMessage("and now?");
      expect(toolOutputsOf(agent.getAllSteps().at(-1)?.inputMessages)).toEqual([
        ["modifyOperator", { type: "text", value: result }],
      ]);
    } finally {
      // A leaked always-valid stub would let the rejected-modification test below pass validation
      // and execute, so the restore has to survive a failed assertion.
      vSpy.mockRestore();
    }
  });

  test("sends only native messages in delegate mode too, and get_workflow reports the filed result", async () => {
    dispatch(okExec);
    const vSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
      isValid: true,
    } as any);
    try {
      const model = scriptedModel([
        { call: "modifyOperator", input: { operatorId: "op-1", summary: "renamed" } },
        { call: "get_workflow", input: {} },
        "done",
        "again",
      ]);
      const agent = makeAgentWith(model);
      agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "w" });
      await agent.sendMessage("modify it");
      await agent.sendMessage("and now?");
      const calls = (model as any).doGenerateCalls.map(promptOf);
      expect(calls).toHaveLength(4);
      for (let i = 1; i < calls.length; i++) expect(calls[i].slice(0, calls[i - 1].length)).toEqual(calls[i - 1]);
      expect(calls[3].filter((m: any) => "user" in m).map((m: any) => m.user)).toEqual(["modify it", "and now?"]);
      // The modify executed op-1, and renaming it does not make that result outdated.
      const listing = lastOf(calls[2]).tool[0].output.value;
      expect(listing).toContain("### Operator `op-1` (CSVFileScan)\nSummary: renamed");
      expect(listing).toContain("Result: 1 row, 1 column");
    } finally {
      vSpy.mockRestore();
    }
  });

  test("get_operator_result returns a filed result without executing anything", async () => {
    dispatch(okExec);
    const model = scriptedModel([{ call: "get_operator_result", input: { operatorId: "op-1" } }, "ok"]);
    const agent = makeAgentWith(model);
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "w" });
    agent.getWorkflowResultState().set("op-1", INITIAL_STEP_ID, completedSummary([{ z: 9 }]));
    await agent.sendMessage("what was the result?");
    expect(urls.filter(u => u.includes("/api/execution/"))).toEqual([]);
    expect(agent.getAllSteps()[1].toolResults?.[0].output).toBe(
      "Latest result of operator op-1:\nOutput table shape: (1, 1)\n\tz\n0\t9"
    );
  });

  test("a turn stopped while the changed operator executes keeps the change and ends as stopped", async () => {
    let agent!: TexeraAgent;
    dispatch(okExec);
    const routed = fetchSpy.getMockImplementation()!;
    fetchSpy.mockImplementation((async (u: any, init?: RequestInit) => {
      if (!String(u).includes("/api/execution/")) return routed(u, init);
      agent.stop();
      throw Object.assign(new Error("The operation was aborted."), { name: "AbortError" });
    }) as any);
    const vSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
      isValid: true,
    } as any);
    try {
      agent = makeAgentWith(
        scriptedModel([{ call: "modifyOperator", input: { operatorId: "op-1", summary: "renamed" } }, "d"])
      );
      agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "w" });
      const res = await agent.sendMessage("modify it");
      const steps = agent.getAllSteps();
      expect(res.stopped).toBe(true);
      expect(steps.map(step => step.content)).toEqual(["modify it", "", "Generation stopped by user."]);
      expect(steps[1].toolResults).toEqual([
        {
          toolCallId: "c1",
          output: "Operator op-1 modified\n[ERROR] Execution did not finish: The operation was aborted.",
          isError: false,
        },
      ]);
      expect(agent.getWorkflowState().getOperator("op-1")?.customDisplayName).toBe("renamed");
      expect(agent.getWorkflowResultState().get("op-1")).toBeUndefined();
    } finally {
      vSpy.mockRestore();
    }
  });

  test("destroying the agent while the changed operator executes aborts the execution", async () => {
    let agent!: TexeraAgent;
    dispatch(okExec);
    const routed = fetchSpy.getMockImplementation()!;
    // The execution request hangs until its signal aborts, so the run ends only if destroy()
    // reaches the in-flight request.
    fetchSpy.mockImplementation((async (u: any, init?: RequestInit) => {
      if (!String(u).includes("/api/execution/")) return routed(u, init);
      urls.push(String(u));
      setTimeout(() => agent.destroy(), 0);
      return new Promise((_, reject) =>
        init?.signal?.addEventListener("abort", () =>
          reject(Object.assign(new Error("The operation was aborted."), { name: "AbortError" }))
        )
      );
    }) as any);
    const vSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
      isValid: true,
    } as any);
    try {
      const model = scriptedModel([{ call: "modifyOperator", input: { operatorId: "op-1", summary: "renamed" } }, "d"]);
      agent = makeAgentWith(model);
      agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "w" });
      const res = await agent.sendMessage("modify it");
      expect(res.stopped).toBe(true);
      expect(model.doGenerateCalls).toHaveLength(1);
      expect(urls.filter(u => u.includes("/api/execution/"))).toHaveLength(1);
    } finally {
      vSpy.mockRestore();
    }
  });

  test("destroying the agent during the first turn's workflow refresh ends the turn before any model call", async () => {
    let agent!: TexeraAgent;
    let refreshSignal: AbortSignal | undefined;
    dispatch(okExec);
    const routed = fetchSpy.getMockImplementation()!;
    // The refresh resolves after the destroy, as a backend that ignores the abort would.
    fetchSpy.mockImplementation((async (u: any, init?: RequestInit) => {
      if (String(u).endsWith("/api/workflow/7")) {
        refreshSignal = init?.signal ?? undefined;
        agent.destroy();
      }
      return routed(u, init);
    }) as any);
    const model = scriptedModel(["never"]);
    agent = makeAgentWith(model);
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "w" });
    const res = await agent.sendMessage("go");
    expect(refreshSignal?.aborted).toBe(true);
    expect(res.stopped).toBe(true);
    expect(model.doGenerateCalls).toHaveLength(0);
    expect(agent.getWorkflowState().getWorkflowContent().operators).toEqual([]);
    expect(agent.getAllSteps()).toEqual([]);
  });

  test("executeOperator tool keys its result at the current head (the user step)", async () => {
    // The contrast with the modifyOperator test above is the point: an explicit executeOperator call
    // changes nothing, so its result already holds at the head the step started from.
    dispatch(okExec);
    const vSpy = spyOn(WorkflowSystemMetadata.getInstance(), "validateOperatorProperties").mockReturnValue({
      isValid: true,
    } as any);
    try {
      let n = 0;
      const model = new MockLanguageModelV4({
        doGenerate: async () => {
          n++;
          if (n === 1)
            return {
              content: [
                {
                  type: "tool-call",
                  toolCallId: "c1",
                  toolName: "executeOperator",
                  input: JSON.stringify({ operatorId: "op-1" }),
                },
              ],
              finishReason: finish("tool-calls"),
              usage: usage(1, 1),
              warnings: [],
            } as any;
          return {
            content: [{ type: "text", text: "d" }],
            finishReason: finish("stop"),
            usage: usage(1, 1),
            warnings: [],
          } as any;
        },
      });
      const agent = makeAgentWith(model);
      agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "w" });
      await agent.sendMessage("run it");
      const steps = agent.getAllSteps();
      expect(urls.filter(u => u.includes("/api/execution/")).length).toBe(1);
      expect(agent.getWorkflowResultState().get("op-1")?.stepId).toBe(steps[0].id);
    } finally {
      vSpy.mockRestore();
    }
  });

  test("an SDK-rejected modifyOperator is recorded as failed and does not run", async () => {
    dispatch(okExec);
    let n = 0;
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        n++;
        if (n === 1)
          return {
            content: [{ type: "tool-call", toolCallId: "c1", toolName: "modifyOperator", input: JSON.stringify({}) }],
            finishReason: finish("tool-calls"),
            usage: usage(1, 1),
            warnings: [],
          } as any;
        return {
          content: [{ type: "text", text: "d" }],
          finishReason: finish("stop"),
          usage: usage(1, 1),
          warnings: [],
        } as any;
      },
    });
    const agent = makeAgentWith(model);
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7 });
    await agent.sendMessage("bad call");
    const step = agent.getAllSteps()[1];
    expect(step.toolResults).toHaveLength(1);
    expect(step.toolResults?.[0]).toMatchObject({ toolCallId: "c1", isError: true });
    expect(toolOutputsOf(agent.getAllSteps()[2].inputMessages)).toEqual([
      [
        "modifyOperator",
        { type: "error-text", value: expect.stringContaining("Invalid input for tool modifyOperator") },
      ],
    ]);
    expect(urls.some(u => u.includes("/api/execution/"))).toBe(false);
  });

  test("a rejected modification suppresses the follow-up execution", async () => {
    // A modification the validator rejected did not change anything, so executing afterwards would run
    // the old workflow and report it as the result of the change.
    dispatch(okExec, srcOp("op-1", { fileName: "a.csv" }));
    const saved = (WorkflowSystemMetadata as any).instance;
    (WorkflowSystemMetadata as any).instance = undefined;
    try {
      WorkflowSystemMetadata.getInstance().loadFromMetadata({
        operators: [
          {
            operatorType: "CSVFileScan",
            jsonSchema: { type: "object", properties: { fileName: { type: "string" } }, required: ["fileName"] },
            additionalMetadata: { userFriendlyName: "CSV", operatorDescription: "csv" },
          },
        ],
      } as any);
      let n = 0;
      const model = new MockLanguageModelV4({
        doGenerate: async () => {
          n++;
          if (n === 1)
            return {
              content: [
                {
                  type: "tool-call",
                  toolCallId: "c1",
                  toolName: "modifyOperator",
                  input: JSON.stringify({ operatorId: "op-1", properties: { fileName: 123 }, summary: "s" }),
                },
              ],
              finishReason: finish("tool-calls"),
              usage: usage(1, 1),
              warnings: [],
            } as any;
          return {
            content: [{ type: "text", text: "d" }],
            finishReason: finish("stop"),
            usage: usage(1, 1),
            warnings: [],
          } as any;
        },
      });
      const agent = makeAgentWith(model);
      agent.setDelegateConfig({ userToken: "tok", workflowId: 7 });
      await agent.sendMessage("bad props");
      const step = agent.getAllSteps()[1];
      expect(String(step.toolResults?.[0]?.output)).toStartWith("[ERROR]");
      expect(urls.some(u => u.includes("/api/execution/"))).toBe(false);
    } finally {
      // The swap must be undone even on a failed assertion, or the stub metadata leaks into
      // every later test that touches the singleton.
      (WorkflowSystemMetadata as any).instance = saved;
    }
  });

  test("setDelegateWarehouse points an existing delegate at the current pick", async () => {
    // An agent created before the picker loaded carries no warehouse; every run
    // would be refused, and nothing in the agent panel could fix it (#7751).
    const agent = makeAgentWith(textModel("x"));
    agent.setDelegateWarehouse(42);
    expect((agent as any).delegateConfig).toBeUndefined();

    agent.setDelegateConfig({ userToken: "tok", workflowId: 7 });
    expect((agent as any).buildExecutionConfig().warehouseId).toBeUndefined();

    agent.setDelegateWarehouse(42);
    expect((agent as any).buildExecutionConfig().warehouseId).toBe(42);

    // An absent pick is a pick: clearing it keeps a stale id from riding the
    // next run and being refused while the feature is off.
    agent.setDelegateWarehouse(undefined);
    expect((agent as any).buildExecutionConfig().warehouseId).toBeUndefined();
  });

  test("buildExecutionConfig projects the delegate config and live settings", async () => {
    const agent = makeAgentWith(textModel("x"));
    expect((agent as any).buildExecutionConfig()).toBeUndefined();
    (agent as any).delegateConfig = { userToken: "tok", workflowId: 5, computingUnitId: 2, warehouseId: 42 };
    agent.updateSettings({
      executionTimeoutMs: 7000,
      maxOperatorResultCharLimit: 11,
      maxOperatorResultCellCharLimit: 13,
    });
    expect((agent as any).buildExecutionConfig()).toEqual({
      userToken: "tok",
      workflowId: 5,
      computingUnitId: 2,
      warehouseId: 42,
      maxOperatorResultCharLimit: 11,
      maxOperatorResultCellCharLimit: 13,
      executionTimeoutMs: 7000,
    });
  });

  test("auto-persist coalesces a burst into one request under the delegate's name", async () => {
    // The debounce is what keeps a burst of edits from becoming a burst of writes.
    dispatch(okExec);
    const agent = makeAgentWith(textModel("x"));
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "My Flow" });
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7, workflowName: "My Flow" });
    agent.getWorkflowState().addOperator(srcOp("o1") as any);
    agent.getWorkflowState().addOperator(srcOp("o2") as any);
    await new Promise(r => setTimeout(r, 700));
    const persists = fetchSpy.mock.calls.filter((c: any) => String(c[0]).includes("/api/workflow/persist"));
    expect(persists.length).toBe(1);
    expect(JSON.parse(persists[0][1].body).name).toBe("My Flow");
    expect(JSON.parse(JSON.parse(persists[0][1].body).content).operators.map((o: any) => o.operatorID)).toEqual([
      "o1",
      "o2",
    ]);
  });

  test("a failed auto-persist is logged, not thrown", async () => {
    const errs: any[] = [];
    const agent = makeAgentWith(textModel("x"));
    (agent as any).log = { error: (...a: any[]) => errs.push(a), debug: () => {}, warn: () => {}, info: () => {} };
    agent.setDelegateConfig({ userToken: "tok", workflowId: 7 });
    agent.getWorkflowState().addOperator(srcOp("o1") as any);
    await new Promise(r => setTimeout(r, 700));
    expect(errs.length).toBe(1);
    expect(errs[0][1]).toBe("failed to auto-persist workflow");
  });
});
