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

import { Elysia, t } from "elysia";
import { cors } from "@elysiajs/cors";
import { createOpenAI } from "@ai-sdk/openai";
import { getSkills } from "./agent/skills";
import { TexeraAgent } from "./agent/texera-agent";
import { getBackendConfig } from "./api/backend-api";
import { extractBearerToken, verifyToken } from "./api/auth-api";
import { retrieveWorkflow } from "./api/workflow-api";
import { WorkflowSystemMetadata } from "./agent/util/workflow-system-metadata";
import { recommendOperators } from "./operator-recommendation/operator-recommender";
import {
  MAX_OPERATOR_TYPE_LENGTH,
  MAX_PORT_ID_LENGTH,
  OUTPUT_PORT_ID_PATTERN,
  type OperatorRecommendationRequest,
} from "./operator-recommendation/operator-recommendation-types";
import { env } from "./config/env";
import { createLogger } from "./logger";

const log = createLogger("Server");
const wsLog = createLogger("WS");
import type {
  AgentInfo,
  AgentDelegateConfig,
  CreateAgentRequest,
  UpdateAgentSettingsRequest,
  AgentSettingsApi,
  ReActStep,
  UserInfo,
} from "./types/agent";
import { AgentState, MAX_STEPS_LIMIT, OperatorResultSerializationMode } from "./types/agent";
import type { WsClientCommand, WsServerEvent } from "./types/ws";
import { WsServerSnapshotEvent, WsServerStepEvent, WsServerStatusEvent, WsServerErrorEvent } from "./types/ws";
import type { OperatorExecutionSummary } from "./types/execution";

const agentStore = new Map<string, TexeraAgent>();
let agentCounter = 0;
// Names claimed by agents of each owner that are still being created, so two
// concurrent creates cannot end up with the same name.
const pendingAgentNames = new Map<number, Set<string>>();

/**
 * The name a new agent gets: an empty name becomes the first free "Agent N",
 * and a name already in `taken` gets the first free " (N)" suffix. The registration
 * form predicts the same default in AgentService.nextDefaultAgentName (frontend);
 * change both together.
 */
export function resolveAgentName(requested: string | undefined, taken: ReadonlySet<string>): string {
  const base = requested?.trim();
  if (!base) {
    let n = 1;
    while (taken.has(`Agent ${n}`)) n++;
    return `Agent ${n}`;
  }
  if (!taken.has(base)) {
    return base;
  }
  let n = 2;
  while (taken.has(`${base} (${n})`)) n++;
  return `${base} (${n})`;
}

function takenAgentNames(ownerUid: number): Set<string> {
  const taken = new Set(pendingAgentNames.get(ownerUid));
  for (const agent of agentStore.values()) {
    if (agent.ownerUid === ownerUid) {
      taken.add(agent.agentName);
    }
  }
  return taken;
}

async function createAgentInstance(
  modelType: string,
  owner: UserInfo,
  delegateConfig: AgentDelegateConfig,
  customName?: string
): Promise<{ agentId: string; agent: TexeraAgent }> {
  const agentName = resolveAgentName(customName, takenAgentNames(owner.uid));
  const pending = pendingAgentNames.get(owner.uid) ?? new Set<string>();
  pendingAgentNames.set(owner.uid, pending);
  pending.add(agentName);
  try {
    return await buildAgentInstance(modelType, owner, delegateConfig, agentName);
  } finally {
    pending.delete(agentName);
    if (pending.size === 0) {
      pendingAgentNames.delete(owner.uid);
    }
  }
}

async function buildAgentInstance(
  modelType: string,
  owner: UserInfo,
  delegateConfig: AgentDelegateConfig,
  agentName: string
): Promise<{ agentId: string; agent: TexeraAgent }> {
  const agentId = `agent-${++agentCounter}`;
  const config = getBackendConfig();

  const openai = createOpenAI({
    baseURL: `${config.modelsEndpoint}/api`,
    // The LLM gateway (access-control-service) enforces a REGULAR/ADMIN-role
    // JWT (apache/texera#5421) and injects the LiteLLM master key downstream,
    // so the delegating user's JWT is the only credential this service sends.
    apiKey: delegateConfig.userToken,
  });

  // Reasoning effort variants are configured as separate model entries in litellm-config.yaml
  // with extra_body to inject reasoning_effort, bypassing LiteLLM's param validation.
  const agent = new TexeraAgent({
    model: openai.chat(modelType),
    modelType,
    agentId,
    agentName,
    userToken: delegateConfig.userToken,
    ownerUid: owner.uid,
  });

  await agent.initialize();

  if (delegateConfig.workflowId) {
    try {
      const workflow = await retrieveWorkflow(delegateConfig.userToken, delegateConfig.workflowId);
      delegateConfig.workflowName = workflow.name;

      const workflowState = agent.getWorkflowState();
      workflowState.setWorkflowContent(workflow.content);

      agent.setDelegateConfig({
        userToken: delegateConfig.userToken,
        userInfo: delegateConfig.userInfo,
        workflowId: delegateConfig.workflowId,
        workflowName: delegateConfig.workflowName,
        computingUnitId: delegateConfig.computingUnitId,
      });

      log.info({ agentId, workflowId: delegateConfig.workflowId }, "loaded workflow for agent");
    } catch (error) {
      log.warn({ agentId, workflowId: delegateConfig.workflowId, err: error }, "failed to load workflow");
    }
  }

  agentStore.set(agentId, agent);
  log.info({ agentId, userId: owner.uid }, "created agent");

  return { agentId, agent };
}

function getAgentInfo(agentId: string, agent: TexeraAgent): AgentInfo {
  const agentSettings = agent.getSettings();
  const settingsApi: AgentSettingsApi = {
    maxOperatorResultCharLimit: agentSettings.maxOperatorResultCharLimit,
    maxOperatorResultCellCharLimit: agentSettings.maxOperatorResultCellCharLimit,
    operatorResultSerializationMode: agentSettings.operatorResultSerializationMode,
    toolTimeoutSeconds: Math.round(agentSettings.toolTimeoutMs / 1000),
    executionTimeoutMinutes: Math.round(agentSettings.executionTimeoutMs / 60000),
    disabledTools: Array.from(agentSettings.disabledTools),
    maxSteps: agentSettings.maxSteps,
  };

  const delegateConfig = agent.getDelegateConfig();

  return {
    id: agentId,
    name: agent.agentName,
    modelType: agent.modelType,
    state: agent.getState(),
    createdAt: agent.createdAt,
    delegate: delegateConfig
      ? {
          userToken: "***",
          userInfo: delegateConfig.userInfo,
          workflowId: delegateConfig.workflowId,
          workflowName: delegateConfig.workflowName,
          computingUnitId: delegateConfig.computingUnitId,
          warehouseId: delegateConfig.warehouseId,
        }
      : undefined,
    settings: settingsApi,
  };
}

// An agent answers only to the user who created it. To anyone else it does not
// exist, so a caller cannot tell another user's agent from an id never issued.
function ownedAgent(agentId: string | undefined, user: UserInfo | undefined): TexeraAgent | undefined {
  const agent = agentId === undefined ? undefined : agentStore.get(agentId);
  return agent && user && agent.ownerUid === user.uid ? agent : undefined;
}

// The agent a route names, for its owner only. Routes reach agents only through here,
// so none can serve one without checking who is asking.
function getAgent(agentId: string, user: UserInfo): TexeraAgent {
  const agent = ownedAgent(agentId, user);
  if (!agent) {
    throw new Error("Agent not found");
  }
  return agent;
}

// Status codes for handler-thrown errors; anything unlisted is a 500.
const ERROR_STATUS: Record<string, number> = {
  "Agent not found": 404,
  "Invalid or expired token": 401,
  "Authorization header with a Bearer token is required": 401,
  Forbidden: 403,
  "modelType is required": 400,
};

// Mirrors the role check in AccessControlResource.checkAgentAccess (the gateway's
// ext_authz); change the two together.
function isAuthorizedRole(role: string): boolean {
  return role === "REGULAR" || role === "ADMIN";
}

// The signed-in user named by the Authorization header's bearer token, and that
// token. Throws the errors mapped to 401/403 above when the token is missing,
// is not one the dashboard service signed / has expired, or has a disallowed role.
function authenticate(authorization: string | undefined): { userToken: string; user: UserInfo } {
  const userToken = extractBearerToken(authorization);
  if (!userToken) {
    throw new Error("Authorization header with a Bearer token is required");
  }
  const user = verifyToken(userToken);
  if (!user) {
    throw new Error("Invalid or expired token");
  }
  if (!isAuthorizedRole(user.role)) {
    throw new Error("Forbidden");
  }
  return { userToken, user };
}

const agentsRouter = new Elysia({ prefix: "/agents" })
  // Error handler must live on the same Elysia instance whose routes throw, or
  // its scope will not see the errors. Elysia 1.x defaults to local scoping for
  // .onError, so attach here rather than on the outer app.
  .onError(({ code, error, set }) => {
    log.error({ err: error }, "request error");
    const errorMessage = error instanceof Error ? error.message : String(error);
    // Body schema violations and malformed JSON are client errors, not 500s.
    if (code === "VALIDATION" || code === "PARSE") {
      set.status = 400;
      return { error: errorMessage || "Invalid request body" };
    }
    set.status = ERROR_STATUS[errorMessage] ?? 500;
    return { error: errorMessage || "Internal server error" };
  })
  // Every agent route acts as the user in the request's bearer token, which
  // travels in the Authorization header, never in the payload. A route that
  // names an agent gets it from getAgent, which serves only its owner.
  .derive(({ headers }) => authenticate(headers.authorization))
  .get("/", ({ user }) => {
    const agentList = Array.from(agentStore.entries())
      .filter(([, agent]) => agent.ownerUid === user.uid)
      .map(([id, agent]) => getAgentInfo(id, agent));
    return { agents: agentList };
  })

  .post(
    "/",
    async ({ body, userToken, user }) => {
      const { modelType, name, workflowId, computingUnitId, settings } = body as CreateAgentRequest;

      if (!modelType) {
        throw new Error("modelType is required");
      }

      // The agent always calls the LLM gateway as the delegating user, so it
      // keeps that user's token.
      const delegateConfig: AgentDelegateConfig = {
        userToken,
        userInfo: user,
        workflowId,
        computingUnitId,
      };

      const { agentId, agent } = await createAgentInstance(modelType, user, delegateConfig, name);

      if (settings) {
        log.info(
          {
            agentId,
            maxOperatorResultCharLimit: settings.maxOperatorResultCharLimit,
            maxOperatorResultCellCharLimit: settings.maxOperatorResultCellCharLimit,
          },
          "applying initial agent settings"
        );
        agent.updateSettings({
          maxOperatorResultCharLimit: settings.maxOperatorResultCharLimit,
          maxOperatorResultCellCharLimit: settings.maxOperatorResultCellCharLimit,
          operatorResultSerializationMode: settings.operatorResultSerializationMode
            ? (settings.operatorResultSerializationMode as OperatorResultSerializationMode)
            : undefined,
          toolTimeoutMs: settings.toolTimeoutSeconds ? settings.toolTimeoutSeconds * 1000 : undefined,
          executionTimeoutMs: settings.executionTimeoutMinutes ? settings.executionTimeoutMinutes * 60000 : undefined,
          disabledTools: settings.disabledTools ? new Set(settings.disabledTools) : undefined,
          maxSteps: settings.maxSteps,
        });
      }

      return getAgentInfo(agentId, agent);
    },
    {
      body: t.Object({
        modelType: t.String(),
        name: t.Optional(t.String()),
        workflowId: t.Optional(t.Number()),
        computingUnitId: t.Optional(t.Number()),
        settings: t.Optional(
          t.Object({
            maxOperatorResultCharLimit: t.Optional(t.Number()),
            maxOperatorResultCellCharLimit: t.Optional(t.Number()),
            operatorResultSerializationMode: t.Optional(t.Literal("tsv")),
            toolTimeoutSeconds: t.Optional(t.Number()),
            executionTimeoutMinutes: t.Optional(t.Number()),
            disabledTools: t.Optional(t.Array(t.String())),
            maxSteps: t.Optional(t.Integer({ minimum: 1, maximum: MAX_STEPS_LIMIT })),
          })
        ),
      }),
    }
  )

  .get("/:id", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    return {
      ...getAgentInfo(id, agent),
      workflow: agent.getWorkflowState().getWorkflowContent(),
      stepCount: agent.getReActSteps().length,
    };
  })

  .delete("/:id", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    agent.destroy();
    agentStore.delete(id);
    return { deleted: true };
  })

  .get("/:id/react-steps", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    return { steps: agent.getReActSteps(), state: agent.getState() };
  })

  .get("/:id/operator-results", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    return { results: getOperatorResultSummaries(agent) };
  })

  .post(
    "/:id/steps-by-operators",
    ({ params: { id }, body, user }) => {
      const agent = getAgent(id, user);
      const { operatorIds } = body;
      return { steps: agent.getReActStepsByOperatorIds(operatorIds || []) };
    },
    {
      body: t.Object({
        operatorIds: t.Array(t.String()),
      }),
    }
  )

  .get("/:id/system-info", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    return agent.getSystemInfo();
  })

  .post("/:id/stop", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    agent.stop();
    // Report the resulting state: STOPPING mid-run, unchanged when idle.
    return { status: agent.getState() };
  })

  .post("/:id/clear", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    agent.clearHistory();
    return { status: "cleared" };
  })

  .get("/:id/settings", ({ params: { id }, user }) => {
    const agent = getAgent(id, user);
    const agentSettings = agent.getSettings();
    return {
      maxOperatorResultCharLimit: agentSettings.maxOperatorResultCharLimit,
      maxOperatorResultCellCharLimit: agentSettings.maxOperatorResultCellCharLimit,
      operatorResultSerializationMode: agentSettings.operatorResultSerializationMode,
      toolTimeoutSeconds: Math.round(agentSettings.toolTimeoutMs / 1000),
      executionTimeoutMinutes: Math.round(agentSettings.executionTimeoutMs / 60000),
      disabledTools: Array.from(agentSettings.disabledTools),
      maxSteps: agentSettings.maxSteps,
    };
  })

  .patch(
    "/:id/settings",
    ({ params: { id }, body, user }) => {
      const agent = getAgent(id, user);
      const settings = body as UpdateAgentSettingsRequest;

      log.info(
        {
          agentId: id,
          maxOperatorResultCharLimit: settings.maxOperatorResultCharLimit,
          maxOperatorResultCellCharLimit: settings.maxOperatorResultCellCharLimit,
        },
        "updating agent settings"
      );

      agent.updateSettings({
        maxOperatorResultCharLimit: settings.maxOperatorResultCharLimit,
        maxOperatorResultCellCharLimit: settings.maxOperatorResultCellCharLimit,
        operatorResultSerializationMode: settings.operatorResultSerializationMode
          ? (settings.operatorResultSerializationMode as OperatorResultSerializationMode)
          : undefined,
        toolTimeoutMs: settings.toolTimeoutSeconds !== undefined ? settings.toolTimeoutSeconds * 1000 : undefined,
        executionTimeoutMs:
          settings.executionTimeoutMinutes !== undefined ? settings.executionTimeoutMinutes * 60000 : undefined,
        disabledTools: settings.disabledTools ? new Set(settings.disabledTools) : undefined,
        maxSteps: settings.maxSteps,
      });

      const agentSettings = agent.getSettings();
      return {
        maxOperatorResultCharLimit: agentSettings.maxOperatorResultCharLimit,
        maxOperatorResultCellCharLimit: agentSettings.maxOperatorResultCellCharLimit,
        operatorResultSerializationMode: agentSettings.operatorResultSerializationMode,
        toolTimeoutSeconds: Math.round(agentSettings.toolTimeoutMs / 1000),
        executionTimeoutMinutes: Math.round(agentSettings.executionTimeoutMs / 60000),
        disabledTools: Array.from(agentSettings.disabledTools),
        maxSteps: agentSettings.maxSteps,
      };
    },
    {
      body: t.Object({
        maxOperatorResultCharLimit: t.Optional(t.Number()),
        maxOperatorResultCellCharLimit: t.Optional(t.Number()),
        operatorResultSerializationMode: t.Optional(t.Literal("tsv")),
        toolTimeoutSeconds: t.Optional(t.Number()),
        executionTimeoutMinutes: t.Optional(t.Number()),
        maxSteps: t.Optional(t.Integer({ minimum: 1, maximum: MAX_STEPS_LIMIT })),
        disabledTools: t.Optional(t.Array(t.String())),
      }),
    }
  );

// The process-wide operator catalog, loading it first if startup could not
// (for example because the backend was not ready yet). Concurrent requests
// share one load; a failed load is logged and retried on the next request, and
// the caller proceeds with the catalog uninitialized (so nothing is suggested).
let operatorCatalogLoad: Promise<unknown> | null = null;

async function getOperatorCatalog(): Promise<WorkflowSystemMetadata> {
  const catalog = WorkflowSystemMetadata.getInstance();
  if (!catalog.isInitialized()) {
    operatorCatalogLoad ??= WorkflowSystemMetadata.initializeGlobal()
      .catch(error => log.warn({ err: error }, "failed to load operator catalog; will retry on next request"))
      .finally(() => {
        operatorCatalogLoad = null;
      });
    await operatorCatalogLoad;
  }
  return WorkflowSystemMetadata.getInstance();
}

// Stateless operator recommender (apache/texera#5240). Given the operator a
// user just added, returns a short ranked list of likely next operators for the
// canvas to render as suggestions. Version 1 uses a hardcoded rule table with
// no LLM call, but still requires the signed-in user's token, as agent creation
// does, so that Version 2 can call the LLM gateway as that user without
// changing the auth contract.
const operatorRecommendationsRouter = new Elysia({ prefix: "/operator-recommendations" })
  // Local-scoped error handler, mirroring agentsRouter: body-schema and
  // malformed-JSON failures are client errors (400), not 500s.
  .onError(({ code, error, set }) => {
    log.error({ err: error }, "operator recommendation request error");
    const errorMessage = error instanceof Error ? error.message : String(error);
    if (code === "VALIDATION" || code === "PARSE") {
      set.status = 400;
      return { error: errorMessage || "Invalid request body" };
    }
    set.status = ERROR_STATUS[errorMessage] ?? 500;
    return { error: errorMessage || "Internal server error" };
  })
  .derive(({ headers }) => authenticate(headers.authorization))
  .post(
    "/",
    async ({ body, set }) => {
      const req = body as OperatorRecommendationRequest;
      const operatorType = req.operatorType.trim();
      if (!operatorType) {
        set.status = 400;
        return { error: "operatorType must be a non-empty string" };
      }
      return recommendOperators({ ...req, operatorType }, await getOperatorCatalog());
    },
    {
      body: t.Object({
        operatorType: t.String({ minLength: 1, maxLength: MAX_OPERATOR_TYPE_LENGTH }),
        sourcePortID: t.Optional(t.String({ maxLength: MAX_PORT_ID_LENGTH, pattern: OUTPUT_PORT_ID_PATTERN })),
        limit: t.Optional(t.Number()),
      }),
    }
  );

// Only resultSummary: the frontend's sole consumer (the operator popover) reads
// nothing else, so state, errors and console messages stay server-side.
function getOperatorResultSummaries(
  agent: TexeraAgent
): Record<string, Pick<OperatorExecutionSummary, "resultSummary">> {
  const resultState = agent.getWorkflowResultState();
  const visible = resultState.getAllVisible();
  const results: Record<string, Pick<OperatorExecutionSummary, "resultSummary">> = {};
  for (const [opId, entry] of visible) {
    results[opId] = { resultSummary: entry.operatorInfo.resultSummary };
  }
  return results;
}

// Send a single server event to one client. Each event is constructed with
// `new WsServer*Event(...)`, so the `type` tag is never hand-written here.
function sendEventToClient(ws: { send(data: string): void }, event: WsServerEvent): void {
  ws.send(JSON.stringify(event));
}

// The agent a socket may use: the one in its path, when the token in its query
// is the owner's and carries an authorized role. A browser cannot set headers
// on a WebSocket, so the token arrives as `access-token`, as it does on the
// workflow websocket.
function socketAgent(ws: { data: unknown }): TexeraAgent | undefined {
  const { params, query } = ws.data as { params?: { id?: string }; query?: Record<string, string | undefined> };
  const user = verifyToken(query?.["access-token"]);
  return user && isAuthorizedRole(user.role) ? ownedAgent(params?.id, user) : undefined;
}

// Broadcast a server event to every client attached to the agent.
function broadcastToAgentClients(agentId: string, event: WsServerEvent): void {
  const agent = agentStore.get(agentId);
  if (!agent) return;

  const serializedEvent = JSON.stringify(event);
  for (const ws of agent.getClients()) {
    try {
      ws.send(serializedEvent);
    } catch (error) {
      wsLog.error({ agentId, err: error }, "failed to send event to a client");
      agent.removeClient(ws);
    }
  }
}

export function buildApp() {
  return new Elysia()
    .use(cors())
    .group(env.API_PREFIX, app =>
      app
        .get("/healthcheck", () => ({
          status: "ok",
          timestamp: new Date().toISOString(),
        }))
        .use(agentsRouter)
        .use(operatorRecommendationsRouter)
    )
    .ws(`${env.API_PREFIX}/agents/:id/react`, {
      open(ws) {
        // Browsers can't set headers on a WebSocket, so the JWT arrives as the
        // access-token query param (same convention as the workflow WS).
        const token = (ws.data as { query?: Record<string, string | undefined> }).query?.["access-token"];
        const user = verifyToken(token);
        if (!user || !isAuthorizedRole(user.role)) {
          sendEventToClient(ws, new WsServerErrorEvent("Unauthorized"));
          ws.close(1008, "Unauthorized");
          return;
        }

        const agentId = (ws.data as any).params?.id;
        wsLog.info({ agentId }, "client connected");

        const agent = ownedAgent(agentId, user);
        if (!agent) {
          sendEventToClient(ws, new WsServerErrorEvent("Agent not found"));
          ws.close();
          return;
        }

        agent.addClient(ws);

        sendEventToClient(ws, new WsServerSnapshotEvent(agent.getState(), agent.getAllSteps(), agent.getHead()));
      },

      async message(ws, messageData) {
        const agentId = (ws.data as any).params?.id;
        const agent = socketAgent(ws);

        if (!agent) {
          sendEventToClient(ws, new WsServerErrorEvent("Agent not found"));
          return;
        }

        let msg: WsClientCommand;
        try {
          msg = typeof messageData === "string" ? JSON.parse(messageData) : (messageData as WsClientCommand);
        } catch {
          sendEventToClient(ws, new WsServerErrorEvent("Invalid message format"));
          return;
        }

        switch (msg.type) {
          case "WsClientStopCommand":
            agent.stop();
            // Broadcast the resulting state: STOPPING mid-run, unchanged when idle.
            broadcastToAgentClients(agentId, new WsServerStatusEvent(agent.getState()));
            return;

          case "WsClientPromptCommand": {
            if (!msg.content || typeof msg.content !== "string") {
              sendEventToClient(ws, new WsServerErrorEvent("Message content is required"));
              return;
            }

            wsLog.info({ agentId, preview: msg.content.substring(0, 50) }, "received command");

            // Reject a prompt that arrives while a run is already in flight
            // instead of re-pointing that run's warehouse mid-execution (#8711).
            // Checked before the delegate is updated so a busy agent's delegate
            // config is left untouched.
            if (agent.getState() !== AgentState.AVAILABLE) {
              sendEventToClient(ws, new WsServerErrorEvent("Agent is busy processing another message"));
              return;
            }

            // The prompt carries the workspace's current warehouse pick, so a run
            // uses what the user has selected now rather than whatever was
            // selected when the agent was created. An absent field IS the
            // current selection — none — so it clears a previous pick rather
            // than leaving a stale id to be sent (and refused while the feature
            // is off) forever (#7751).
            agent.setDelegateWarehouse(typeof msg.warehouseId === "number" ? msg.warehouseId : undefined);

            // The prompt also carries the computing unit selected now, so the
            // agent follows the user to another unit. A prompt without one
            // keeps the unit the agent already has: the user has none selected,
            // and there is no other unit to move to.
            if (typeof msg.computingUnitId === "number") {
              agent.setDelegateComputingUnit(msg.computingUnitId);
            }

            agent.setStepCallback((step: ReActStep) => {
              broadcastToAgentClients(agentId, new WsServerStepEvent(step));
            });

            broadcastToAgentClients(agentId, new WsServerStatusEvent(AgentState.GENERATING));

            try {
              const result = await agent.sendMessage(msg.content, msg.messageSource);

              agent.setStepCallback(null);

              const allSteps = agent.getReActSteps();
              const lastStep = allSteps[allSteps.length - 1];
              if (lastStep && lastStep.isEnd) {
                broadcastToAgentClients(agentId, new WsServerStepEvent(lastStep));
              }

              wsLog.info({ agentId, steps: result.messages.length }, "agent run complete");
            } catch (error: any) {
              agent.setStepCallback(null);
              broadcastToAgentClients(agentId, new WsServerErrorEvent(error.message));
            } finally {
              // The run is over (success or failure) and TexeraAgent.sendMessage has
              // reset the agent to its resting state (AVAILABLE) in its own finally.
              // This status frame is the run-end signal (it also unsticks the client
              // from GENERATING after errors).
              broadcastToAgentClients(agentId, new WsServerStatusEvent(agent.getState()));
            }
            return;
          }

          default:
            // Frames are parsed from untrusted JSON; reject unknown discriminators
            // explicitly instead of silently no-op'ing, so client/server mismatches
            // are easy to diagnose.
            sendEventToClient(ws, new WsServerErrorEvent(`Unknown message type: ${(msg as { type?: unknown }).type}`));
        }
      },

      close(ws) {
        const agentId = (ws.data as any).params?.id;
        wsLog.info({ agentId }, "client disconnected");

        const agent = agentStore.get(agentId);
        if (agent) {
          agent.removeClient(ws);
        }
      },
    })
    .onError(({ error, set }) => {
      // Catch-all for non-router routes such as /api/healthcheck and the websocket route.
      log.error({ err: error }, "request error");
      set.status = 500;
      return { error: error instanceof Error ? error.message : String(error) };
    });
}

// Reset module-level state. Used by tests to start each case from a clean store.
export function _resetAgentStoreForTests(): void {
  agentStore.clear();
  pendingAgentNames.clear();
  agentCounter = 0;
}

// Look up an agent instance by id. Used by tests to stub agent behavior (e.g.
// `sendMessage`) when exercising the WebSocket handlers.
export function _getAgentForTests(agentId: string): TexeraAgent | undefined {
  return agentStore.get(agentId);
}

function printStartupMessage(app: ReturnType<typeof buildApp>) {
  const LINE = "=".repeat(60);
  console.log(LINE);
  console.log("Texera Agent Service (Elysia.js + RxJS)");
  console.log(LINE);
  console.log(`Server running at http://localhost:${env.PORT}`);
  console.log("");

  console.log("Registered Routes:");
  const routes = app.routes;

  const httpRoutes = routes.filter(r => r.method !== "WS");
  const wsRoutes = routes.filter(r => r.method === "WS");

  for (const route of httpRoutes) {
    const method = route.method.padEnd(6);
    console.log(`  ${method} ${route.path}`);
  }

  if (wsRoutes.length > 0) {
    console.log("");
    console.log("WebSocket Endpoints:");
    for (const route of wsRoutes) {
      console.log(`  WS     ${route.path}`);
    }
    console.log("         Send: { type: 'WsClientPromptCommand', content: '...' }");
    console.log("         Send: { type: 'WsClientStopCommand' }");
    console.log(
      "         Recv: { type: 'WsServerSnapshotEvent' | 'WsServerStepEvent' | 'WsServerStatusEvent' | 'WsServerErrorEvent', ... }"
    );
  }

  console.log("");
  console.log("Environment:");
  console.log(`  LLM_ENDPOINT: ${getBackendConfig().modelsEndpoint}`);
  console.log(`  WORKFLOW_COMPILING_SERVICE_ENDPOINT: ${getBackendConfig().compileEndpoint}`);
  console.log(`  TEXERA_DASHBOARD_SERVICE_ENDPOINT: ${getBackendConfig().apiEndpoint}`);
  console.log("");
  console.log("Features:");
  console.log("  - Auto-persistence with debounce (500ms)");
  console.log(LINE);
}

async function initializeServices() {
  try {
    log.info("initializing global workflow system metadata");
    const metadata = await WorkflowSystemMetadata.initializeGlobal();
    log.info({ operatorCount: metadata.getOperatorCount() }, "loaded operators into global metadata");
  } catch (error) {
    log.warn({ err: error }, "failed to initialize global metadata; agents will initialize individually");
  }
  // Reads the skills before the first request, so a skill that is left out is in the startup log.
  getSkills();
}

export async function start() {
  await initializeServices();
  const app = buildApp().listen(env.PORT);
  printStartupMessage(app);
  return app;
}

// Run the server only when this file is the entry point, not when it is
// imported by tests or other modules.
if (import.meta.main) start();
