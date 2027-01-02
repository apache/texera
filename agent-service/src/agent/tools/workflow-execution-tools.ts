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

import { setTimeout as sleep } from "node:timers/promises";
import { z } from "zod";
import { tool } from "ai";
import { createErrorResult, formatOperatorOutput, getOperatorErrorText } from "./tools-utility";
import type { WorkflowState } from "../workflow-state";
import { createAuthHeaders } from "../../api/auth-api";
import { getBackendConfig } from "../../api/backend-api";
import { env } from "../../config/env";
import { adaptLegacySyncExecutionResult, type LogicalPlan, type LogicalLink } from "../../api/execution-api";
import {
  OperatorState,
  WorkflowFatalErrorType,
  WorkflowExecutionState,
  type OperatorExecutionSummary,
  type WorkflowFatalError,
  type WorkflowExecutionSummary,
} from "../../types/execution";
import { WorkflowSystemMetadata } from "../util/workflow-system-metadata";
import { DEFAULT_AGENT_SETTINGS } from "../../types/agent";
import { createLogger } from "../../logger";

const log = createLogger("ExecutionTools");

export const TOOL_NAME_EXECUTE_OPERATOR = "executeOperator";

export interface ExecutionConfig {
  userToken: string;
  workflowId: number;
  computingUnitId?: number;
  // The warehouse the user picked in the UI; forwarded alongside computingUnitId so
  // the run writes into their own warehouse rather than shared storage (#7751).
  warehouseId?: number;
  maxOperatorResultCharLimit?: number;
  maxOperatorResultCellCharLimit?: number;
  executionTimeoutMs?: number;
}

/**
 * FIFO async lock used to serialize workflow executions per workflow id.
 *
 * `acquire()` resolves with a release function once prior holders have
 * released. Callers must invoke the release in a `finally` to avoid
 * deadlocking subsequent waiters.
 */
class AsyncMutex {
  private queue: Promise<void> = Promise.resolve();

  async acquire(): Promise<() => void> {
    let release: () => void;
    const currentQueue = this.queue;

    this.queue = new Promise<void>(resolve => {
      release = resolve;
    });

    await currentQueue;

    return release!;
  }
}

const workflowMutexes = new Map<number, AsyncMutex>();

function getWorkflowMutex(workflowId: number): AsyncMutex {
  let mutex = workflowMutexes.get(workflowId);
  if (!mutex) {
    mutex = new AsyncMutex();
    workflowMutexes.set(workflowId, mutex);
  }
  return mutex;
}

interface WorkflowValidationResult {
  isValid: boolean;
  errors: Record<string, Record<string, string>>;
  /** Each schema-valid operator's properties with the schema defaults filled, as validation saw them. */
  filledProperties: Map<string, Record<string, any>>;
}

interface OperatorValidation {
  isValid: boolean;
  messages: Record<string, string>;
}

function validateOperatorSchema(
  operatorType: string,
  operatorProperties: Record<string, any>
): OperatorValidation & { properties?: Record<string, any> } {
  const metadataStore = WorkflowSystemMetadata.getInstance();
  const validation = metadataStore.validateOperatorProperties(operatorType, operatorProperties);
  return validation.isValid
    ? { isValid: true, messages: {}, properties: validation.properties }
    : { isValid: false, messages: validation.messages };
}

function validateOperatorConnection(operatorId: string, workflowState: WorkflowState): OperatorValidation {
  const operator = workflowState.getOperator(operatorId);
  if (!operator) {
    return { isValid: false, messages: { error: `Operator ${operatorId} not found` } };
  }

  const numInputLinksByPort = new Map<string, number>();
  const allLinks = workflowState.getAllLinks();

  for (const link of allLinks) {
    if (link.target.operatorID === operatorId) {
      const portID = link.target.portID;
      numInputLinksByPort.set(portID, (numInputLinksByPort.get(portID) ?? 0) + 1);
    }
  }

  let satisfyInput = true;
  let violationMessage = "";

  for (const port of operator.inputPorts) {
    const portNumInputs = numInputLinksByPort.get(port.portID) ?? 0;

    if (port.disallowMultiInputs) {
      if (portNumInputs !== 1) {
        satisfyInput = false;
        violationMessage += `${port.displayName ?? port.portID} requires 1 input, has ${portNumInputs}. `;
      }
    } else {
      if (portNumInputs < 1) {
        satisfyInput = false;
        violationMessage += `${port.displayName ?? port.portID} requires at least 1 input, has ${portNumInputs}. `;
      }
    }
  }

  return satisfyInput
    ? { isValid: true, messages: {} }
    : { isValid: false, messages: { inputs: violationMessage.trim() } };
}

function combineValidations(...validations: OperatorValidation[]): OperatorValidation {
  let isValid = true;
  let messages: Record<string, string> = {};

  for (const validation of validations) {
    if (!validation.isValid) {
      isValid = false;
      messages = { ...messages, ...validation.messages };
    }
  }

  return { isValid, messages };
}

function validateWorkflow(workflowState: WorkflowState): WorkflowValidationResult {
  const errors: Record<string, Record<string, string>> = {};
  const filledProperties = new Map<string, Record<string, any>>();

  for (const operator of workflowState.getAllEnabledOperators()) {
    const schemaValidation = validateOperatorSchema(operator.operatorType, operator.operatorProperties);
    if (schemaValidation.properties) filledProperties.set(operator.operatorID, schemaValidation.properties);
    const connectionValidation = validateOperatorConnection(operator.operatorID, workflowState);
    const combined = combineValidations(schemaValidation, connectionValidation);

    if (!combined.isValid) {
      errors[operator.operatorID] = combined.messages;
    }
  }

  return {
    isValid: Object.keys(errors).length === 0,
    errors,
    filledProperties,
  };
}

/**
 * `filledProperties` replaces an operator's stored properties in the plan: the run must use the
 * values validation accepted, defaults included, or an omitted property falls back to the engine's
 * own field initializer, which can differ from the schema default. The stored workflow is not changed.
 */
function buildLogicalPlan(
  workflowState: WorkflowState,
  opsToViewResult?: string[],
  filledProperties: Map<string, Record<string, any>> = new Map()
): LogicalPlan {
  const useSubDAG = opsToViewResult && opsToViewResult.length === 1;
  const targetOperatorId = useSubDAG ? opsToViewResult[0] : undefined;

  let operatorsList: { operatorID: string; operatorType: string; [key: string]: any }[];
  let linksList: LogicalLink[];

  const getInputPortOrdinal = (operatorID: string, inputPortID: string): number => {
    const op = workflowState.getOperator(operatorID);
    if (!op) return 0;
    const idx = op.inputPorts.findIndex(port => port.portID === inputPortID);
    return idx >= 0 ? idx : 0;
  };

  const getOutputPortOrdinal = (operatorID: string, outputPortID: string): number => {
    const op = workflowState.getOperator(operatorID);
    if (!op) return 0;
    const idx = op.outputPorts.findIndex(port => port.portID === outputPortID);
    return idx >= 0 ? idx : 0;
  };

  if (targetOperatorId) {
    const subDAG = workflowState.getSubDAG(targetOperatorId);

    operatorsList = subDAG.operators.map(op => ({
      ...(filledProperties.get(op.operatorID) ?? op.operatorProperties),
      operatorID: op.operatorID,
      operatorType: op.operatorType,
      inputPorts: op.inputPorts,
      outputPorts: op.outputPorts,
    }));

    linksList = subDAG.links.map(link => ({
      fromOpId: link.source.operatorID,
      fromPortId: { id: getOutputPortOrdinal(link.source.operatorID, link.source.portID), internal: false },
      toOpId: link.target.operatorID,
      toPortId: { id: getInputPortOrdinal(link.target.operatorID, link.target.portID), internal: false },
    }));
  } else {
    operatorsList = workflowState.getAllEnabledOperators().map(op => ({
      ...(filledProperties.get(op.operatorID) ?? op.operatorProperties),
      operatorID: op.operatorID,
      operatorType: op.operatorType,
      inputPorts: op.inputPorts,
      outputPorts: op.outputPorts,
    }));

    linksList = workflowState.getAllLinks().map(link => ({
      fromOpId: link.source.operatorID,
      fromPortId: { id: getOutputPortOrdinal(link.source.operatorID, link.source.portID), internal: false },
      toOpId: link.target.operatorID,
      toPortId: { id: getInputPortOrdinal(link.target.operatorID, link.target.portID), internal: false },
    }));
  }

  let allOpsToView: string[];
  if (opsToViewResult && opsToViewResult.length > 0) {
    const operatorIds = new Set(operatorsList.map(op => op.operatorID));
    allOpsToView = opsToViewResult.filter(id => operatorIds.has(id));
  } else {
    allOpsToView = operatorsList
      .filter(op => !linksList.some(link => link.fromOpId === op.operatorID))
      .map(op => op.operatorID);
  }

  return {
    operators: operatorsList,
    links: linksList,
    opsToViewResult: allOpsToView,
  };
}

/** How often to check a starting unit, and for how long. Tests shorten both. */
export const unitStartWait = { pollMs: 2000, timeoutMs: 600_000 };

/** Starts the computing unit if it is stopped, and waits until its pod accepts requests. */
async function startComputingUnitIfStopped(
  computingUnitId: number,
  executionEndpoint: string,
  userToken: string,
  abortSignal?: AbortSignal
): Promise<void> {
  const unitUrl = `${env.COMPUTING_UNIT_MANAGING_SERVICE_ENDPOINT}/api/computing-unit/${computingUnitId}`;
  const headers = createAuthHeaders(userToken);
  // Undefined if the status cannot be read, or if the unit is local and so cannot be started.
  const getStatus = async (): Promise<string | undefined> => {
    try {
      const response = await fetch(unitUrl, { headers, signal: abortSignal });
      if (!response.ok) return undefined;
      const unit = (await response.json()) as {
        status?: string;
        computingUnit?: { type?: string; terminateTime?: number | null };
      };
      if (unit.computingUnit?.type === "local") return undefined;
      // The service reports a terminated unit as Pending.
      return unit.computingUnit?.terminateTime ? "Terminated" : unit.status;
    } catch {
      abortSignal?.throwIfAborted();
      return undefined;
    }
  };
  const isReady = async (): Promise<boolean> => {
    try {
      // Any answer from the unit will do. A 5xx can come from a service mesh proxy in front of it.
      return (await fetch(executionEndpoint, { signal: AbortSignal.timeout(5000) })).status < 500;
    } catch {
      return false;
    }
  };

  let status = await getStatus();
  if (status === undefined) return; // submit the run as usual
  let started = false;
  const deadline = Date.now() + unitStartWait.timeoutMs;
  while (!(status === "Running" && (await isReady()))) {
    if (status === "Stopped" && !started) {
      const response = await fetch(`${unitUrl}/start`, { method: "PUT", headers, signal: abortSignal });
      if (!response.ok) {
        throw new Error(
          `Failed to start computing unit: ${response.status} ${response.statusText} - ${await response.text()}`
        );
      }
      started = true;
      status = "Pending";
    } else if (status !== "Pending" && status !== "Running" && status !== "Terminating") {
      throw new Error(`Failed to start computing unit: it is ${status}`);
    } else if (Date.now() > deadline) {
      throw new Error(`Failed to start computing unit: it is still ${status}`);
    }
    await sleep(unitStartWait.pollMs, undefined, { signal: abortSignal });
    status = (await getStatus()) ?? status;
  }
}

async function executeWorkflowHttp(
  config: ExecutionConfig,
  logicalPlan: LogicalPlan,
  options: { abortSignal?: AbortSignal } = {}
): Promise<WorkflowExecutionSummary> {
  const backendConfig = getBackendConfig();

  const workflowId = config.workflowId;
  const computingUnitId = config.computingUnitId ?? 0;

  // In k8s each computing unit is a separate pod, so the endpoint varies per cuid.
  const executionEndpoint = env.EXECUTION_ENDPOINT_TEMPLATE
    ? env.EXECUTION_ENDPOINT_TEMPLATE.replace("{cuid}", String(computingUnitId))
    : backendConfig.executionEndpoint;

  const url = `${executionEndpoint}/api/execution/${workflowId}/${computingUnitId}/run`;

  const timeoutSeconds = config.executionTimeoutMs
    ? Math.ceil(config.executionTimeoutMs / 1000)
    : Math.ceil(DEFAULT_AGENT_SETTINGS.executionTimeoutMs / 1000);

  const request = {
    executionName: "agent-execution",
    logicalPlan: {
      operators: logicalPlan.operators,
      links: logicalPlan.links,
      opsToViewResult: logicalPlan.opsToViewResult || [],
      opsToReuseResult: [],
    },
    targetOperatorIds: logicalPlan.opsToViewResult || [],
    timeoutSeconds,
    maxOperatorResultCharLimit: config.maxOperatorResultCharLimit ?? DEFAULT_AGENT_SETTINGS.maxOperatorResultCharLimit,
    maxOperatorResultCellCharLimit:
      config.maxOperatorResultCellCharLimit ?? DEFAULT_AGENT_SETTINGS.maxOperatorResultCellCharLimit,
    ...(config.warehouseId !== undefined ? { warehouseId: config.warehouseId } : {}),
  };

  log.debug(
    {
      url,
      maxOperatorResultCharLimit: request.maxOperatorResultCharLimit,
      maxOperatorResultCellCharLimit: request.maxOperatorResultCellCharLimit,
    },
    "executing workflow"
  );

  try {
    if (env.EXECUTION_ENDPOINT_TEMPLATE && env.COMPUTING_UNIT_MANAGING_SERVICE_ENDPOINT) {
      await startComputingUnitIfStopped(computingUnitId, executionEndpoint, config.userToken, options.abortSignal);
    }

    const response = await fetch(url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${config.userToken}`,
      },
      body: JSON.stringify(request),
      signal: options.abortSignal,
    });

    if (!response.ok) {
      const errorText = await response.text();
      throw new Error(`Execution request failed: ${response.status} ${response.statusText} - ${errorText}`);
    }

    return adaptLegacySyncExecutionResult(await response.json());
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw error;
    }
    log.error({ err: error }, "execution failed");
    return {
      state: WorkflowExecutionState.ERROR,
      operators: {},
      errors: [makeExecutionFailure(error instanceof Error ? error.message : "Unknown error", "")],
    };
  }
}

function formatExecutionError(
  operatorErrors?: ReadonlyArray<{ operatorId: string; error: string }>,
  generalErrors: ReadonlyArray<WorkflowFatalError> = []
): string {
  const lines: string[] = ["Execution failed due to the following error:"];

  const isCompilationError = (error: WorkflowFatalError) =>
    error.type.name === WorkflowFatalErrorType.COMPILATION_ERROR;
  const compilationErrors = generalErrors.filter(isCompilationError);
  const otherErrors = generalErrors.filter(error => !isCompilationError(error));

  if (compilationErrors.length > 0) {
    lines.push("Compilation error:");
    for (const error of compilationErrors) {
      lines.push(`  ${error.message}`);
    }
  }

  if (operatorErrors && operatorErrors.length > 0) {
    lines.push("Execution error:");
    for (const { operatorId, error } of operatorErrors) {
      lines.push(`  ${operatorId}: ${error}`);
    }
  }

  if (otherErrors.length > 0) {
    lines.push("Error:");
    for (const error of otherErrors) {
      lines.push(`  ${error.message}`);
    }
  }

  return lines.join("\n");
}

function makeExecutionFailure(message: string, operatorId: string): WorkflowFatalError {
  const now = Date.now();
  return {
    type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
    timestamp: { seconds: Math.floor(now / 1000), nanos: (now % 1000) * 1_000_000 },
    message,
    details: "",
    operatorId,
    workerId: "",
  };
}

export async function executeOperatorAndFormat(
  workflowState: WorkflowState,
  config: ExecutionConfig,
  operatorId: string,
  options: {
    abortSignal?: AbortSignal;
    onResult?: (operatorId: string, operatorInfo: OperatorExecutionSummary) => void;
  } = {}
): Promise<string> {
  // Serialize executions per workflow to avoid ConcurrentModificationException on the backend.
  const release = await getWorkflowMutex(config.workflowId).acquire();

  try {
    // Only block on the target operator's validation errors; upstream issues will
    // surface as runtime errors that correctly identify the failing operator.
    const validationResult = validateWorkflow(workflowState);
    if (!validationResult.isValid) {
      const targetErrors = validationResult.errors[operatorId];
      if (targetErrors) {
        const lines = [`Operator ${operatorId}:`];
        for (const [field, message] of Object.entries(targetErrors)) {
          lines.push(`  - ${field}: ${message}`);
        }
        return createErrorResult(lines.join("\n"));
      }
    }

    const logicalPlan = buildLogicalPlan(workflowState, [operatorId], validationResult.filledProperties);
    if (logicalPlan.operators.length === 0) {
      return createErrorResult("Cannot execute: workflow has no operators.");
    }

    const result: WorkflowExecutionSummary = await executeWorkflowHttp(config, logicalPlan, {
      abortSignal: options.abortSignal,
    });

    if (result.state !== WorkflowExecutionState.COMPLETED) {
      const operatorErrors =
        result.state === WorkflowExecutionState.FAILED
          ? Object.entries(result.operators)
              .map(([opId, op]) => ({ operatorId: opId, error: getOperatorErrorText(op) }))
              .filter(({ error }) => error)
          : undefined;

      const generalErrors =
        result.state === WorkflowExecutionState.KILLED
          ? [makeExecutionFailure("Workflow execution was killed (timeout).", "")]
          : result.errors;

      const errorText = formatExecutionError(operatorErrors, generalErrors);

      if (options.onResult) {
        const errorInfo: OperatorExecutionSummary = {
          state: OperatorState.FAILED,
          errorMessages: [makeExecutionFailure(errorText, operatorId)],
        };
        options.onResult(operatorId, errorInfo);
      }

      return createErrorResult(errorText);
    }

    const opInfo = result.operators[operatorId];
    if (!opInfo) {
      return createErrorResult(
        formatExecutionError(undefined, [makeExecutionFailure(`No result found for operator: ${operatorId}`, "")])
      );
    }

    const opError = getOperatorErrorText(opInfo);
    if (opError) {
      if (options.onResult) {
        options.onResult(operatorId, opInfo);
      }
      return createErrorResult(formatExecutionError([{ operatorId, error: opError }]));
    }

    // Without a materialized result there is nothing to show; return before caching.
    if (!opInfo.resultSummary) {
      return "(no result data)";
    }

    // Notify for every operator in the execution so upstream stats are also stored.
    if (options.onResult) {
      for (const [opId, info] of Object.entries(result.operators)) {
        if (info && !getOperatorErrorText(info)) {
          options.onResult(opId, info);
        }
      }
    }

    // Safety-net: TSV serialization may add padding beyond backend's raw-record budget.
    const charLimit = config.maxOperatorResultCharLimit ?? DEFAULT_AGENT_SETTINGS.maxOperatorResultCharLimit;
    return formatOperatorOutput(operatorId, opInfo, charLimit);
  } catch (error: any) {
    if (error.name === "AbortError") {
      throw error;
    }
    return createErrorResult(`Execution failed: ${error.message || String(error)}`);
  } finally {
    release();
  }
}

export function createExecuteOperatorTool(
  workflowState: WorkflowState,
  getConfig: () => ExecutionConfig,
  onResult?: (operatorId: string, operatorInfo: OperatorExecutionSummary) => void
) {
  return tool({
    description:
      "Execute the workflow and get the specified operator's result. The execution result(if succeeded) includes the shape of the output table, and the records in the output table",
    inputSchema: z.object({
      operatorId: z.string().describe("The operator ID to view result for."),
    }),
    execute: async (args: { operatorId: string }, options: { abortSignal?: AbortSignal }) => {
      const config = getConfig();
      return await executeOperatorAndFormat(workflowState, config, args.operatorId, { ...options, onResult });
    },
  });
}
