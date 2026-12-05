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

/**
 * This file contains some type declaration for the WorkflowGraph interface of the **backend**.
 * The API of the backend is (currently) not the same as the Graph representation in the frontend.
 * These interfaces confront to the backend API.
 */

import { WorkflowSettings } from "../../common/type/workflow";
import { OperatorCurrentTuples, WorkflowFatalError } from "./workflow-websocket.interface";

export interface PortIdentity
  extends Readonly<{
    id: number;
    internal: boolean;
  }> {}

export interface LogicalLink
  extends Readonly<{
    fromOpId: string;
    fromPortId: PortIdentity;
    toOpId: string;
    toPortId: PortIdentity;
  }> {}

export interface LogicalOperator
  extends Readonly<{
    operatorID: string;
    operatorType: string;
    [uniqueAttributes: string]: any;
  }> {}

/**
 * LogicalPlan is the backend interface equivalent of frontend interface WorkflowGraph,
 *  they represent the same thing - the backend term currently used is LogicalPlan.
 * However, the format and content of the backend interface is different.
 */
export interface LogicalPlan
  extends Readonly<{
    operators: LogicalOperator[];
    links: LogicalLink[];
    opsToViewResult?: string[];
    opsToReuseResult?: string[];
  }> {}

/** The earlier execution to replay, and the id of the interaction to replay up to. */
export interface ReplayExecutionInfo
  extends Readonly<{
    eid: number;
    interaction: string;
  }> {}

/** What the Dashboard Service is asked to execute, and how. */
export interface CreateExecutionRequest
  extends Readonly<{
    wid: number;
    computingUnitId: number;
    logicalPlan: LogicalPlan;
    engineVersion: string;
    executionName: string;
    workflowSettings: WorkflowSettings;
    emailNotificationEnabled: boolean;
    // the warehouse the execution writes to (#7817); none while per-user warehouses are disabled
    warehouseId?: number;
    replayFromExecution?: ReplayExecutionInfo;
  }> {}

export enum OperatorState {
  Uninitialized = "Uninitialized",
  Initializing = "Initializing",
  Ready = "Ready",
  Running = "Running",
  Pausing = "Pausing",
  Paused = "Paused",
  Resuming = "Resuming",
  Completed = "Completed",
  Recovering = "Recovering",
}

export interface OperatorStatistics
  extends Readonly<{
    // Provenance: the operator completed by reusing cached results (no workers ran).
    reusedFromCache?: boolean;
    aggregatedInputRowCount: number;
    aggregatedInputSize?: number;
    /** Absent when the snapshot has no per-port information at all; `{}` means every port was zero. */
    inputPortMetrics?: Record<string, number>;
    aggregatedOutputRowCount: number;
    aggregatedOutputSize?: number;
    outputPortMetrics?: Record<string, number>;
    numWorkers?: number;
    aggregatedDataProcessingTime?: number;
    aggregatedControlProcessingTime?: number;
    aggregatedIdleTime?: number;
  }> {}

/**
 * Wire shape of one operator's entry in OperatorStatisticsUpdateEvent. The
 * engine streams the operator's execution state and its statistics bundled in
 * one object; WorkflowStatusService splits them into the two separate
 * sub-concepts (state and statistics).
 */
export interface OperatorRuntimeStatus
  extends OperatorStatistics,
    Readonly<{
      operatorState: OperatorState;
    }> {}

export interface OperatorStatsUpdate
  extends Readonly<{
    operatorStatistics: Record<string, OperatorRuntimeStatus>;
  }> {}

export type PaginationMode = { type: "PaginationMode" };
export type SetSnapshotMode = { type: "SetSnapshotMode" };
export type SetDeltaMode = { type: "SetDeltaMode" };
export type WebOutputMode = PaginationMode | SetSnapshotMode | SetDeltaMode;

export interface WebPaginationUpdate
  extends Readonly<{
    mode: PaginationMode;
    totalNumTuples: number;
    dirtyPageIndices: ReadonlyArray<number>;
  }> {}

export interface WebDataUpdate
  extends Readonly<{
    mode: SetSnapshotMode | SetDeltaMode;
    table: ReadonlyArray<object>;
  }> {}

export type WebResultUpdate = WebPaginationUpdate | WebDataUpdate;

export type WorkflowResultUpdate = Record<string, WebResultUpdate>;
export type WorkflowResultTableStats = Record<string, Record<string, Record<string, number>>>;

export interface WorkflowResultUpdateEvent
  extends Readonly<{
    // the execution these updates belong to, whose pages result-service serves by this id
    executionId: number;
    updates: WorkflowResultUpdate;
    tableStats: WorkflowResultTableStats;
  }> {}

// user-defined type guards to check the type of the result update
// because TypeScript can't do Tagged Unions on nested data types https://github.com/microsoft/TypeScript/issues/18758
// and the unions have to be defined as nested because of JSON serialization options
export function isWebPaginationUpdate(update: WebResultUpdate): update is WebPaginationUpdate {
  return update !== undefined && update.mode.type === "PaginationMode";
}

export function isWebDataUpdate(update: WebResultUpdate): update is WebDataUpdate {
  return update !== undefined && (update.mode.type === "SetSnapshotMode" || update.mode.type === "SetDeltaMode");
}

export function isNotInExecution(state: ExecutionState) {
  return [
    ExecutionState.Uninitialized,
    ExecutionState.Failed,
    ExecutionState.Killed,
    ExecutionState.Completed,
  ].includes(state);
}

export enum ExecutionState {
  Uninitialized = "Uninitialized",
  Initializing = "Initializing",
  Running = "Running",
  Pausing = "Pausing",
  Paused = "Paused",
  Resuming = "Resuming",
  Recovering = "Recovering",
  Completed = "Completed",
  Terminated = "Terminated",
  Failed = "Failed",
  Killed = "Killed",
}

export type ExecutionStateInfo = Readonly<
  | {
      state:
        | ExecutionState.Uninitialized
        | ExecutionState.Initializing
        | ExecutionState.Pausing
        | ExecutionState.Running
        | ExecutionState.Resuming
        | ExecutionState.Recovering;
    }
  | {
      state: ExecutionState.Paused;
      currentTuples: Readonly<Record<string, OperatorCurrentTuples>>;
    }
  | {
      state: ExecutionState.Completed | ExecutionState.Killed | ExecutionState.Terminated;
    }
  | {
      state: ExecutionState.Failed;
      errorMessages: ReadonlyArray<WorkflowFatalError>;
    }
>;
