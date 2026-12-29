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

import { Injectable } from "@angular/core";
import { WorkflowWebsocketService } from "../workflow-websocket/workflow-websocket.service";
import { OperatorState } from "../../types/execute-workflow.interface";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { isDefined } from "../../../common/util/predicate";
import { WorkflowStatusService } from "../workflow-status/workflow-status.service";
import { ExecuteWorkflowService } from "../execute-workflow/execute-workflow.service";
import { filter, map, mergeMap } from "rxjs/operators";

/**
 * This service provides functionalities for debugging UDF operators.
 */
@Injectable({
  providedIn: "root",
})
export class UdfDebugService {
  constructor(
    private workflowWebsocketService: WorkflowWebsocketService,
    private workflowActionService: WorkflowActionService,
    private workflowStatusService: WorkflowStatusService,
    private executeWorkflowService: ExecuteWorkflowService
  ) {
    // The debug state lives in the open workflow's shared document, which is replaced whenever a
    // workflow is opened or started, while this service lives as long as the page. So the handlers
    // are registered once for every operator, and an operator's state is created when first needed.
    this.registerOperatorStateChangeHandler();
    this.registerConsoleUpdateHandler();
  }

  /**
   * Retrieves the debug state for a specific operator, creating it on first use.
   *
   * It is looked up in the workflow open now, never kept from an earlier one, and an existing
   * state is returned as is: editors and co-editors observe that same map.
   *
   * @param operatorId - The unique ID of the operator.
   * @returns A Y.Map containing the operator's debug state.
   * @throws Error if the operator is not in the open workflow.
   */
  getDebugState(operatorId: string) {
    const graph = this.workflowActionService.getTexeraGraph();
    graph.assertOperatorExists(operatorId);
    graph.createOperatorDebugState(operatorId);
    return graph.getOperatorDebugState(operatorId);
  }

  /**
   * Gets the condition of a breakpoint for a specific line.
   *
   * @param operatorId - The unique ID of the operator.
   * @param lineNumber - The line number where the breakpoint is set.
   * @returns The condition string for the breakpoint.
   */
  getCondition(operatorId: string, lineNumber: number): string {
    const line = String(lineNumber);
    const debugState = this.getDebugState(operatorId);
    return debugState.has(line) ? debugState.get(line)!.condition : "";
  }

  /**
   * Updates the condition of a breakpoint if it differs from the existing one.
   *
   * @param operatorId - The unique ID of the operator.
   * @param lineNumber - The line number where the breakpoint is set.
   * @param condition - The new condition to be applied to the breakpoint.
   */
  doUpdateBreakpointCondition(operatorId: string, lineNumber: number, condition: string) {
    if (condition === this.getCondition(operatorId, lineNumber)) return;

    const workerIds = this.executeWorkflowService.getWorkerIds(operatorId);
    const debugState = this.getDebugState(operatorId);
    const breakpointInfo = debugState.get(String(lineNumber));

    if (isDefined(breakpointInfo)) {
      workerIds.forEach(workerId => {
        this.workflowWebsocketService.send("DebugCommandRequest", {
          operatorId,
          workerId,
          cmd: `condition ${breakpointInfo.breakpointId} ${condition}`,
        });
      });
      debugState.set(String(lineNumber), { ...breakpointInfo, condition });
    }
  }

  /**
   * Adds or removes a breakpoint based on its existence.
   *
   * @param operatorId - The unique ID of the operator.
   * @param lineNumber - The line number to add or remove the breakpoint from.
   */
  doModifyBreakpoint(operatorId: string, lineNumber: number) {
    const workerIds = this.executeWorkflowService.getWorkerIds(operatorId);
    const debugState = this.getDebugState(operatorId);
    const breakpointId = debugState.get(String(lineNumber))?.breakpointId;
    const cmd = isDefined(breakpointId) ? `clear ${breakpointId}` : `break ${lineNumber}`;

    workerIds.forEach(workerId => {
      this.workflowWebsocketService.send("DebugCommandRequest", {
        operatorId,
        workerId,
        cmd,
      });
    });
  }

  /**
   * Continues the execution by resetting the temporary breakpoints.
   *
   * @param operatorId - The unique ID of the operator.
   * @param workerId - The ID of the worker to continue execution on.
   */
  doContinue(operatorId: string, workerId: string) {
    this.markContinue(operatorId);
    this.workflowWebsocketService.send("DebugCommandRequest", {
      operatorId,
      workerId,
      cmd: "continue",
    });
  }

  /**
   * Steps through the execution.
   *
   * @param operatorId - The unique ID of the operator.
   * @param workerId - The ID of the worker to step execution on.
   */
  doStep(operatorId: string, workerId: string) {
    this.markContinue(operatorId);
    this.workflowWebsocketService.send("DebugCommandRequest", {
      operatorId,
      workerId,
      cmd: "next",
    });
  }

  /**
   * Clears the debug state of every operator that goes back to Uninitialized, including state left
   * behind by an operator since deleted: it belongs to a run that is over, and would come back with
   * the operator if the deletion were undone. An operator with no debug state is skipped, not given one.
   */
  private registerOperatorStateChangeHandler() {
    this.workflowStatusService.getStateUpdateStream().subscribe(event => {
      const graph = this.workflowActionService.getTexeraGraph();
      Object.entries(event)
        .filter(
          ([operatorId, state]) => state === OperatorState.Uninitialized && graph.hasOperatorDebugState(operatorId)
        )
        .forEach(([operatorId]) => graph.getOperatorDebugState(operatorId).clear());
    });
  }

  /**
   * Registers the console update handlers, once for every operator. Each debugger message is
   * handled for the operator it names, provided that operator is in the open workflow; nothing in
   * the shared pipeline may throw, or it would stop for the rest of the session.
   */
  private registerConsoleUpdateHandler() {
    const debugMessageStream = this.workflowWebsocketService.subscribeToEvent("ConsoleUpdateEvent").pipe(
      filter(evt => evt.messages.length > 0 && this.workflowActionService.getTexeraGraph().hasOperator(evt.operatorId)),
      mergeMap(evt => evt.messages.map(msg => ({ operatorId: evt.operatorId, msg }))),
      filter(({ msg }) => msg.source === "(Pdb)" && msg.msgType.name === "DEBUGGER")
    );

    // Handle stepping message.
    // Example:
    //   > /path/to/file.py(10)<module>()
    debugMessageStream
      .pipe(
        filter(({ msg }) => msg.title.startsWith(">")),
        map(({ operatorId, msg }) => ({ operatorId, ...this.extractInfo(msg.title) }))
      )
      .subscribe(({ operatorId, lineNum }) => {
        if (!isDefined(lineNum)) return;
        this.markBreakpointAsHit(operatorId, lineNum);
      });

    // Handle breakpoint creation message.
    // Example:
    //   Breakpoint 1 at /path/to/file.py:10
    debugMessageStream
      .pipe(
        filter(({ msg }) => msg.title.startsWith("Breakpoint")),
        map(({ operatorId, msg }) => ({ operatorId, ...this.extractInfo(msg.title) }))
      )
      .subscribe(({ operatorId, breakpointId, lineNum }) => {
        if (isDefined(breakpointId) && isDefined(lineNum)) {
          const debugState = this.getDebugState(operatorId);
          const line = String(lineNum);
          // A paused line may already exist as a step position without a breakpoint.
          debugState.set(line, {
            breakpointId,
            condition: "",
            hit: debugState.get(line)?.hit ?? false,
          });
        }

        this.continueIfNotHittingBreakpoint(operatorId);
      });

    // Handle breakpoint deletion message.
    // Example:
    //   Deleted breakpoint 1 at /path/to/file.py:10
    debugMessageStream
      .pipe(
        filter(({ msg }) => msg.title.startsWith("Deleted")),
        map(({ operatorId, msg }) => ({ operatorId, ...this.extractInfo(msg.title) }))
      )
      .subscribe(({ operatorId, lineNum }) => {
        if (!isDefined(lineNum)) {
          return;
        }
        const debugState = this.getDebugState(operatorId);
        if (!debugState.has(String(lineNum))) {
          return;
        }
        const breakpointInfo = debugState.get(String(lineNum))!;
        debugState.delete(String(lineNum));

        // if the breakpoint was hit, we need to keep it in the debug state
        if (breakpointInfo.hit) {
          debugState.set(String(lineNum), { ...breakpointInfo, breakpointId: undefined });
        }

        this.continueIfNotHittingBreakpoint(operatorId);
      });

    // Handle breakpoint blank message.
    // Example:
    //   *** Blank or comment
    debugMessageStream
      .pipe(filter(({ msg }) => msg.title.startsWith("*** Blank or comment")))
      .subscribe(({ operatorId }) => this.continueIfNotHittingBreakpoint(operatorId));
  }

  /**
   * Marks a breakpoint as hit, creating a temporary one if needed.
   *
   * @param operatorId - The unique ID of the operator.
   * @param lineNum - The line number of the breakpoint to mark as hit.
   */
  private markBreakpointAsHit(operatorId: string, lineNum: number) {
    const line = String(lineNum);
    const debugState = this.getDebugState(operatorId);
    if (!debugState.has(line)) {
      debugState.set(line, { breakpointId: undefined, condition: "", hit: false });
    }
    const breakpoint = debugState.get(line)!;
    debugState.set(line, { ...breakpoint, hit: true });
  }

  /**
   * Resets hit status and removes temporary breakpoints.
   *
   * @param operatorId - The unique ID of the operator.
   */
  private markContinue(operatorId: string) {
    const debugState = this.getDebugState(operatorId);
    debugState.forEach((value, key) => {
      if (value.hit) debugState.set(key, { ...value, hit: false });
      if (!value.breakpointId) debugState.delete(key);
    });
  }

  /**
   * Extracts breakpoint information from a message.
   *
   * @param message - The message string containing breakpoint information.
   * @returns An object containing breakpointId and lineNum.
   */
  private extractInfo(message: string): { breakpointId?: number; lineNum?: number } {
    const match = message.match(/(?:Breakpoint|Deleted breakpoint) (\d+) at .+:(\d+)/);
    if (match) return { breakpointId: parseInt(match[1], 10), lineNum: parseInt(match[2], 10) };

    const lineMatch = message.match(/\.py\((\d+)\)|:(\d+)/);
    if (lineMatch) return { lineNum: parseInt(lineMatch[1] || lineMatch[2], 10) };

    return {};
  }

  /**
   * Checks if any breakpoint is currently hit (paused) in the debug state
   * for the given operator.
   *
   * @param {string} operatorId - The unique ID of the operator.
   * @returns {boolean} - Returns `true` if any breakpoint is hit, otherwise `false`.
   */
  private isHittingBreakpoint(operatorId: string): boolean {
    const debugState = this.getDebugState(operatorId);
    return Array.from(debugState.values()).some(breakpoint => breakpoint.hit);
  }

  /**
   * Sends a "continue" command to all workers of the specified operator
   * if no breakpoints are currently hit. If a breakpoint is hit, the
   * function exits without sending the "continue" command.
   *
   * @param {string} operatorId - The unique ID of the operator.
   */
  private continueIfNotHittingBreakpoint(operatorId: string): void {
    // If any breakpoint is hit, do not send the "continue" command.
    if (this.isHittingBreakpoint(operatorId)) {
      return;
    }

    // Retrieve all worker IDs and send the "continue" command to each worker.
    this.executeWorkflowService.getWorkerIds(operatorId).forEach(workerId => this.doContinue(operatorId, workerId));
  }
}
