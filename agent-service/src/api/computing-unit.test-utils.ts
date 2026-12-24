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

import type { Server, ServerWebSocket } from "bun";

// A stand-in for a computing unit's workflow websocket, for specs: a real socket on a free port
// that answers the agent service's requests as the unit does. The events below have the shape
// the unit gives them on the wire (TexeraWebSocketEvent in amber, written by Jackson).

type WireEvent = Record<string, unknown> & { type: string };

export function stateEvent(state: string): WireEvent {
  return { type: "WorkflowStateEvent", state };
}

/** The execution is in the unit's queue, at this place, counted from 1. */
export function queuedEvent(position: number): WireEvent {
  return { type: "WorkflowQueuedEvent", position };
}

export function fatalError(message: string, type = "EXECUTION_FAILURE", operatorId = ""): Record<string, unknown> {
  return {
    type: {
      value: type === "COMPILATION_ERROR" ? 0 : 1,
      index: type === "COMPILATION_ERROR" ? 0 : 1,
      name: type,
      executionFailure: type === "EXECUTION_FAILURE",
      compilationError: type === "COMPILATION_ERROR",
      unrecognized: false,
    },
    timestamp: { seconds: 1797644128, nanos: 878000000, unknownFields: { fields: {} } },
    message,
    details: `${message}\n\tat org.apache.texera...`,
    operatorId,
    workerId: "",
  };
}

export function errorEvent(...fatalErrors: Record<string, unknown>[]): WireEvent {
  return { type: "WorkflowErrorEvent", fatalErrors };
}

export function consoleMessage(msgType: string, title: string, message = ""): Record<string, unknown> {
  return {
    workerId: "Worker:WF1-op-main-0",
    timestamp: { seconds: 1797644105, nanos: 872099000, unknownFields: { fields: {} } },
    msgType: { value: 1, index: 1, name: msgType, error: msgType === "ERROR", print: msgType === "PRINT" },
    source: "udf-v1:process_tuple:7",
    title,
    message,
  };
}

export function consoleEvent(operatorId: string, ...messages: Record<string, unknown>[]): WireEvent {
  return { type: "ConsoleUpdateEvent", operatorId, messages };
}

export function statisticsEvent(operatorStates: Record<string, string>): WireEvent {
  return {
    type: "OperatorStatisticsUpdateEvent",
    operatorStatistics: Object.fromEntries(
      Object.entries(operatorStates).map(([operatorId, operatorState]) => [
        operatorId,
        { operatorState, aggregatedInputRowCount: 0, inputPortMetrics: {}, aggregatedOutputRowCount: 0 },
      ])
    ),
  };
}

/** An update on the results of the execution with this id: here, that one table has three rows now. */
export function resultUpdateEvent(executionId: number): WireEvent {
  return {
    type: "WebResultUpdateEvent",
    executionId,
    updates: { op: { mode: { type: "PaginationMode" }, totalNumTuples: 3, dirtyPageIndices: [1] } },
    tableStats: {},
  };
}

export class FakeComputingUnit {
  /** The address each connection asked for, in order. */
  readonly urls: string[] = [];
  /** Every request received, in order, heartbeats left out. */
  readonly requests: any[] = [];
  /** How many heartbeats were received. */
  heartbeatCount = 0;

  /** What the unit holds when a connection opens: sent first, before the event that ends the replay. */
  replay: WireEvent[] = [];
  /** False for a unit that never ends the replay. */
  endsReplay = true;
  /** The id of the execution that `executes` starts. */
  executionId = 1;

  /** Called with each request to execute. The default takes none: see `executes`. */
  onExecute: (request: any) => void = () => {};
  /** Called with each request to kill. The default reports the execution killed. */
  onKill: () => void = () => this.send(stateEvent("Killed"));

  private readonly server: Server<undefined>;
  private readonly sockets = new Set<ServerWebSocket<undefined>>();

  constructor() {
    this.server = Bun.serve({
      port: 0,
      fetch: (request, server) => {
        this.urls.push(request.url);
        return server.upgrade(request) ? undefined : new Response("expected a websocket", { status: 400 });
      },
      websocket: {
        open: socket => {
          this.sockets.add(socket);
          for (const event of this.replay) {
            socket.send(JSON.stringify(event));
          }
          if (this.endsReplay) {
            socket.send(JSON.stringify({ type: "ClusterStatusUpdateEvent", numWorkers: 1 }));
          }
        },
        message: (_socket, message) => this.receive(JSON.parse(String(message))),
        close: socket => {
          this.sockets.delete(socket);
        },
      },
    });
  }

  /** The unit's address, as the execution endpoint setting would give it. */
  get endpoint(): string {
    return `http://localhost:${this.server.port}`;
  }

  /** How many connections are open now. */
  get connectionCount(): number {
    return this.sockets.size;
  }

  /** The requests of one type, in the order received. */
  requestsOfType(type: string): any[] {
    return this.requests.filter(request => request.type === type);
  }

  /**
   * Makes the unit take every request to execute and then send these events. It reports
   * "Initializing" as it starts the execution and again as the execution's own first state, as
   * the unit does. An execution these events complete is followed by an update on its results,
   * as one that stored a result is.
   */
  executes(...events: WireEvent[]): void {
    this.onExecute = () => {
      this.send(stateEvent("Initializing"));
      this.send(stateEvent("Initializing"));
      for (const event of events) {
        this.send(event);
      }
      if (events.some(event => event.type === "WorkflowStateEvent" && event.state === "Completed")) {
        this.send(resultUpdateEvent(this.executionId));
      }
    };
  }

  /** Sends an event, or any other text, to every open connection. */
  send(event: WireEvent | string): void {
    const frame = typeof event === "string" ? event : JSON.stringify(event);
    for (const socket of this.sockets) {
      socket.send(frame);
    }
  }

  /** Closes every open connection from the unit's side. */
  closeConnections(): void {
    for (const socket of this.sockets) {
      socket.close();
    }
  }

  /** Stops listening and drops every connection. */
  stop(): void {
    // Not awaited: with Bun 1.3.3 the promise stays pending once the server has closed a websocket itself.
    void this.server.stop(true);
  }

  private receive(request: any): void {
    if (request.type === "HeartBeatRequest") {
      this.heartbeatCount++;
      this.send({ type: "HeartBeatResponse" });
      return;
    }
    this.requests.push(request);
    switch (request.type) {
      case "WorkflowExecuteRequest":
        this.onExecute(request);
        break;
      case "WorkflowKillRequest":
        this.onKill();
        break;
    }
  }
}
