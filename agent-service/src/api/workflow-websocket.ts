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

import {
  BehaviorSubject,
  NEVER,
  Subject,
  filter,
  firstValueFrom,
  fromEvent,
  map,
  merge,
  of,
  take,
  throwError,
  timeout,
  type MonoTypeOperatorFunction,
  type Observable,
} from "rxjs";
import { z } from "zod";
import {
  ConsoleMessageType,
  OperatorState,
  WorkflowExecutionState,
  WorkflowFatalErrorType,
  type ConsoleMessageSummary,
  type WorkflowFatalError,
} from "../types/execution";
import type { LogicalPlan, WorkflowSettings } from "../types/workflow";

/**
 * The agent service as one more client of a computing unit's workflow websocket
 * (`/wsapi/workflow-websocket`): the connection every open canvas of a workflow holds.
 *
 * It sends the requests the canvas sends and reads the events the canvas reads, so an execution
 * is started and followed in one way, whoever asks for it. The frontend's counterpart is
 * WorkflowWebsocketService. Rows are not read here: like the canvas, the agent service reads
 * them from the Result Service (result-api).
 */

// ---------------------------------------------------------------------------------------------
// Requests: those of the canvas's requests the agent sends (TexeraWebSocketRequest in amber).
// ---------------------------------------------------------------------------------------------

export interface WorkflowExecuteRequest {
  readonly executionName: string;
  readonly engineVersion: string;
  readonly logicalPlan: LogicalPlan;
  readonly workflowSettings: WorkflowSettings;
  readonly emailNotificationEnabled: boolean;
  readonly computingUnitId: number;
  readonly warehouseId?: number;
  /** The unit kills the execution once it has taken this long since its start. The canvas sets no limit. */
  readonly timeoutSeconds?: number;
}

export type TexeraWebsocketRequest =
  | { readonly type: "HeartBeatRequest" }
  | ({ readonly type: "WorkflowExecuteRequest" } & WorkflowExecuteRequest)
  | { readonly type: "WorkflowKillRequest" };

// ---------------------------------------------------------------------------------------------
// Events: those of the canvas's events the agent reads (TexeraWebSocketEvent in amber). Each is
// validated as it arrives, since it is JSON from another service. An event of any other type
// is ignored.
// ---------------------------------------------------------------------------------------------

// Jackson writes a ScalaPB enum as an object, of which the name is the stable part.
const protoEnumSchema = z.object({ name: z.string() });

const fatalErrorTypes = new Set<string>(Object.values(WorkflowFatalErrorType));
const consoleMessageTypes = new Set<string>(Object.values(ConsoleMessageType));
const workflowStates = new Set<string>(Object.values(WorkflowExecutionState));
const operatorStates = new Set<string>(Object.values(OperatorState));

// The unit writes the engine's READY state as "Initializing" (Utils.aggregatedStateToString in amber).
function engineStateName(state: string): string {
  return state === "Initializing" ? WorkflowExecutionState.READY : state;
}

const workflowStateSchema = z.string().transform((state): WorkflowExecutionState => {
  const name = engineStateName(state);
  return workflowStates.has(name) ? (name as WorkflowExecutionState) : WorkflowExecutionState.UNKNOWN;
});

const operatorStateSchema = z.string().transform((state): OperatorState => {
  const name = engineStateName(state);
  return operatorStates.has(name) ? (name as OperatorState) : OperatorState.UNKNOWN;
});

const fatalErrorSchema = z
  .object({
    type: protoEnumSchema,
    timestamp: z.object({ seconds: z.number(), nanos: z.number() }),
    message: z.string(),
    details: z.string().default(""),
    operatorId: z.string().default(""),
    workerId: z.string().default(""),
  })
  .transform((error): WorkflowFatalError => ({
    ...error,
    type: {
      name: fatalErrorTypes.has(error.type.name)
        ? (error.type.name as WorkflowFatalErrorType)
        : WorkflowFatalErrorType.EXECUTION_FAILURE,
    },
  }));

// A message of a type this service does not know is left out: console messages are auxiliary.
const consoleMessagesSchema = z
  .array(z.object({ msgType: protoEnumSchema, title: z.string().default(""), message: z.string() }))
  .transform((messages): ConsoleMessageSummary[] =>
    messages
      .filter(message => consoleMessageTypes.has(message.msgType.name))
      .map(message => ({
        msgType: message.msgType.name as ConsoleMessageType,
        title: message.title,
        message: message.message,
      }))
  );

const eventSchemas = {
  WorkflowStateEvent: z.object({ state: workflowStateSchema }),
  // The execution is in the unit's queue, because the unit holds as many others as it may.
  WorkflowQueuedEvent: z.object({}),
  // The unit's answer to an execute request, which only its sender gets: the id of the execution
  // it started, or why it never will start one.
  WorkflowExecuteResponse: z.object({ executionId: z.number().optional(), errorMessage: z.string() }),
  WorkflowErrorEvent: z.object({ fatalErrors: z.array(fatalErrorSchema) }),
  OperatorStatisticsUpdateEvent: z.object({
    operatorStatistics: z.record(z.object({ operatorState: operatorStateSchema })),
  }),
  ConsoleUpdateEvent: z.object({ operatorId: z.string(), messages: consoleMessagesSchema }),
  // The last event the unit sends when a connection opens: see WorkflowWebsocket.open.
  ClusterStatusUpdateEvent: z.object({}),
} as const;

type EventType = keyof typeof eventSchemas;

export type TexeraWebsocketEvent = {
  [T in EventType]: { readonly type: T } & z.output<(typeof eventSchemas)[T]>;
}[EventType];

function parseEvent(data: string): TexeraWebsocketEvent | undefined {
  const json: unknown = JSON.parse(data);
  const type = z.object({ type: z.string() }).safeParse(json);
  if (!type.success || !(type.data.type in eventSchemas)) {
    return undefined;
  }
  const eventType = type.data.type as EventType;
  return { type: eventType, ...eventSchemas[eventType].parse(json) } as TexeraWebsocketEvent;
}

// ---------------------------------------------------------------------------------------------
// The workflow's execution on the unit, as the events have described it so far.
// ---------------------------------------------------------------------------------------------

/**
 * What a connection knows of the workflow's execution: its state, and what the unit has reported
 * with it. A connection that opens while the unit holds an execution starts with all of it,
 * because the unit sends its state to every new connection. "Uninitialized" with nothing else
 * means the unit holds none.
 */
export interface ExecutionStateInfo {
  readonly state: WorkflowExecutionState;
  /**
   * The execution's id, by which the Result Service names it. It is known once the unit has
   * started the execution this connection asked for, and from then on all of this is about that one.
   */
  readonly executionId?: number;
  readonly operatorStates: Readonly<Record<string, OperatorState>>;
  /** Each operator's latest console messages. */
  readonly consoleMessages: Readonly<Record<string, ReadonlyArray<ConsoleMessageSummary>>>;
  /** The first error each operator printed. What it printed after can push it out of its latest messages. */
  readonly consoleErrors: Readonly<Record<string, ConsoleMessageSummary>>;
  readonly fatalErrors: ReadonlyArray<WorkflowFatalError>;
}

// The unit keeps this many of an operator's console messages (python-console-buffer-size), and
// so does the canvas (operator-console-message-buffer-size).
const CONSOLE_MESSAGE_BUFFER_SIZE = 100;

const NO_EXECUTION: ExecutionStateInfo = {
  state: WorkflowExecutionState.UNINITIALIZED,
  operatorStates: {},
  consoleMessages: {},
  consoleErrors: {},
  fatalErrors: [],
};

export function isTerminalState(state: WorkflowExecutionState): boolean {
  return (
    state === WorkflowExecutionState.COMPLETED ||
    state === WorkflowExecutionState.FAILED ||
    state === WorkflowExecutionState.KILLED ||
    state === WorkflowExecutionState.TERMINATED
  );
}

function applyEvent(stateInfo: ExecutionStateInfo, event: TexeraWebsocketEvent): ExecutionStateInfo {
  switch (event.type) {
    case "WorkflowStateEvent":
      // Once this connection's own execution has ended, it can only still turn out to have failed.
      // Any other state comes from what a client did next: the unit tells every connection "Killed"
      // when an execution is stopped in its queue, and reports a pause or resume that came too late.
      if (
        stateInfo.executionId !== undefined &&
        isTerminalState(stateInfo.state) &&
        event.state !== WorkflowExecutionState.FAILED
      ) {
        return stateInfo;
      }
      if (event.state !== WorkflowExecutionState.READY) {
        return { ...stateInfo, state: event.state };
      }
      // Every connection is told READY when an execution starts, whoever started it, so what was
      // known of the execution before it ends here. It is told so twice, and what comes in between
      // is still about the execution before, so the second READY ends that as well.
      return { ...NO_EXECUTION, state: event.state };
    case "WorkflowQueuedEvent":
      // It is sent again each time the execution moves up the queue. What was known of the
      // execution before it ends with the first. Once this connection's own execution has started,
      // the one in the queue is another, which changes nothing until it starts.
      return stateInfo.state === WorkflowExecutionState.QUEUED || stateInfo.executionId !== undefined
        ? stateInfo
        : { ...NO_EXECUTION, state: WorkflowExecutionState.QUEUED };
    case "WorkflowExecuteResponse":
      return event.executionId === undefined ? stateInfo : { ...stateInfo, executionId: event.executionId };
    case "WorkflowErrorEvent":
      return { ...stateInfo, fatalErrors: event.fatalErrors };
    case "OperatorStatisticsUpdateEvent":
      return {
        ...stateInfo,
        operatorStates: {
          ...stateInfo.operatorStates,
          ...Object.fromEntries(
            Object.entries(event.operatorStatistics).map(([operatorId, statistics]) => [
              operatorId,
              statistics.operatorState,
            ])
          ),
        },
      };
    case "ConsoleUpdateEvent": {
      // The unit sends one for every operator that has printed, whenever any of them prints, so
      // most carry no message.
      if (event.messages.length === 0) {
        return stateInfo;
      }
      const error = event.messages.find(message => message.msgType === ConsoleMessageType.ERROR);
      const isFirstError = error !== undefined && !(event.operatorId in stateInfo.consoleErrors);
      // Each event carries the operator's new messages only.
      return {
        ...stateInfo,
        consoleMessages: {
          ...stateInfo.consoleMessages,
          [event.operatorId]: [...(stateInfo.consoleMessages[event.operatorId] ?? []), ...event.messages].slice(
            -CONSOLE_MESSAGE_BUFFER_SIZE
          ),
        },
        consoleErrors: isFirstError
          ? { ...stateInfo.consoleErrors, [event.operatorId]: error }
          : stateInfo.consoleErrors,
      };
    }
    default:
      return stateInfo;
  }
}

// ---------------------------------------------------------------------------------------------
// The connection.
// ---------------------------------------------------------------------------------------------

/** The connection was lost, or the unit did not answer on it. */
export class WorkflowWebsocketError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkflowWebsocketError";
  }
}

/** Another execution of the workflow started on the unit, which ends the one before it. */
export class ExecutionReplacedError extends Error {
  constructor() {
    super("Another execution of this workflow started on the computing unit and replaced this one");
    this.name = "ExecutionReplacedError";
  }
}

/** Tells once that the caller gave up. */
export function whenAborted(abortSignal?: AbortSignal): Observable<"abort"> {
  if (!abortSignal) return NEVER;
  if (abortSignal.aborted) return of("abort" as const);
  return fromEvent(abortSignal, "abort").pipe(
    take(1),
    map(() => "abort" as const)
  );
}

/**
 * Fails a wait for the unit's answer when the answer, or the next part of it, takes longer than
 * `timeoutMs`. `awaited` names what the unit was to answer, for the error's message.
 */
export function withRequestTimeout<T>(timeoutMs: number, awaited: string): MonoTypeOperatorFunction<T> {
  return timeout({
    each: timeoutMs,
    with: () => throwError(() => new WorkflowWebsocketError(`The computing unit did not answer ${awaited} in time`)),
  });
}

/** What the websocket's address is made of: the unit, the workflow, and the user it is opened for. */
export interface WorkflowWebsocketAddress {
  /** The computing unit's address as the execution endpoint setting gives it (http or https). */
  readonly executionEndpoint: string;
  readonly workflowId: number;
  readonly computingUnitId: number;
  readonly userToken: string;
}

// The canvas sends one every ten seconds (WS_HEARTBEAT_INTERVAL_MS), which keeps an idle connection open.
const HEARTBEAT_INTERVAL_MS = 10_000;

function unreadableEventReason(error: unknown): string {
  if (error instanceof z.ZodError) {
    return error.issues.map(issue => `${issue.path.join(".")}: ${issue.message}`).join("; ");
  }
  return error instanceof Error ? error.message : String(error);
}

export class WorkflowWebsocket {
  private readonly eventSubject = new Subject<TexeraWebsocketEvent>();
  private readonly executionStateSubject = new BehaviorSubject<ExecutionStateInfo>(NO_EXECUTION);
  private executionState = NO_EXECUTION;
  private heartbeat?: ReturnType<typeof setInterval>;
  private ended = false;
  private replaced = false;

  private constructor(private readonly socket: WebSocket) {
    socket.onopen = () => {
      this.heartbeat = setInterval(() => {
        if (this.isOpen()) this.send({ type: "HeartBeatRequest" });
      }, HEARTBEAT_INTERVAL_MS);
    };
    socket.onmessage = message => this.receive(String(message.data));
    socket.onerror = () => this.end(new WorkflowWebsocketError("The connection to the computing unit failed"));
    // The unit gives a reason when it refuses what it received, such as a plan larger than one request may be.
    socket.onclose = ({ reason }) =>
      this.end(new WorkflowWebsocketError(`The computing unit closed the connection${reason ? `: ${reason}` : ""}`));
  }

  /**
   * Opens the connection and waits until the unit has sent the state of the execution it holds.
   *
   * The unit sends that state to a new connection before anything else, and a
   * ClusterStatusUpdateEvent last (WorkflowWebsocketResource.myOnOpen in amber), so
   * `getExecutionState()` is what the unit holds by the time this resolves. Fails with the
   * signal's reason when the caller gives up before that.
   */
  static async open(
    address: WorkflowWebsocketAddress,
    timeoutMs: number,
    abortSignal?: AbortSignal
  ): Promise<WorkflowWebsocket> {
    const url =
      `${address.executionEndpoint.replace(/^http/, "ws")}/wsapi/workflow-websocket` +
      `?wid=${address.workflowId}&cuid=${address.computingUnitId}&access-token=${encodeURIComponent(address.userToken)}`;
    let socket: WebSocket;
    try {
      socket = new WebSocket(url);
    } catch {
      // Not told with the error's own message, which holds the whole URL and with it the user's token.
      throw new WorkflowWebsocketError(
        `The computing unit's address is not a valid http or https URL: ${address.executionEndpoint}`
      );
    }
    const connection = new WorkflowWebsocket(socket);
    try {
      const opened = connection.getEventStream().pipe(filter(event => event.type === "ClusterStatusUpdateEvent"));
      await firstValueFrom(
        merge(opened, whenAborted(abortSignal)).pipe(withRequestTimeout(timeoutMs, "the new connection"))
      );
      abortSignal?.throwIfAborted();
    } catch (error) {
      connection.close();
      throw error;
    }
    return connection;
  }

  /** The workflow's execution as known now, or as last known once the connection has ended. */
  getExecutionState(): ExecutionStateInfo {
    return this.executionState;
  }

  /**
   * The execution as known now, then again each time an event changes it. Fails when the
   * connection is lost, and when another execution replaces the one this connection started.
   */
  getExecutionStateStream(): Observable<ExecutionStateInfo> {
    return this.executionStateSubject.asObservable();
  }

  /** The events from here on. Fails when the stream of the execution's state does. */
  getEventStream(): Observable<TexeraWebsocketEvent> {
    return this.eventSubject.asObservable();
  }

  /** Fails if another execution has replaced the one this connection started. */
  throwIfReplaced(): void {
    if (this.replaced) throw new ExecutionReplacedError();
  }

  /**
   * Sends a request. The unit's answer is one or more of the events, so a caller subscribes to
   * them right after this returns: no event is delivered before the caller's own code has run.
   */
  send(request: TexeraWebsocketRequest): void {
    if (!this.isOpen()) {
      throw new WorkflowWebsocketError("The connection to the computing unit is not open");
    }
    this.socket.send(JSON.stringify(request));
  }

  close(): void {
    this.end();
  }

  private isOpen(): boolean {
    return this.socket.readyState === WebSocket.OPEN;
  }

  private receive(data: string): void {
    if (this.ended) return;
    let event: TexeraWebsocketEvent | undefined;
    try {
      event = parseEvent(data);
    } catch (error) {
      this.end(
        new WorkflowWebsocketError(
          `The computing unit sent an event that cannot be read (${unreadableEventReason(error)})`
        )
      );
      return;
    }
    if (!event) return;
    // The unit answers an execute request before any other execution of the workflow can start, so
    // READY after that answer is about another execution. The connection ends here, since a request
    // to kill sent on it would reach that one.
    const reportsReady = event.type === "WorkflowStateEvent" && event.state === WorkflowExecutionState.READY;
    if (reportsReady && this.executionState.executionId !== undefined) {
      this.replaced = true;
      this.end(new ExecutionReplacedError());
      return;
    }
    const executionState = applyEvent(this.executionState, event);
    if (executionState !== this.executionState) {
      this.executionState = executionState;
      this.executionStateSubject.next(executionState);
    }
    this.eventSubject.next(event);
  }

  // Closes the connection and ends both streams, once: with the error for whoever still waits on
  // them, or quietly when this side is done.
  private end(error?: Error): void {
    if (this.ended) return;
    this.ended = true;
    clearInterval(this.heartbeat);
    this.socket.close();
    if (error) {
      this.eventSubject.error(error);
      this.executionStateSubject.error(error);
    } else {
      this.eventSubject.complete();
      this.executionStateSubject.complete();
    }
  }
}
