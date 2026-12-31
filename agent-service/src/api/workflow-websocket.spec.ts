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
import { filter, firstValueFrom, lastValueFrom, timeout, toArray } from "rxjs";
import {
  ExecutionReplacedError,
  WorkflowWebsocket,
  WorkflowWebsocketError,
  isTerminalState,
  type ExecutionStateInfo,
  type TexeraWebsocketEvent,
  type TexeraWebsocketRequest,
} from "./workflow-websocket";
import {
  FakeComputingUnit,
  consoleEvent,
  consoleMessage,
  errorEvent,
  executeResponse,
  fatalError,
  queuedEvent,
  stateEvent,
  statisticsEvent,
} from "./computing-unit.test-utils";
import { ConsoleMessageType, OperatorState, WorkflowExecutionState, WorkflowFatalErrorType } from "../types/execution";

let unit: FakeComputingUnit;
let connection: WorkflowWebsocket | undefined;

beforeEach(() => {
  unit = new FakeComputingUnit();
  connection = undefined;
});

afterEach(() => {
  connection?.close();
  unit.stop();
});

async function open(timeoutMs = 500): Promise<WorkflowWebsocket> {
  connection = await WorkflowWebsocket.open(
    { executionEndpoint: unit.endpoint, workflowId: 7, computingUnitId: 3, userToken: "a/b+c" },
    timeoutMs
  );
  return connection;
}

// The execution as the connection knows it once it meets the condition.
function executionWhen(
  from: WorkflowWebsocket,
  condition: (execution: ExecutionStateInfo) => boolean
): Promise<ExecutionStateInfo> {
  return firstValueFrom(from.getExecutionStateStream().pipe(filter(condition), timeout(1000)));
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

describe("WorkflowWebsocket.open", () => {
  test("asks for the workflow's websocket on the unit, with the user's token", async () => {
    await open();

    const url = new URL(unit.urls[0]);
    expect(url.pathname).toBe("/wsapi/workflow-websocket");
    expect(Object.fromEntries(url.searchParams)).toEqual({ wid: "7", cuid: "3", "access-token": "a/b+c" });
  });

  test("knows the execution the unit holds by the time it resolves", async () => {
    unit.replay = [
      stateEvent("Running"),
      errorEvent(fatalError("an error", "COMPILATION_ERROR", "op-2")),
      statisticsEvent({ "op-1": "Completed", "op-2": "Running" }),
      consoleEvent("op-2", consoleMessage("PRINT", "hello", "world")),
    ];

    const execution = (await open()).getExecutionState();

    expect(execution.state).toBe(WorkflowExecutionState.RUNNING);
    expect(execution.operatorStates).toEqual({ "op-1": OperatorState.COMPLETED, "op-2": OperatorState.RUNNING });
    expect(execution.consoleMessages).toEqual({
      "op-2": [{ msgType: ConsoleMessageType.PRINT, title: "hello", message: "world" }],
    });
    expect(execution.fatalErrors).toMatchObject([
      { type: { name: WorkflowFatalErrorType.COMPILATION_ERROR }, message: "an error", operatorId: "op-2" },
    ]);
  });

  test("knows of no execution when the unit holds none", async () => {
    unit.replay = [stateEvent("Uninitialized")];

    expect((await open()).getExecutionState()).toEqual({
      state: WorkflowExecutionState.UNINITIALIZED,
      operatorStates: {},
      consoleMessages: {},
      consoleErrors: {},
      fatalErrors: [],
    });
  });

  test("fails without the user's token in the error when the unit's address is not an http or https URL", async () => {
    const address = { executionEndpoint: "localhost:8085", workflowId: 7, computingUnitId: 3, userToken: "s3cret" };

    const failure = await WorkflowWebsocket.open(address, 500).catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe("The computing unit's address is not a valid http or https URL: localhost:8085");
  });

  test("fails when nothing listens at the unit's address", async () => {
    unit.stop();

    const failure = await open().catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe("The connection to the computing unit failed");
  });

  test("fails, and closes the connection, when the unit does not send the state it holds in time", async () => {
    unit.endsReplay = false;

    const failure = await open(50).catch(error => error);
    await sleep(50);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe("The computing unit did not answer the new connection in time");
    expect(unit.connectionCount).toBe(0);
  });

  test("fails with the caller's reason, and closes the connection, when the caller gives up first", async () => {
    unit.endsReplay = false;
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 30);

    const failure = await WorkflowWebsocket.open(
      { executionEndpoint: unit.endpoint, workflowId: 7, computingUnitId: 3, userToken: "token" },
      5000,
      controller.signal
    ).catch(error => error);
    await sleep(50);

    expect(failure.name).toBe("AbortError");
    expect(unit.connectionCount).toBe(0);
  });

  test("fails when the unit closes the connection before it has sent the state it holds", async () => {
    unit.endsReplay = false;
    setTimeout(() => unit.closeConnections(), 30);

    const failure = await open().catch(error => error);

    expect(failure).toBeInstanceOf(WorkflowWebsocketError);
    expect(failure.message).toBe("The computing unit closed the connection");
  });
});

describe("WorkflowWebsocket - the execution it knows", () => {
  test("gives the execution as known now, then again with each event that changes it", async () => {
    unit.replay = [stateEvent("Running")];
    const opened = await open();
    const states = lastValueFrom(
      opened.getExecutionStateStream().pipe(
        filter((_, index) => index < 3),
        toArray(),
        timeout(1000)
      )
    );

    unit.send(stateEvent("Paused"));
    unit.send(stateEvent("Completed"));
    await executionWhen(opened, execution => isTerminalState(execution.state));
    opened.close();

    expect((await states).map(execution => execution.state)).toEqual([
      WorkflowExecutionState.RUNNING,
      WorkflowExecutionState.PAUSED,
      WorkflowExecutionState.COMPLETED,
    ]);
  });

  test("does not give the execution again for an event that leaves it as it was", async () => {
    unit.replay = [stateEvent("Running")];
    const opened = await open();
    const states = lastValueFrom(opened.getExecutionStateStream().pipe(toArray(), timeout(1000)));

    unit.send({ type: "ClusterStatusUpdateEvent", numWorkers: 2 });
    unit.send(executeResponse({ errorMessage: "refused" }));
    unit.send(stateEvent("Completed"));
    await executionWhen(opened, execution => isTerminalState(execution.state));
    opened.close();

    expect((await states).map(execution => execution.state)).toEqual([
      WorkflowExecutionState.RUNNING,
      WorkflowExecutionState.COMPLETED,
    ]);
  });

  test("gives the events from here on, and none it has no use for", async () => {
    unit.replay = [stateEvent("Running")];
    const opened = await open();
    const events = lastValueFrom(opened.getEventStream().pipe(toArray(), timeout(1000)));

    unit.send({ type: "RegionUpdateEvent", regions: [] });
    unit.send({ no: "type" } as never);
    unit.send(stateEvent("Completed"));
    await executionWhen(opened, execution => isTerminalState(execution.state));
    opened.close();

    expect(await events).toEqual([{ type: "WorkflowStateEvent", state: "Completed" } as TexeraWebsocketEvent]);
  });

  test("reads the unit's state names, of which Initializing is the engine's READY", async () => {
    const opened = await open();

    unit.send(stateEvent("Initializing"));
    expect((await executionWhen(opened, execution => execution.state !== "Uninitialized")).state).toBe(
      WorkflowExecutionState.READY
    );
    unit.send(stateEvent("Something new"));
    expect((await executionWhen(opened, execution => execution.state !== "Ready")).state).toBe(
      WorkflowExecutionState.UNKNOWN
    );
  });

  test("adds an operator's new console messages to those it has", async () => {
    const opened = await open();

    unit.send(consoleEvent("op", consoleMessage("PRINT", "one")));
    unit.send(consoleEvent("other", consoleMessage("PRINT", "elsewhere")));
    unit.send(consoleEvent("op", consoleMessage("ERROR", "two"), consoleMessage("DEBUGGER", "three")));
    const execution = await executionWhen(opened, execution => execution.consoleMessages.op?.length === 3);

    expect(execution.consoleMessages.op.map(message => [message.msgType, message.title])).toEqual([
      [ConsoleMessageType.PRINT, "one"],
      [ConsoleMessageType.ERROR, "two"],
      [ConsoleMessageType.DEBUGGER, "three"],
    ]);
    expect(execution.consoleMessages.other).toHaveLength(1);
  });

  test("keeps an operator's last hundred console messages, as the unit and the canvas do", async () => {
    const opened = await open();

    for (let index = 0; index < 105; index++) {
      unit.send(consoleEvent("op", consoleMessage("PRINT", `line ${index}`)));
    }
    unit.send(stateEvent("Completed"));
    const execution = await executionWhen(opened, execution => isTerminalState(execution.state));

    expect(execution.consoleMessages.op).toHaveLength(100);
    expect(execution.consoleMessages.op[0].title).toBe("line 5");
    expect(execution.consoleMessages.op[99].title).toBe("line 104");
  });

  test("keeps an operator's first error when its later messages push it out of the latest hundred", async () => {
    const opened = await open();

    unit.send(consoleEvent("op", consoleMessage("PRINT", "before")));
    unit.send(consoleEvent("op", consoleMessage("ERROR", "first", "its trace")));
    unit.send(consoleEvent("op", consoleMessage("ERROR", "second")));
    for (let index = 0; index < 100; index++) {
      unit.send(consoleEvent("op", consoleMessage("PRINT", `line ${index}`)));
    }
    unit.send(consoleEvent("other", consoleMessage("PRINT", "no error here")));
    unit.send(stateEvent("Completed"));
    const execution = await executionWhen(opened, execution => isTerminalState(execution.state));

    expect(execution.consoleMessages.op.map(message => message.msgType)).not.toContain(ConsoleMessageType.ERROR);
    expect(execution.consoleErrors).toEqual({
      op: { msgType: ConsoleMessageType.ERROR, title: "first", message: "its trace" },
    });
  });

  test("does not give the execution again for a console update that carries no message", async () => {
    // The unit sends one for every operator that has printed, whenever any of them prints.
    unit.replay = [stateEvent("Running")];
    const opened = await open();
    const states = lastValueFrom(opened.getExecutionStateStream().pipe(toArray(), timeout(1000)));

    unit.send(consoleEvent("op"));
    unit.send(stateEvent("Completed"));
    await executionWhen(opened, execution => isTerminalState(execution.state));
    opened.close();

    expect((await states).map(execution => execution.state)).toEqual([
      WorkflowExecutionState.RUNNING,
      WorkflowExecutionState.COMPLETED,
    ]);
    expect((await states)[1].consoleMessages).toEqual({});
  });

  test("keeps the state of the operators an update does not name", async () => {
    const opened = await open();

    unit.send(statisticsEvent({ a: "Running", b: "Running" }));
    unit.send(statisticsEvent({ b: "Completed" }));
    const execution = await executionWhen(opened, execution => execution.operatorStates.b === OperatorState.COMPLETED);

    expect(execution.operatorStates).toEqual({ a: OperatorState.RUNNING, b: OperatorState.COMPLETED });
  });

  test("takes the unit's latest list of errors for the whole list", async () => {
    const opened = await open();

    unit.send(errorEvent(fatalError("first")));
    unit.send(errorEvent(fatalError("second"), fatalError("third")));
    const execution = await executionWhen(opened, execution => execution.fatalErrors.length === 2);

    expect(execution.fatalErrors.map(error => error.message)).toEqual(["second", "third"]);
  });

  test("forgets the execution before when the unit reports that another one starts", async () => {
    unit.replay = [
      stateEvent("Failed"),
      errorEvent(fatalError("earlier")),
      statisticsEvent({ op: "Failed" }),
      consoleEvent("op", consoleMessage("ERROR", "earlier")),
    ];
    const opened = await open();

    unit.send(stateEvent("Initializing"));
    const execution = await executionWhen(opened, execution => execution.state === WorkflowExecutionState.READY);

    expect(execution).toEqual({
      state: WorkflowExecutionState.READY,
      operatorStates: {},
      consoleMessages: {},
      consoleErrors: {},
      fatalErrors: [],
    });
  });

  test("knows of an execution in the unit's queue, and nothing of the one before it", async () => {
    unit.replay = [
      stateEvent("Failed"),
      errorEvent(fatalError("earlier")),
      statisticsEvent({ op: "Failed" }),
      consoleEvent("op", consoleMessage("ERROR", "earlier")),
      queuedEvent(2),
    ];

    expect((await open()).getExecutionState()).toEqual({
      state: WorkflowExecutionState.QUEUED,
      operatorStates: {},
      consoleMessages: {},
      consoleErrors: {},
      fatalErrors: [],
    });
  });

  test("does not give the execution again when it moves up the unit's queue", async () => {
    const opened = await open();
    const states = lastValueFrom(opened.getExecutionStateStream().pipe(toArray(), timeout(1000)));

    unit.send(queuedEvent(2));
    unit.send(queuedEvent(1));
    unit.send(stateEvent("Initializing"));
    await executionWhen(opened, execution => execution.state === WorkflowExecutionState.READY);
    opened.close();

    expect((await states).map(execution => execution.state)).toEqual([
      WorkflowExecutionState.UNINITIALIZED,
      WorkflowExecutionState.QUEUED,
      WorkflowExecutionState.READY,
    ]);
  });

  test("forgets what comes between the two reports of a start: it is still about the execution before", async () => {
    unit.replay = [stateEvent("Running")];
    const opened = await open();

    unit.send(stateEvent("Initializing"));
    // The unit tears the execution before down only now.
    unit.send(consoleEvent("op", consoleMessage("ERROR", "of the execution before")));
    unit.send(statisticsEvent({ op: "Running" }));
    unit.send(stateEvent("Initializing"));
    unit.send(stateEvent("Running"));
    const execution = await executionWhen(opened, execution => execution.state === WorkflowExecutionState.RUNNING);

    expect(execution).toEqual({
      state: WorkflowExecutionState.RUNNING,
      operatorStates: {},
      consoleMessages: {},
      consoleErrors: {},
      fatalErrors: [],
    });
  });
});

describe("WorkflowWebsocket - the execution it asked for", () => {
  test("knows the execution's id from the unit's answer to the request", async () => {
    unit.replay = [stateEvent("Running")];
    unit.executionId = 41;
    const opened = await open();
    expect(opened.getExecutionState().executionId).toBeUndefined();

    unit.startExecution();
    unit.send(stateEvent("Running"));
    const execution = await executionWhen(opened, execution => execution.executionId !== undefined);

    expect(execution.executionId).toBe(41);
  });

  test("ends once another execution has started, and keeps what it knew of its own", async () => {
    const opened = await open();
    const executions = lastValueFrom(opened.getExecutionStateStream()).catch(error => error);
    const events = lastValueFrom(opened.getEventStream()).catch(error => error);
    unit.startExecution();
    unit.send(stateEvent("Completed"));
    await executionWhen(opened, execution => isTerminalState(execution.state));
    expect(() => opened.throwIfReplaced()).not.toThrow();

    unit.send(stateEvent("Initializing"));
    unit.send(stateEvent("Running"));

    expect(await executions).toBeInstanceOf(ExecutionReplacedError);
    expect(await events).toBeInstanceOf(ExecutionReplacedError);
    expect(() => opened.throwIfReplaced()).toThrow(ExecutionReplacedError);
    expect(opened.getExecutionState().state).toBe(WorkflowExecutionState.COMPLETED);
    // A request to kill names no execution, so it would reach the other one.
    expect(() => opened.send({ type: "WorkflowKillRequest" })).toThrow(WorkflowWebsocketError);
  });

  test("notices another execution also when its own has not reported a state since its start", async () => {
    const opened = await open();
    const executions = lastValueFrom(opened.getExecutionStateStream()).catch(error => error);

    unit.startExecution();
    unit.send(stateEvent("Initializing"));

    expect(await executions).toBeInstanceOf(ExecutionReplacedError);
  });

  test("keeps what it knows of its own execution while another one is in the unit's queue", async () => {
    const opened = await open();

    unit.startExecution();
    unit.send(stateEvent("Completed"));
    unit.send(queuedEvent(1));
    unit.send(consoleEvent("op", consoleMessage("PRINT", "last")));
    const execution = await executionWhen(opened, execution => execution.consoleMessages.op !== undefined);

    expect(execution.state).toBe(WorkflowExecutionState.COMPLETED);
    expect(() => opened.throwIfReplaced()).not.toThrow();
  });

  test("keeps the state its own execution ended with, whatever other clients do next", async () => {
    const opened = await open();

    unit.startExecution();
    unit.send(stateEvent("Completed"));
    // One client's execution is stopped in the unit's queue. A pause and a resume come too late.
    unit.send(stateEvent("Killed"));
    unit.send(stateEvent("Pausing"));
    unit.send(stateEvent("Resuming"));
    unit.send(consoleEvent("op", consoleMessage("PRINT", "last")));
    const execution = await executionWhen(opened, execution => execution.consoleMessages.op !== undefined);

    expect(execution.state).toBe(WorkflowExecutionState.COMPLETED);
  });
});

describe("WorkflowWebsocket - requests", () => {
  test("sends a request as the JSON the unit reads", async () => {
    const opened = await open();

    const executeRequest: TexeraWebsocketRequest = {
      type: "WorkflowExecuteRequest",
      executionName: "an execution",
      engineVersion: "1.0",
      logicalPlan: { operators: [{ operatorID: "op", operatorType: "Limit" }], links: [], opsToViewResult: ["op"] },
      workflowSettings: { dataTransferBatchSize: 400 },
      emailNotificationEnabled: false,
      computingUnitId: 7,
    };

    opened.send(executeRequest);
    opened.send({ type: "WorkflowKillRequest" });
    unit.onKill = () => unit.send(stateEvent("Killed"));
    await executionWhen(opened, execution => isTerminalState(execution.state));

    expect(unit.requests).toEqual([executeRequest, { type: "WorkflowKillRequest" }]);
  });

  test("refuses to send on a connection that is closed", async () => {
    const opened = await open();
    opened.close();

    expect(() => opened.send({ type: "WorkflowKillRequest" })).toThrow(
      new WorkflowWebsocketError("The connection to the computing unit is not open")
    );
  });

  test("sends a heartbeat every ten seconds while it is open, and none after", async () => {
    const setIntervalSpy = spyOn(globalThis, "setInterval");
    try {
      const opened = await open();
      const heartbeat = setIntervalSpy.mock.calls.find(([, intervalMs]) => intervalMs === 10_000)?.[0] as () => void;
      expect(heartbeat).toBeDefined();

      heartbeat();
      heartbeat();
      unit.onKill = () => unit.send(stateEvent("Killed"));
      opened.send({ type: "WorkflowKillRequest" });
      await executionWhen(opened, execution => isTerminalState(execution.state));
      expect(unit.heartbeatCount).toBe(2);

      opened.close();
      expect(() => heartbeat()).not.toThrow();
      await sleep(50);
      expect(unit.heartbeatCount).toBe(2);
    } finally {
      setIntervalSpy.mockRestore();
    }
  });
});

describe("WorkflowWebsocket - the end of a connection", () => {
  test("ends both streams without an error when it is closed from this side", async () => {
    const opened = await open();
    const events = lastValueFrom(opened.getEventStream().pipe(toArray()));
    const executions = lastValueFrom(opened.getExecutionStateStream().pipe(toArray()));

    opened.close();

    expect(await events).toEqual([]);
    expect(await executions).toHaveLength(1);
    await sleep(50);
    expect(unit.connectionCount).toBe(0);
  });

  test("fails both streams when the unit closes the connection", async () => {
    const opened = await open();
    const events = lastValueFrom(opened.getEventStream()).catch(error => error);
    const executions = lastValueFrom(opened.getExecutionStateStream()).catch(error => error);

    unit.closeConnections();

    expect(await events).toEqual(new WorkflowWebsocketError("The computing unit closed the connection"));
    expect(await executions).toEqual(new WorkflowWebsocketError("The computing unit closed the connection"));
  });

  test("tells the reason the unit closes the connection with", async () => {
    const opened = await open();
    const events = lastValueFrom(opened.getEventStream()).catch(error => error);

    unit.closeConnections(1009, "Text message size [1048577] exceeds maximum size [1048576]");

    expect((await events).message).toBe(
      "The computing unit closed the connection: Text message size [1048577] exceeds maximum size [1048576]"
    );
  });

  test("fails both streams, and closes the connection, on an event it cannot read", async () => {
    const opened = await open();
    const events = lastValueFrom(opened.getEventStream()).catch(error => error);

    unit.send({ type: "WorkflowStateEvent", state: 5 });
    await sleep(50);

    expect(await events).toEqual(
      new WorkflowWebsocketError(
        "The computing unit sent an event that cannot be read (state: Expected string, received number)"
      )
    );
    expect(unit.connectionCount).toBe(0);
  });

  test("still knows the execution as last reported once the connection is lost", async () => {
    unit.replay = [stateEvent("Running"), statisticsEvent({ op: "Running" })];
    const opened = await open();
    const lost = lastValueFrom(opened.getExecutionStateStream()).catch(error => error);

    unit.closeConnections();
    await lost;

    expect(opened.getExecutionState().state).toBe(WorkflowExecutionState.RUNNING);
    expect(opened.getExecutionState().operatorStates).toEqual({ op: OperatorState.RUNNING });
  });
});
