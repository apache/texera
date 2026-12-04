# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Run the workflow over the websocket and check its result."""

import json
import time
import uuid
from urllib.parse import quote, urlencode

import websocket

from .common import (
    BASE_URL,
    RUN_ID,
    STEP_TIMEOUT_S,
    IntegrationTestFailure,
    check,
    info,
    step,
    wait_until,
)
from .workflow import EXPECTED_ROWS, logical_plan


def websocket_url(wid, uid, cuid, token):
    ws_base = BASE_URL.replace("https://", "wss://").replace("http://", "ws://")
    query = urlencode(
        {"wid": wid, "uid": uid, "cuid": cuid, "access-token": token}, quote_via=quote
    )
    return f"{ws_base}/wsapi/workflow-websocket?{query}"


def open_websocket(url):
    # The gateway answers 5xx while the unit's websocket endpoint is still coming up.
    def attempt():
        try:
            return websocket.create_connection(url, timeout=30)
        except (websocket.WebSocketException, OSError) as e:
            raise IntegrationTestFailure(f"websocket connect failed: {e}") from e

    return wait_until("the computing unit's websocket", attempt)


def receive(ws, deadline):
    while time.monotonic() < deadline:
        try:
            frame = ws.recv()
        except websocket.WebSocketTimeoutException:
            ws.send(json.dumps({"type": "HeartBeatRequest"}))
            continue
        except (websocket.WebSocketConnectionClosedException, OSError) as e:
            raise IntegrationTestFailure(f"websocket closed: {e}") from e
        if not frame:
            continue
        return json.loads(frame)
    raise IntegrationTestFailure("timed out waiting for a websocket event")


def execute_workflow(ws, content, cuid, warehouse_id):
    step("Execute the workflow over the websocket")
    request = {
        "type": "WorkflowExecuteRequest",
        "executionName": f"ci-execution-{RUN_ID}",
        "engineVersion": "ci",
        "logicalPlan": logical_plan(content),
        "replayFromExecution": None,
        "workflowSettings": content["settings"],
        "emailNotificationEnabled": False,
        "computingUnitId": cuid,
    }
    if warehouse_id is not None:
        request["warehouseId"] = warehouse_id
    ws.send(json.dumps(request))

    # The state events can skip Running on a fast run; verify_rows checks the result.
    deadline = time.monotonic() + STEP_TIMEOUT_S
    while True:
        event = receive(ws, deadline)
        kind = event.get("type")
        if kind == "WorkflowStateEvent":
            state = event["state"]
            info(f"state -> {state}")
            if state == "Completed":
                return
            if state in ("Failed", "Killed", "Terminated"):
                raise IntegrationTestFailure(f"execution ended in state {state}")
        elif kind == "WorkflowErrorEvent":
            raise IntegrationTestFailure(
                f"execution error: {json.dumps(event['fatalErrors'])[:4000]}"
            )
        elif kind == "ConsoleUpdateEvent":
            for message in event.get("messages", []):
                info(
                    f"console[{event.get('operatorId')}]: {message.get('title', '')}".rstrip()
                )


def fetch_result(ws, operator_id):
    step("Read the result page")
    request_id = str(uuid.uuid4())
    ws.send(
        json.dumps(
            {
                "type": "ResultPaginationRequest",
                "requestID": request_id,
                "operatorID": operator_id,
                "pageIndex": 1,
                "pageSize": 100,
            }
        )
    )
    deadline = time.monotonic() + 120
    while True:
        event = receive(ws, deadline)
        if (
            event.get("type") == "PaginatedResultEvent"
            and event.get("requestID") == request_id
        ):
            return event["table"]
        if event.get("type") == "WorkflowErrorEvent":
            raise IntegrationTestFailure(
                f"pagination error: {json.dumps(event)[:4000]}"
            )


def verify_rows(rows):
    info(f"received {len(rows)} row(s): {json.dumps(rows)}")
    actual = sorted(
        ({key: row.get(key) for key in EXPECTED_ROWS[0]} for row in rows),
        key=lambda row: row["name"],
    )
    normalized = [{key: str(value) for key, value in row.items()} for row in actual]
    expected = [
        {key: str(value) for key, value in row.items()} for row in EXPECTED_ROWS
    ]
    check(
        normalized == expected,
        f"result mismatch:\n  expected {expected}\n  actual   {normalized}",
    )
    info("result matches")
