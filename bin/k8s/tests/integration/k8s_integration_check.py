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

"""
End-to-end check of a Texera deployment, driven the way the browser drives it:
every call goes through the Envoy gateway.

  login -> (warehouse) -> dataset + upload + version -> workflow create/read
        -> computing unit -> websocket execute -> paginated result -> verify

Configured by environment variables:
  TEXERA_URL               gateway base URL (default http://localhost:8080)
  TEXERA_USERNAME          (default texera)
  TEXERA_PASSWORD          (default texera)
  TEXERA_STEP_TIMEOUT_S    upper bound for each waiting step (default 900)
"""

import sys
import time

from steps.common import Client, IntegrationTestFailure
from steps.computing_unit import create_computing_unit, terminate_computing_unit
from steps.dataset import CSV_NAME, DATASET_NAME, upload_dataset
from steps.execution import (
    execute_workflow,
    fetch_result,
    open_websocket,
    verify_rows,
    websocket_url,
)
from steps.login import login
from steps.warehouse import prepare_warehouse
from steps.workflow import UDF_ID, create_workflow


def main():
    started = time.monotonic()
    client = Client()
    claims = login(client)
    warehouse_id = prepare_warehouse(client)
    _, version_name = upload_dataset(client, claims["email"])
    file_path = f"/dataset/{claims['email']}/{DATASET_NAME}/{version_name}/{CSV_NAME}"
    wid, content = create_workflow(client, file_path)
    cuid = create_computing_unit(client)
    ws = open_websocket(websocket_url(wid, claims["userId"], cuid, client.token))
    try:
        execute_workflow(ws, content, cuid, warehouse_id)
        verify_rows(fetch_result(ws, UDF_ID))
    finally:
        ws.close()
    terminate_computing_unit(client, cuid)
    print(f"\nPASS in {time.monotonic() - started:.0f}s", flush=True)


if __name__ == "__main__":
    try:
        main()
    except IntegrationTestFailure as failure:
        print(f"\nFAIL: {failure}", file=sys.stderr, flush=True)
        sys.exit(1)
