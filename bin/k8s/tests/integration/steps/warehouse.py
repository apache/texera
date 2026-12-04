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

"""The per-user execution warehouse, when the deployment enables it."""

from .common import RUN_ID, info, step


def prepare_warehouse(client):
    step("Resolve the execution warehouse")
    response = client.call("GET", "/api/warehouse/status", expected=(200, 404))
    if response.status_code == 404 or not response.json().get("enabled"):
        info("per-user warehouses are off; executions use the shared default")
        return None
    created = client.json("POST", "/api/warehouse", json={"name": f"ci-{RUN_ID}"})
    info(
        f"created warehouse whid={created['whid']} ({created['lakekeeperWarehouseName']})"
    )
    return created["whid"]
