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

"""Create a Kubernetes computing unit and terminate it."""

from .common import RUN_ID, info, step, wait_until


def create_computing_unit(client):
    step("Create a Kubernetes computing unit")
    limits = client.json("GET", "/api/computing-unit/limits")
    info(f"limit options: {limits}")
    memory = limits["memoryLimitOptions"][0]
    created = client.json(
        "POST",
        "/api/computing-unit/create",
        json={
            "name": f"ci-cu-{RUN_ID}",
            "unitType": "kubernetes",
            "cpuLimit": limits["cpuLimitOptions"][0],
            "memoryLimit": memory,
            "gpuLimit": limits["gpuLimitOptions"][0],
            "jvmMemorySize": "1G",
            "shmSize": "64Mi",
        },
    )
    cuid = created["computingUnit"]["cuid"]
    info(f"computing unit cuid={cuid}, status={created['status']}")

    def running():
        unit = client.json("GET", f"/api/computing-unit/{cuid}")
        info(f"cuid={cuid} status={unit['status']} reason={unit.get('statusReason')}")
        return unit["status"] == "Running"

    wait_until(f"computing unit {cuid} to run", running, interval_s=10)
    return cuid


def terminate_computing_unit(client, cuid):
    step(f"Terminate computing unit {cuid}")
    client.call("DELETE", f"/api/computing-unit/{cuid}/terminate", expected=(200, 204))
