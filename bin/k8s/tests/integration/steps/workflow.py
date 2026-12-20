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

"""The test workflow (CSV scan, filter, Python UDF) and its logical plan."""

import json
import uuid

from .common import RUN_ID, check, find_key, info, step

# Filter keeps age > 30; the Python UDF appends name_upper.
EXPECTED_ROWS = [
    {"name": "alice", "age": 34, "city": "Irvine", "name_upper": "ALICE"},
    {"name": "carol", "age": 45, "city": "Austin", "name_upper": "CAROL"},
    {"name": "dave", "age": 31, "city": "Boston", "name_upper": "DAVE"},
]


UDF_CODE = """from pytexera import *

class ProcessTupleOperator(UDFOperatorV2):
    @overrides
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        tuple_["name_upper"] = tuple_["name"].upper()
        yield tuple_
"""
SCAN_ID = f"CSVFileScan-operator-{uuid.uuid4()}"
FILTER_ID = f"Filter-operator-{uuid.uuid4()}"
UDF_ID = f"PythonUDFV2-operator-{uuid.uuid4()}"


def port(port_id, display_name="", dependencies=None):
    descriptor = {
        "portID": port_id,
        "displayName": display_name,
        "allowMultiInputs": False,
        "isDynamicPort": False,
    }
    if dependencies is not None:
        descriptor["dependencies"] = dependencies
    return descriptor


def operator(operator_id, operator_type, properties, inputs, view_result=False):
    return {
        "operatorID": operator_id,
        "operatorType": operator_type,
        "operatorVersion": "N/A",
        "operatorProperties": properties,
        "inputPorts": [port(p, dependencies=[]) for p in inputs],
        "outputPorts": [port("output-0")],
        "showAdvanced": False,
        "isDisabled": False,
        "customDisplayName": operator_type,
        "dynamicInputPorts": False,
        "dynamicOutputPorts": False,
        "viewResult": view_result,
    }


def link(source_id, target_id):
    return {
        "linkID": f"link-{uuid.uuid4()}",
        "source": {"operatorID": source_id, "portID": "output-0"},
        "target": {"operatorID": target_id, "portID": "input-0"},
    }


def workflow_content(file_path):
    operators = [
        operator(
            SCAN_ID,
            "CSVFileScan",
            {
                "fileEncoding": "UTF_8",
                "customDelimiter": ",",
                "hasHeader": True,
                "fileName": file_path,
            },
            inputs=[],
        ),
        operator(
            FILTER_ID,
            "Filter",
            {"predicates": [{"attribute": "age", "condition": ">", "value": "30"}]},
            inputs=["input-0"],
        ),
        operator(
            UDF_ID,
            "PythonUDFV2",
            {
                "code": UDF_CODE,
                "workers": 1,
                "retainInputColumns": True,
                "defaultEnv": True,
                "outputColumns": [
                    {"attributeName": "name_upper", "attributeType": "string"}
                ],
            },
            inputs=["input-0"],
            view_result=True,
        ),
    ]
    return {
        "operators": operators,
        "operatorPositions": {
            op["operatorID"]: {"x": 200 * i, "y": 100} for i, op in enumerate(operators)
        },
        "links": [link(SCAN_ID, FILTER_ID), link(FILTER_ID, UDF_ID)],
        "commentBoxes": [],
        "settings": {"dataTransferBatchSize": 400},
    }


def create_workflow(client, file_path):
    step("Create and read back the workflow")
    name = f"ci-workflow-{RUN_ID}"
    created = client.json(
        "POST",
        "/api/workflow/create",
        json={"name": name, "content": json.dumps(workflow_content(file_path))},
    )
    wid = find_key(created, "wid")
    check(wid is not None, f"workflow create returned no wid: {created}")
    info(f"workflow wid={wid}")

    stored = client.json("GET", f"/api/workflow/{wid}")
    content = stored["content"]
    content = json.loads(content) if isinstance(content, str) else content
    stored_ids = sorted(op["operatorID"] for op in content["operators"])
    check(
        stored_ids == sorted([SCAN_ID, FILTER_ID, UDF_ID]),
        f"stored workflow operators differ: {stored_ids}",
    )
    return wid, content


def logical_plan(content):
    """Mirrors ExecuteWorkflowService.getLogicalPlanRequest in the frontend."""
    operators = {op["operatorID"]: op for op in content["operators"]}

    def ordinal(ports, port_id):
        return next(i for i, p in enumerate(ports) if p["portID"] == port_id)

    return {
        "operators": [
            {
                **op["operatorProperties"],
                "operatorID": op["operatorID"],
                "operatorType": op["operatorType"],
                "inputPorts": op["inputPorts"],
                "outputPorts": op["outputPorts"],
            }
            for op in content["operators"]
        ],
        "links": [
            {
                "fromOpId": edge["source"]["operatorID"],
                "fromPortId": {
                    "id": ordinal(
                        operators[edge["source"]["operatorID"]]["outputPorts"],
                        edge["source"]["portID"],
                    ),
                    "internal": False,
                },
                "toOpId": edge["target"]["operatorID"],
                "toPortId": {
                    "id": ordinal(
                        operators[edge["target"]["operatorID"]]["inputPorts"],
                        edge["target"]["portID"],
                    ),
                    "internal": False,
                },
            }
            for edge in content["links"]
        ],
        "opsToViewResult": [
            op["operatorID"] for op in content["operators"] if op.get("viewResult")
        ],
        "opsToReuseResult": [],
    }
