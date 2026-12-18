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

"""Create a dataset, upload a CSV into it and cut a version."""

from urllib.parse import urlencode

from .common import RUN_ID, check, find_key, info, step

DATASET_NAME = f"ci-people-{RUN_ID}"
CSV_NAME = "people.csv"
CSV_CONTENT = (
    "name,age,city\n"
    "alice,34,Irvine\n"
    "bob,27,Seattle\n"
    "carol,45,Austin\n"
    "dave,31,Boston\n"
    "erin,19,Denver\n"
)


def upload_dataset(client, owner_email):
    step(f"Create dataset '{DATASET_NAME}' and upload {CSV_NAME}")
    created = client.json(
        "POST",
        "/api/dataset/create",
        json={
            "datasetName": DATASET_NAME,
            "datasetDescription": "k3d integration test",
            "isDatasetPublic": False,
        },
    )
    did = find_key(created, "did")
    check(did is not None, f"dataset create returned no did: {created}")
    info(f"dataset did={did}")

    payload = CSV_CONTENT.encode()
    common = {
        "ownerEmail": owner_email,
        "datasetName": DATASET_NAME,
        "filePath": CSV_NAME,
    }
    init = client.json(
        "POST",
        "/api/dataset/multipart-upload?"
        + urlencode(
            {
                **common,
                "type": "init",
                "fileSizeBytes": len(payload),
                "partSizeBytes": len(payload),
            }
        ),
    )
    check("missingParts" in init, f"multipart init returned no missingParts: {init}")
    client.call(
        "POST",
        "/api/dataset/multipart-upload/part?" + urlencode({**common, "partNumber": 1}),
        data=payload,
        headers={"Content-Type": "application/octet-stream"},
    )
    client.call(
        "POST",
        "/api/dataset/multipart-upload?" + urlencode({**common, "type": "finish"}),
    )

    version = client.json(
        "POST",
        f"/api/dataset/{did}/version/create",
        data="",
        headers={"Content-Type": "text/plain"},
    )
    version_name = find_key(version, "name")
    check(version_name, f"version create returned no version name: {version}")
    info(f"created version '{version_name}'")

    listing = client.json("GET", "/api/dataset/list")
    check(
        any(find_key(entry, "name") == DATASET_NAME for entry in listing),
        f"dataset '{DATASET_NAME}' missing from /api/dataset/list",
    )
    return did, version_name
