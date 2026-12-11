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

"""Settings and helpers every step shares."""

import base64
import json
import os
import time
import uuid

import requests

BASE_URL = os.environ.get("TEXERA_URL", "http://localhost:8080").rstrip("/")
USERNAME = os.environ.get("TEXERA_USERNAME", "texera")
PASSWORD = os.environ.get("TEXERA_PASSWORD", "texera")
STEP_TIMEOUT_S = int(os.environ.get("TEXERA_STEP_TIMEOUT_S", "900"))
RUN_ID = uuid.uuid4().hex[:8]


class IntegrationTestFailure(Exception):
    pass


def step(title):
    print(f"\n=== {title}", flush=True)


def info(message):
    print(f"    {message}", flush=True)


def check(condition, message):
    if not condition:
        raise IntegrationTestFailure(message)


def jwt_claims(token):
    payload = token.split(".")[1]
    payload += "=" * (-len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(payload))


def find_key(obj, key):
    """Depth-first search for `key`, so the test does not pin response nesting."""
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for value in obj.values():
            found = find_key(value, key)
            if found is not None:
                return found
    elif isinstance(obj, list):
        for value in obj:
            found = find_key(value, key)
            if found is not None:
                return found
    return None


class Client:
    def __init__(self):
        self.session = requests.Session()
        self.token = None

    def call(self, method, path, expected=(200,), **kwargs):
        headers = kwargs.pop("headers", {})
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        response = self.session.request(
            method, f"{BASE_URL}{path}", headers=headers, timeout=60, **kwargs
        )
        if response.status_code not in expected:
            raise IntegrationTestFailure(
                f"{method} {path} -> HTTP {response.status_code}: {response.text[:2000]}"
            )
        return response

    def json(self, method, path, **kwargs):
        return self.call(method, path, **kwargs).json()


def wait_until(description, probe, interval_s=5):
    deadline = time.monotonic() + STEP_TIMEOUT_S
    last = None
    while time.monotonic() < deadline:
        try:
            result = probe()
            if result:
                return result
            last = "not ready"
        except (requests.RequestException, IntegrationTestFailure) as e:
            last = e
        time.sleep(interval_s)
    raise IntegrationTestFailure(f"timed out waiting for {description}: {last}")
