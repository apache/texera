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

"""Checks the chart's wiring of the experimental React frontend at /experimental."""
import re
from pathlib import Path

import pytest
import yaml

CHART_DIR = Path(__file__).resolve().parent.parent
FLAG = "WEB_SERVER_EXPERIMENTAL_FRONTEND_ENABLED"


def read(path: str) -> str:
    return (CHART_DIR / path).read_text(encoding="utf-8")


@pytest.mark.parametrize("values_file, expected", [("values.yaml", "false"), ("values-development.yaml", "true")])
def test_flag_is_set_once(values_file, expected):
    env = yaml.safe_load(read(values_file))["texeraEnvVars"]
    assert [entry["value"] for entry in env if entry["name"] == FLAG] == [expected]


def test_webserver_receives_texera_env_vars():
    assert "range .Values.texeraEnvVars" in read("templates/base/webserver/webserver-deployment.yaml")


def test_gateway_sends_experimental_to_the_webserver():
    routes = read("templates/base/gateway/gateway-routes.yaml")
    assert "experimental" not in routes
    # Regex rules are checked ahead of the prefixes, so none may reach outside /api/.
    assert all(rule.startswith("^/api/") for rule in re.findall(r'type: RegularExpression\s+value: "([^"]*)"', routes))
    assert re.search(r"value: /\s+backendRefs:\s+- name: webserver-svc\s+port: 8080", routes)
