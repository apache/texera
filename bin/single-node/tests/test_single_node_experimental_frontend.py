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

"""Checks single-node's wiring of the experimental React frontend at /experimental."""
import re
from pathlib import Path

import yaml

SINGLE_NODE_DIR = Path(__file__).resolve().parent.parent
FLAG = "WEB_SERVER_EXPERIMENTAL_FRONTEND_ENABLED"


def read(name: str) -> str:
    return (SINGLE_NODE_DIR / name).read_text(encoding="utf-8")


def test_flag_is_off_once_in_env():
    assert [line for line in read(".env").splitlines() if line.startswith(f"{FLAG}=")] == [f"{FLAG}=false"]


def test_dashboard_service_reads_env():
    compose = yaml.safe_load(read("docker-compose.yml"))
    assert ".env" in compose["services"]["dashboard-service"]["env_file"]


def test_nginx_sends_experimental_to_the_dashboard():
    conf = read("nginx.conf")
    assert "experimental" not in conf
    # A regex location would be checked ahead of the / prefix.
    assert not re.search(r"location\s+~", conf)
    assert re.search(r"location / \{\s+proxy_pass http://dashboard-service:8080;", conf)
