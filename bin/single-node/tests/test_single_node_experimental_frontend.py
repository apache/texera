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

"""Checks that single-node wires the experimental React frontend to dashboard-service.

The flag must be off in .env and reach dashboard-service, and nginx must send every
/experimental request to dashboard-service:8080. Reads the files as text, so it
needs no docker.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

SINGLE_NODE_DIR = Path(__file__).resolve().parent.parent
FLAG = "WEB_SERVER_EXPERIMENTAL_FRONTEND_ENABLED"
DASHBOARD = "http://dashboard-service:8080"
EXPERIMENTAL_PATHS = [
    "/experimental",
    "/experimental/",
    "/experimental/workflows/42",
    "/experimental/assets/index-BxK3a9Zq.js",
]

LOCATION = re.compile(r"location\s+(?:(=|\^~|~\*|~)\s+)?(\S+)\s*\{([^{}]*)\}")
PROXY_PASS = re.compile(r"proxy_pass\s+([^;]+);")


def env_values(text: str, name: str) -> list[str]:
    values = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key.strip() == name:
            values.append(value.strip())
    return values


def locations(conf: str) -> list[tuple[str, str, str | None]]:
    """(modifier, pattern, proxy_pass) for every location block."""
    found = []
    for modifier, pattern, body in LOCATION.findall(conf):
        proxy = PROXY_PASS.search(body)
        found.append((modifier, pattern, proxy.group(1).strip() if proxy else None))
    return found


def choose(conf: str, path: str) -> tuple[str, str, str | None] | None:
    """The location nginx picks for a path: an exact match, else the longest prefix
    unless a regex matches first (^~ prefixes skip the regex step)."""
    blocks = locations(conf)
    for block in blocks:
        if block[0] == "=" and block[1] == path:
            return block
    prefixes = [b for b in blocks if b[0] in ("", "^~") and path.startswith(b[1])]
    longest = max(prefixes, key=lambda b: len(b[1]), default=None)
    if longest is not None and longest[0] == "^~":
        return longest
    for block in blocks:
        if block[0] in ("~", "~*"):
            flags = re.IGNORECASE if block[0] == "~*" else 0
            if re.search(block[1], path, flags):
                return block
    return longest


# --- the deployment --------------------------------------------------------


def read(name: str) -> str:
    return (SINGLE_NODE_DIR / name).read_text(encoding="utf-8")


def test_flag_is_off_once_in_env():
    assert env_values(read(".env"), FLAG) == ["false"]


def test_dashboard_service_reads_env():
    compose = yaml.safe_load(read("docker-compose.yml"))
    assert ".env" in compose["services"]["dashboard-service"]["env_file"]


@pytest.mark.parametrize("path", EXPERIMENTAL_PATHS)
def test_nginx_sends_experimental_to_dashboard(path):
    assert choose(read("nginx.conf"), path) == ("", "/", DASHBOARD)


def test_nginx_still_routes_api_elsewhere():
    # Guards the parser: a config read as nothing but the fallback would pass the check above.
    assert choose(read("nginx.conf"), "/api/dataset/1") == ("", "/api/dataset", "http://file-service:9092")


# --- the helpers on inputs the deployment does not have -----------------------


BASE = "location / { proxy_pass http://dashboard-service:8080; }\n"


@pytest.mark.parametrize(
    "extra, expected",
    [
        ("location /experimental { proxy_pass http://other:1; }", ("", "/experimental", "http://other:1")),
        ("location = /experimental/assets/index-BxK3a9Zq.js { proxy_pass http://other:1; }",
         ("=", "/experimental/assets/index-BxK3a9Zq.js", "http://other:1")),
        ("location ~ \\.js$ { proxy_pass http://other:1; }", ("~", "\\.js$", "http://other:1")),
        ("location ~* \\.JS$ { proxy_pass http://other:1; }", ("~*", "\\.JS$", "http://other:1")),
        ("location /experimental/assets/ { root /srv; }", ("", "/experimental/assets/", None)),
    ],
)
def test_a_location_that_takes_experimental_elsewhere_is_found(extra, expected):
    assert choose(BASE + extra, "/experimental/assets/index-BxK3a9Zq.js") == expected


def test_a_caret_tilde_prefix_beats_a_regex():
    conf = BASE + "location ^~ /experimental/ { proxy_pass http://a:1; }\nlocation ~ \\.js$ { proxy_pass http://b:1; }"
    assert choose(conf, "/experimental/x.js") == ("^~", "/experimental/", "http://a:1")


def test_an_exact_location_only_matches_its_own_path():
    conf = BASE + "location = /experimental { proxy_pass http://other:1; }"
    assert choose(conf, "/experimental/") == ("", "/", DASHBOARD)


def test_a_regex_that_does_not_match_leaves_the_prefix():
    conf = BASE + "location ~ \\.css$ { proxy_pass http://other:1; }"
    assert choose(conf, "/experimental/x.js") == ("", "/", DASHBOARD)


def test_no_location_matches():
    assert choose("location /api/ { proxy_pass http://x:1; }", "/experimental") is None


@pytest.mark.parametrize(
    "text, expected",
    [
        (f"{FLAG}=false\n", ["false"]),
        (f"{FLAG}=false\n{FLAG}=true\n", ["false", "true"]),
        (f"# {FLAG}=true\n{FLAG} = false\n", ["false"]),
        ("OTHER=1\n\nnot a pair\n", []),
        ("", []),
    ],
)
def test_env_values_reports_every_entry(text, expected):
    assert env_values(text, FLAG) == expected
