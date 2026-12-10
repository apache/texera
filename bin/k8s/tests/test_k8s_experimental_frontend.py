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

"""Checks that the chart wires the experimental React frontend to the webserver.

The flag must reach the webserver pod, and every gateway route that can answer an
/experimental request on the main hostname must send it to webserver-svc:8080.
Reads the templates as text, so it needs no helm and no cluster.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

CHART_DIR = Path(__file__).resolve().parent.parent
FLAG = "WEB_SERVER_EXPERIMENTAL_FRONTEND_ENABLED"
WEBSERVER = ("webserver-svc", 8080)
MAIN_HOSTNAME = ".Values.gatewayConfig.hostname"
EXPERIMENTAL_PATHS = [
    "/experimental",
    "/experimental/",
    "/experimental/workflows/42",
    "/experimental/assets/index-BxK3a9Zq.js",
]

TEMPLATE_COMMENT = re.compile(r"\{\{-?\s*/\*.*?\*/\s*-?\}\}", re.DOTALL)
TEMPLATE_ACTION = re.compile(r"\{\{-?\s*(.*?)\s*-?\}\}")
PLACEHOLDER = re.compile(r"TPL_(\d+)")


def env_values(values_doc: dict, name: str) -> list:
    return [env.get("value") for env in values_doc.get("texeraEnvVars") or [] if env.get("name") == name]


def load_template(text: str) -> tuple[list[dict], list[str]]:
    """Parse a template as YAML, keeping every if-branch and swapping each action
    for a TPL_<n> placeholder that indexes the returned expression list."""
    expressions: list[str] = []

    def placeholder(match: re.Match) -> str:
        expressions.append(match.group(1))
        return f"TPL_{len(expressions) - 1}"

    lines = []
    for line in TEMPLATE_COMMENT.sub("", text).splitlines():
        # A line holding only actions is control flow (if / end / assignment).
        if line.strip() and not TEMPLATE_ACTION.sub("", line).strip():
            continue
        lines.append(TEMPLATE_ACTION.sub(placeholder, line))
    docs = [doc for doc in yaml.safe_load_all("\n".join(lines)) if doc]
    return docs, expressions


def resolve(value, expressions: list[str], known: dict[str, str]):
    """Replace placeholders in a scalar with known values; fail on any other."""
    if not isinstance(value, str):
        return value

    def substitute(match: re.Match) -> str:
        expression = expressions[int(match.group(1))]
        if expression not in known:
            raise ValueError(f"cannot resolve template expression in a route path: {expression}")
        return known[expression]

    return PLACEHOLDER.sub(substitute, value)


def serves_main_host(route: dict, expressions: list[str]) -> bool:
    hostnames = route.get("spec", {}).get("hostnames")
    if not hostnames:
        return True
    return any(
        expressions[int(m.group(1))] == MAIN_HOSTNAME
        for host in hostnames
        for m in PLACEHOLDER.finditer(str(host))
    )


def path_matches(match_type: str, value: str, path: str) -> bool:
    if match_type == "Exact":
        return path == value
    if match_type == "PathPrefix":
        # Gateway API prefixes match whole path segments.
        prefix = value.rstrip("/")
        return prefix == "" or path == prefix or path.startswith(prefix + "/")
    if match_type == "RegularExpression":
        return re.fullmatch(value, path) is not None
    raise ValueError(f"unknown path match type: {match_type}")


def backends_for(path: str, docs: list[dict], expressions: list[str], known: dict[str, str]) -> list:
    """Backends of every main-host rule that matches the path, one list per rule."""
    found = []
    for route in docs:
        if route.get("kind") != "HTTPRoute" or not serves_main_host(route, expressions):
            continue
        for rule in route["spec"].get("rules", []):
            for match in rule.get("matches", []):
                spec = match.get("path", {})
                value = resolve(spec.get("value", "/"), expressions, known)
                if path_matches(spec.get("type", "PathPrefix"), value, path):
                    found.append([(ref.get("name"), ref.get("port")) for ref in rule.get("backendRefs", [])])
                    break
    return found


# --- the chart -------------------------------------------------------------


def chart_values(name: str) -> dict:
    return yaml.safe_load((CHART_DIR / name).read_text(encoding="utf-8"))


def known_expressions() -> dict[str, str]:
    base_path = chart_values("values.yaml")["jupyterPool"]["basePath"]
    return {'include "texera.jupyter.basePath" .': "/" + base_path.strip("/")}


@pytest.mark.parametrize(
    "values_file, expected",
    [("values.yaml", "false"), ("values-development.yaml", "true")],
)
def test_flag_is_set_once(values_file, expected):
    assert env_values(chart_values(values_file), FLAG) == [expected]


def test_webserver_receives_texera_env_vars():
    template = (CHART_DIR / "templates/base/webserver/webserver-deployment.yaml").read_text(encoding="utf-8")
    assert "range .Values.texeraEnvVars" in template


@pytest.mark.parametrize("path", EXPERIMENTAL_PATHS)
def test_gateway_sends_experimental_to_webserver(path):
    text = (CHART_DIR / "templates/base/gateway/gateway-routes.yaml").read_text(encoding="utf-8")
    docs, expressions = load_template(text)
    found = backends_for(path, docs, expressions, known_expressions())
    assert found, f"no route answers {path}"
    assert all(backends == [WEBSERVER] for backends in found), found


@pytest.mark.parametrize(
    "path, backend",
    [("/api/dataset/1", ("file-service-svc", 9092)), ("/api/config/gui", ("config-service-svc", 9094))],
)
def test_gateway_reads_the_api_routes_too(path, backend):
    # Guards the parser: a chart read as nothing but the catch-all would pass the check above.
    text = (CHART_DIR / "templates/base/gateway/gateway-routes.yaml").read_text(encoding="utf-8")
    docs, expressions = load_template(text)
    assert [backend] in backends_for(path, docs, expressions, known_expressions())


# --- the helpers on inputs the chart does not have ---------------------------


ROUTES = """
{{- /* a comment
   spanning lines */}}
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: {{ .Release.Name }}-static-routes
spec:
  {{- if .Values.gatewayConfig.hostname }}
  hostnames:
    - {{ .Values.gatewayConfig.hostname }}
  {{- end }}
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /
      backendRefs:
        - name: webserver-svc
          port: 8080
---
kind: HTTPRoute
spec:
  hostnames:
    - {{ .Values.rustfs.gateway.hostname }}
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /
      backendRefs:
        - name: rustfs-svc
          port: 9000
---
kind: BackendTrafficPolicy
spec: {}
"""


def route(match_type: str, value: str, backend: str = "other-svc") -> str:
    return f"""
---
kind: HTTPRoute
spec:
  rules:
    - matches:
        - path:
            type: {match_type}
            value: "{value}"
      backendRefs:
        - name: {backend}
          port: 1
"""


def routes_for(path: str, extra: str = "") -> list:
    docs, expressions = load_template(ROUTES + extra)
    return backends_for(path, docs, expressions, {})


def test_other_hostnames_and_other_kinds_are_ignored():
    assert routes_for("/experimental/") == [[WEBSERVER]]


@pytest.mark.parametrize(
    "match_type, value",
    [("PathPrefix", "/experimental"), ("RegularExpression", "^/experimental/.*$"), ("Exact", "/experimental/")],
)
def test_a_rule_that_takes_experimental_elsewhere_is_found(match_type, value):
    assert [("other-svc", 1)] in routes_for("/experimental/", route(match_type, value))


@pytest.mark.parametrize("value", ["/exp", "/experimentalx", "/api"])
def test_a_prefix_matches_whole_segments_only(value):
    assert routes_for("/experimental/x", route("PathPrefix", value)) == [[WEBSERVER]]


def test_a_match_without_a_path_matches_everything():
    extra = "---\nkind: HTTPRoute\nspec:\n  rules:\n    - matches:\n        - headers: []\n      backendRefs:\n        - name: other-svc\n"
    assert routes_for("/experimental", extra) == [[WEBSERVER], [("other-svc", None)]]


def test_a_route_with_hostnames_but_no_template_is_ignored():
    extra = "---\nkind: HTTPRoute\nspec:\n  hostnames: [docs.example.com]\n  rules:\n    - matches: [{path: {value: /}}]\n"
    assert routes_for("/experimental", extra) == [[WEBSERVER]]


def test_a_templated_path_resolves_from_known_values():
    docs, expressions = load_template(route("PathPrefix", '{{ include "jp" . }}'))
    assert backends_for("/jupyter/7", docs, expressions, {'include "jp" .': "/jupyter"}) == [[("other-svc", 1)]]


def test_an_unknown_templated_path_fails_loudly():
    docs, expressions = load_template(route("PathPrefix", "{{ .Values.somewhere }}"))
    with pytest.raises(ValueError, match="cannot resolve"):
        backends_for("/experimental", docs, expressions, {})


def test_an_unknown_match_type_fails_loudly():
    docs, expressions = load_template(route("Glob", "/experimental*"))
    with pytest.raises(ValueError, match="unknown path match type"):
        backends_for("/experimental", docs, expressions, {})


def test_non_string_values_pass_through_resolve():
    assert resolve(8080, [], {}) == 8080


@pytest.mark.parametrize(
    "values_doc, expected",
    [
        ({"texeraEnvVars": [{"name": FLAG, "value": "false"}]}, ["false"]),
        ({"texeraEnvVars": [{"name": FLAG, "value": "false"}, {"name": FLAG, "value": "true"}]}, ["false", "true"]),
        ({"texeraEnvVars": [{"name": "OTHER", "value": "x"}]}, []),
        ({"texeraEnvVars": None}, []),
        ({}, []),
    ],
)
def test_env_values_reports_every_entry(values_doc, expected):
    assert env_values(values_doc, FLAG) == expected
