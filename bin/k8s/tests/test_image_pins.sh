#!/usr/bin/env bash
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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Image pinning in the Helm chart (see apache/texera#10004).
#
# 1. Images the chart pins stay pinned by digest in every shipped values file. A moving
#    tag on Postgres once pulled a new PostgreSQL major version that could not open the
#    existing data.
# 2. texera.imageDigests is applied, and a malformed digest or an unknown image name
#    fails the render instead of silently pulling a moving tag.
# 3. Each one-shot Job's name follows its Pod template, so `helm upgrade` replaces the
#    Job instead of trying to change an immutable Pod template.
#
# Renders the chart without its subcharts, so it needs helm but no network or cluster.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHART_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

FAILED=0
_pass() { echo "PASS: $1"; }
_fail() { echo "FAIL: $1" >&2; FAILED=1; }

DIGEST_RE='@sha256:[0-9a-f]{64}$'

# --- 1. pinned images in every shipped values file -------------------------------------
python3 - "$CHART_DIR" <<'PY' || FAILED=1
import os, re, sys
import yaml

chart_dir = sys.argv[1]
digest = re.compile(r"@sha256:[0-9a-f]{64}$")
failed = False
for name in ("values.yaml", "values-development.yaml"):
    with open(os.path.join(chart_dir, name), encoding="utf-8") as handle:
        values = yaml.safe_load(handle)
    pinned = {
        "postgresql.image.tag": values["postgresql"]["image"]["tag"],
        "yWebsocketServer.image": values["yWebsocketServer"]["image"],
        "pythonLanguageServer.image": values["pythonLanguageServer"]["image"],
    }
    for key, ref in pinned.items():
        if digest.search(str(ref)) and "latest" not in str(ref):
            print(f"PASS: {name} {key} is pinned by digest")
        else:
            print(f"FAIL: {name} {key} is {ref!r}; pin it as <tag>@sha256:<digest>", file=sys.stderr)
            failed = True
sys.exit(1 if failed else 0)
PY

if ! command -v helm >/dev/null 2>&1; then
    _pass "skip: helm not installed, so the render checks below cannot run"
    exit "$FAILED"
fi

# Copy the chart without its subcharts (the checks below only need this chart's own
# templates). -L follows the symlinks under files/ into the repo's sql/ directory.
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
cp -RL "$CHART_DIR" "$WORK/chart"
rm -rf "$WORK/chart/charts" "$WORK/chart/Chart.lock"
python3 - "$WORK/chart/Chart.yaml" <<'PY'
import sys
path = sys.argv[1]
text = open(path, encoding="utf-8").read()
cut = text.find("\ndependencies:")
if cut != -1:
    open(path, "w", encoding="utf-8").write(text[:cut] + "\n")
PY

render() { helm template t "$WORK/chart" "$@" 2>&1; }
GOOD="sha256:$(printf '0123456789abcdef%.0s' 1 2 3 4)"

for values in values.yaml values-development.yaml; do
    out="$(render -f "$WORK/chart/$values")"
    for image in alpine texera/y-websocket-server texera/pylsp; do
        if grep -E "image: \"?$image[:@]" <<<"$out" | grep -qE "$DIGEST_RE|${DIGEST_RE%\$}\"\$"; then
            _pass "$values renders $image pinned by digest"
        else
            _fail "$values renders $image without a digest: $(grep -E "image: \"?$image[:@]" <<<"$out" | head -1)"
        fi
    done
done

# --- 2. texera.imageDigests --------------------------------------------------------------
out="$(render)"
if grep -E 'image: .*/texera-' <<<"$out" | grep -q '@'; then
    _fail "with no digests set, a Texera service image still has a digest"
else
    _pass "with no digests set, Texera service images render with their tag only"
fi

out="$(render --set "texera.imageDigests.texera-dashboard-service=$GOOD")"
if grep -q "texera-dashboard-service:[^@ ]*@$GOOD" <<<"$out"; then
    _pass "a valid digest is appended to its image"
else
    _fail "a valid digest was not applied to texera-dashboard-service"
fi

if out="$(render --set "texera.imageDigests.texera-dashboard-service=sha256:abc")"; then
    _fail "a short digest rendered without error"
elif grep -q "must be sha256: followed by 64 lowercase hex characters" <<<"$out"; then
    _pass "a short digest fails the render"
else
    _fail "a short digest failed with an unexpected error: $out"
fi

if out="$(render --set "texera.imageDigests.texera-dashbord-service=$GOOD")"; then
    _fail "a misspelled image name rendered without error"
elif grep -q "is not an imageName in this chart" <<<"$out"; then
    _pass "a misspelled image name fails the render"
else
    _fail "a misspelled image name failed with an unexpected error: $out"
fi

# --- 3. Job names follow their Pod templates ---------------------------------------------
job_name() { grep -oE "name: t-$1-[0-9a-f]{8}$" | head -1; }
base="$(render)"
again="$(render)"
pinned="$(render --set "texera.imageDigests.texera-example-data-loader=$GOOD")"
for job in lakekeeper-init example-data-loader; do
    a="$(job_name "$job" <<<"$base")"
    b="$(job_name "$job" <<<"$again")"
    if [ -n "$a" ] && [ "$a" = "$b" ]; then
        _pass "$job Job name is stable across renders ($a)"
    else
        _fail "$job Job name is missing or not stable: '$a' vs '$b'"
    fi
done
if [ "$(job_name example-data-loader <<<"$base")" != "$(job_name example-data-loader <<<"$pinned")" ]; then
    _pass "changing the loader image gives the loader Job a new name"
else
    _fail "changing the loader image kept the loader Job name, so helm upgrade would be rejected"
fi
if [ "$(job_name lakekeeper-init <<<"$base")" = "$(job_name lakekeeper-init <<<"$pinned")" ]; then
    _pass "changing the loader image leaves the Lakekeeper init Job alone"
else
    _fail "changing the loader image renamed the Lakekeeper init Job"
fi

exit "$FAILED"
