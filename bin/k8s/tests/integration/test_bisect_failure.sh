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
# Tests bisect_failure.sh on throwaway repositories whose build and test scripts are
# stubs: the `state` file of each commit says how that commit behaves. Needs only git.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SUITE=bin/k8s/tests/integration
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@example.com GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@example.com
failures=0

# new_repo STATE...  one commit per state, tagged c1, c2, ...
new_repo() {
  rm -rf "$TMP/repo" "$TMP/calls"
  mkdir -p "$TMP/repo/$SUITE"
  cd "$TMP/repo"
  git init -q
  echo generated > .gitignore
  echo lock > Chart.lock
  # Leaves behind what a real build does: ignored output and a modified tracked file.
  cat > "$SUITE/build_images.sh" <<STUB
#!/usr/bin/env bash
[ ! -e generated ] || cmp -s generated state || echo "dirty checkout" >> "$TMP/calls"
cp state generated; echo changed >> Chart.lock
echo "build \$(cat state)" >> "$TMP/calls"
[ "\$(cut -d' ' -f1 state)" != unbuildable ]
STUB
  cat > "$SUITE/run_k3d_integration_test.sh" <<STUB
#!/usr/bin/env bash
echo "test \$(cat state)" >> "$TMP/calls"
case "\$(cut -d' ' -f1 state)" in
  pass) exit 0 ;;
  flaky) [ "\$(grep -c "test \$(cat state)" "$TMP/calls")" -gt 1 ] ;;
  *) exit 1 ;;
esac
STUB
  chmod +x "$SUITE"/*.sh
  local n=0 state
  for state in "$@"; do
    n=$((n + 1))
    echo "$state $n" > state
    git add -A
    git commit -q -m "commit $n"
    git tag "c$n"
  done
}

# expect NAME STATUS GOOD BAD  bisects from c1 to the last commit and checks the outputs
expect() {
  local name="$1" last actual expected
  last="$(git rev-parse HEAD)"
  : > "$TMP/output"
  GITHUB_OUTPUT="$TMP/output" GITHUB_STEP_SUMMARY="$TMP/summary" DIAGNOSTICS_DIR="$TMP/diagnostics" \
    "$SCRIPT_DIR/bisect_failure.sh" c1 "$last" > "$TMP/log" 2>&1 || echo "exit $?" >> "$TMP/output"
  # As in a workflow, the last value written for a key counts.
  actual="$(for key in status good bad; do sed -n "s/^$key=//p" "$TMP/output" | tail -1; done)"
  expected="$(echo "$2"; git rev-parse "$3" "$4")"
  if [ "$actual" = "$expected" ] && ! grep -q '^exit' "$TMP/output" \
    && ! grep -qs 'dirty checkout' "$TMP/calls" \
    && [ "$(git worktree list | wc -l)" -eq 1 ] && [ -z "$(git status --porcelain)" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name"
    printf 'expected:\n%s\nactual:\n%s\n' "$expected" "$actual"
    cat "$TMP/output" "$TMP/log"
    failures=$((failures + 1))
  fi
}

new_repo pass pass pass fail fail fail fail
expect "finds the breaking commit" verified c3 c4

new_repo pass fail
expect "re-tests both ends of a one-commit range" verified c1 c2
[ "$(grep -c '^build' "$TMP/calls")" -eq 2 ] || { echo "FAIL expected 2 builds"; failures=$((failures + 1)); }

new_repo pass pass pass pass fail
expect "finds a break in the newest commit" verified c4 c5

new_repo pass flaky flaky flaky fail fail
expect "does not blame a commit that fails once" verified c4 c5

new_repo fail pass fail
expect "blames no commit when the last good one fails now" baseline-failed c1 c3

new_repo pass
expect "blames no commit when there is none since the last pass" baseline-failed c1 c1

new_repo pass pass pass
expect "reports a failure that a rebuild does not reproduce" not-reproduced c2 c3

new_repo unbuildable pass fail
expect "draws no conclusion when the last good commit cannot be built" unverified c1 c3

new_repo pass unbuildable fail fail
expect "keeps a commit that cannot be built among the suspects" verified c1 c3

new_repo pass pass fail fail
BISECT_MINUTES=0 expect "stops when it is out of time" unverified c1 c4

[ "$failures" -eq 0 ] || { echo "$failures failed"; exit 1; }
