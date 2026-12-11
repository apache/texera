#!/usr/bin/env bash

# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Regression tests for check-long-lines.sh, run against a throwaway repository.

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
check="$script_dir/check-long-lines.sh"
work="$(mktemp -d 2>/dev/null || mktemp -d -t long-lines)"
trap 'rm -rf "$work"' EXIT
rc=0

pass()   { echo "ok:   $1"; }
failed() { echo "FAIL: $1"; rc=1; }

long_line() { head -c "$1" /dev/zero | tr '\0' 'x'; echo; }

repo="$work/repo"
mkdir -p "$repo/src/sub" "$repo/bin/forum" "$repo/frontend"
(
  cd "$repo"
  git init -q
  printf 'short\nlines\n' > src/ok.js
  : > src/empty.txt
  long_line 4000 > src/sub/exactly-4000.txt
  long_line 6000 > bin/forum/flarum.sql
  long_line 6000 > frontend/yarn.lock
  # Binary content with a long run between newlines is skipped.
  { printf '\0'; long_line 6000; } > src/blob.bin
  git add -A
)

run() { (cd "$repo/${2:-}" && "$check" ${1:+"$1"}) >"$work/out" 2>&1; }

run "" && pass "clean tree passes with the default limit" \
  || { failed "clean tree should pass"; cat "$work/out"; }
run 4000 && pass "a line exactly at the limit passes" || failed "a line at the limit should pass"
run 3999 && failed "a line over the limit should fail" || {
  grep -q '^src/sub/exactly-4000.txt:1: 4000 characters (1 line(s) over the limit)$' "$work/out" \
    && pass "an over-long line fails and is reported as path:line: length" \
    || { failed "report should name path, line and length"; cat "$work/out"; }
}
run 3999 src/sub && failed "should check the whole repo from a subdirectory" \
  || pass "checks the whole repository from a subdirectory"

( cd "$repo" && { printf 'a\nb\n'; long_line 7000; long_line 9000; long_line 6000; } > src/bundle.min.js && git add src/bundle.min.js )
run "" && failed "a tracked minified file should fail" || {
  grep -q '^src/bundle.min.js:4: 9000 characters (3 line(s) over the limit)$' "$work/out" \
    && pass "a tracked minified file fails" \
    || { failed "minified file should be reported once, at its longest line"; cat "$work/out"; }
  [[ $(grep -c '^src/' "$work/out") -eq 1 ]] && pass "each offending file is reported once" \
    || { failed "expected one report line"; cat "$work/out"; }
  grep -q 'xxxxxxxxxx' "$work/out" && failed "the offending line must not be echoed" \
    || pass "the offending line is not echoed"
}
( cd "$repo" && git rm -q --cached src/bundle.min.js )
run "" && pass "an untracked file is ignored" || failed "untracked files should be ignored"

for bad in 0 -1 abc 1.5; do
  run "$bad"; status=$?
  [[ $status -eq 2 ]] && pass "rejects max '$bad'" || failed "max '$bad' should exit 2, got $status"
done

exit $rc
