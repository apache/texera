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

# Fails when a tracked text file has a line longer than MAX characters (default
# 5000). Minified or bundled JavaScript and other generated code shows up as
# very long lines, and it must not reach the source release, which is a plain
# `git archive` of the repository (see create-release-tarballs.sh).
#
# Usage: check-long-lines.sh [max]
# Checks the files git tracks in the repository that contains the current
# directory. Binary files are skipped (grep -I). Lockfiles and the paths in
# ALLOWED are exempt: they are generated or data, but readable and reviewable.

set -euo pipefail

max="${1:-5000}"
if [[ ! "$max" =~ ^[1-9][0-9]*$ ]]; then
  echo "Usage: $0 [max]  (max must be a positive integer)" >&2
  exit 2
fi

# Extended regex over repo-relative paths. Keep each entry narrow and say why.
#   flarum.sql: a mysqldump of the forum's seed data; long lines are INSERTs.
#   apache-texera-logo*.svg: hand-authored logos whose <svg> element, path
#     data included, sits on one line.
ALLOWED='^(bin/forum/flarum\.sql|frontend/src/assets/logos/apache-texera-logo(-white)?\.svg|(.*/)?(yarn\.lock|bun\.lock|package-lock\.json|Chart\.lock))$'

export LC_ALL=C
cd "$(git rev-parse --show-toplevel)"

files=()
while IFS= read -r -d '' f; do
  [[ "$f" =~ $ALLOWED ]] && continue
  # Skips binaries, empty files and files missing from the working tree.
  grep -Iq -e '' -- "$f" 2>/dev/null || continue
  files+=("$f")
done < <(git ls-files -z)

if [[ ${#files[@]} -eq 0 ]]; then
  echo "No text files to check."
  exit 0
fi

# One line per offending file: where its longest line is, how long, and how
# many lines are over. Never the line itself: a minified line can be megabytes.
violations=$(printf '%s\0' "${files[@]}" |
  xargs -0 awk -v max="$max" \
    'function report() { if (n) printf "%s:%d: %d characters (%d line(s) over the limit)\n", f, at, longest, n }
     FNR == 1 { report(); f = FILENAME; n = 0; longest = 0 }
     length($0) > max { n++; if (length($0) > longest) { longest = length($0); at = FNR } }
     END { report() }')

if [[ -n "$violations" ]]; then
  echo "Lines longer than $max characters (minified or generated code?):" >&2
  echo "$violations" >&2
  echo "Remove the file, or if it is readable data, add it to ALLOWED in $0." >&2
  exit 1
fi
echo "OK: no tracked text file has a line longer than $max characters (${#files[@]} files checked)."
