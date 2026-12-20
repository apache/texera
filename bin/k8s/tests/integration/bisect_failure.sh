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
# Finds the commit that broke the integration test, between one that passed (GOOD) and a
# later one that fails (BAD):
#   bin/k8s/tests/integration/bisect_failure.sh GOOD BAD
#
# Works in a temporary git worktree. Each step builds the images of one commit and runs
# that commit's own copy of the test on them, one step at a time, about 40 minutes each
# on a GitHub-hosted runner. Needs what build_images.sh and run_k3d_integration_test.sh
# need.
#
# Environment:
#   BISECT_MINUTES    start no further step after this long  (default 240)
#   DIAGNOSTICS_DIR   where each failed run's pod state and logs go
#                     (default ./k8s-integration-diagnostics)
#
# Writes to $GITHUB_OUTPUT (default stdout), as it goes so that a killed run still leaves
# how far it got:
#   good, bad   the narrowest range known: the breaking commit is in good..bad
#   status      unverified       an end of the range was not re-tested
#               verified         GOOD passes and bad fails when rebuilt
#               baseline-failed  GOOD fails now too, so no commit after it is to blame
#               not-reproduced   BAD passes when rebuilt

set -euo pipefail

SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
SUITE=bin/k8s/tests/integration

log() { printf '\n[bisect %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
emit() { echo "$1=$2" >> "${GITHUB_OUTPUT:-/dev/stdout}"; }

# Tests the commit checked out in the current directory. Returns what `git bisect run`
# expects: 0 passes, 1 fails, 125 cannot be built, 255 out of time.
probe() {
  local commit attempt status=1
  if [ "$(date +%s)" -ge "$BISECT_DEADLINE" ]; then
    log "Out of time, not starting another step"
    return 255
  fi
  commit="$(git rev-parse HEAD)"
  log "Testing $(git log -1 --format='%h %s')"

  # Both are retried because a download that failed once would otherwise pin the failure
  # on an innocent commit. PACKAGE_SNAPSHOT stays unset for every commit: pinning each to
  # its own day would blame the first commit of a day for a package released that day.
  local archives="$BISECT_WORK/images"
  export IMAGE_REGISTRY=texera-ci IMAGE_TAG=bisect
  if "$SUITE/build_images.sh" "$archives" || "$SUITE/build_images.sh" "$archives"; then
    for attempt in 1 2; do
      if IMAGE_ARCHIVES_DIR="$archives" DIAGNOSTICS_DIR="$BISECT_DIAGNOSTICS/$commit-$attempt" \
        "$SUITE/run_k3d_integration_test.sh"; then
        status=0
        break
      fi
    done
  else
    status=125
  fi

  # Generated code or a rewritten Chart.lock must not reach the next commit's build.
  rm -rf "$archives"
  git reset -q --hard && git clean -fdxq || return 255
  log "$commit: $(case $status in 0) echo passes ;; 1) echo fails ;; *) echo 'cannot be built' ;; esac)"
  return "$status"
}

if [ "${1:-}" = --probe ]; then
  status=0
  probe || status=$?
  case $status in
    0) emit good "$(git rev-parse HEAD)" ;;
    1) emit bad "$(git rev-parse HEAD)" ;;
  esac
  exit "$status"
fi

[ $# -eq 2 ] || { echo "usage: $0 GOOD BAD" >&2; exit 2; }
good="$(git rev-parse --verify "$1^{commit}")"
bad="$(git rev-parse --verify "$2^{commit}")"
git merge-base --is-ancestor "$good" "$bad" || { echo "$1 is not an ancestor of $2" >&2; exit 2; }

emit status unverified
emit good "$good"
emit bad "$bad"
if [ "$good" = "$bad" ]; then
  log "The failing commit is the one that passed"
  emit status baseline-failed
  exit 0
fi

BISECT_DEADLINE=$(($(date +%s) + ${BISECT_MINUTES:-240} * 60))
mkdir -p "${DIAGNOSTICS_DIR:=k8s-integration-diagnostics}"
BISECT_DIAGNOSTICS="$(cd "$DIAGNOSTICS_DIR" && pwd)"
BISECT_WORK="$(mktemp -d)"
export BISECT_DEADLINE BISECT_DIAGNOSTICS BISECT_WORK
REPO_DIR="$(git rev-parse --show-toplevel)"
cleanup() {
  cd "$REPO_DIR"
  git worktree remove --force "$BISECT_WORK/texera" || true
  rm -rf "$BISECT_WORK"
}
trap cleanup EXIT
git worktree add -q --detach "$BISECT_WORK/texera" "$good"
cd "$BISECT_WORK/texera"

# The chart deploys third-party images by floating tags, so the test can break with no
# commit to blame. Re-testing the commit that passed tells the two apart.
log "Checking that the last commit that passed still does"
status=0
probe || status=$?
case $status in
  0) ;;
  1) emit status baseline-failed; exit 0 ;;
  *) exit 0 ;;
esac

git bisect start --first-parent "$bad" "$good"
if [ "$(git rev-list --first-parent --count "$good..$bad")" -gt 1 ]; then
  # Also fails when it runs out of time or only unbuildable commits are left; the range
  # then still holds more than one commit.
  git bisect run "$SELF" --probe || log "git bisect stopped early"
fi

culprit="$(git rev-parse refs/bisect/bad)"
status=1
if [ "$culprit" = "$bad" ]; then
  # Only the published images have failed at this commit so far, never a rebuild.
  git checkout -q "$bad"
  status=0
  probe || status=$?
fi
case $status in
  0) emit status not-reproduced; log "$bad passes when rebuilt" ;;
  1) emit status verified ;;
esac
if [ "$status" -ne 0 ]; then
  {
    echo "The breaking commit is in:"
    # shellcheck disable=SC2046
    git log --first-parent --format='- %h %s (%an)' "$culprit" \
      --not $(git for-each-ref --format='%(objectname)' 'refs/bisect/good-*')
  } | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
fi
