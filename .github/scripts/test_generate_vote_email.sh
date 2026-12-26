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
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Regression tests for generate-vote-email.sh. Fills in the real template for a
# throwaway repository and pins the image list, the commit an annotated tag
# resolves to, the placeholders left to the release manager, and the script's
# rejection of bad input.

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
generate="$script_dir/generate-vote-email.sh"
template="$script_dir/../release/vote-email-template.txt"
work="$(mktemp -d 2>/dev/null || mktemp -d -t vote-email-test)"
trap 'rm -rf "$work"' EXIT
rc=0

pass()   { echo "ok:   $1"; }
failed() { echo "FAIL: $1"; rc=1; }

VERSION="9.9.9-incubating"
REGISTRY="ghcr.io/apache"
IMAGE_TAG="abc123def"

repo="$work/repo"
mkdir -p "$repo/.github/workflows" "$repo/bin/dockerfiles"
(
  cd "$repo"
  git init -q
  git config user.email "test@example.com"
  git config user.name "test"
  printf '%s\n' \
    '      image_name="texera-web-application"' \
    '      image_name="texera-file-service"' \
    '      image_name="texera-file-service"' \
    '      image_name="texera-computing-unit-2"' \
    > .github/workflows/build-and-push-images.yml
  touch bin/dockerfiles/web-application.dockerfile bin/dockerfiles/file-service.dockerfile \
    bin/computing-unit-2.dockerfile bin/dockerfiles/postgres17-pgroonga.dockerfile bin/dockerfiles/notes.txt
  git add -A
  git commit -qm "release"
  git tag v9.9.9-incubating-rc1
  git tag -a -m "annotated" v9.9.9-incubating-rc1-annotated

  # A later commit adds a Dockerfile that no image name covers.
  touch bin/dockerfiles/unlisted.dockerfile
  git add -A
  git commit -qm "unlisted image"
  git tag v9.9.9-incubating-rc2
)
commit=$(git -C "$repo" rev-parse "v9.9.9-incubating-rc1^{commit}")
tag_object=$(git -C "$repo" rev-parse v9.9.9-incubating-rc1-annotated)

run() { (cd "$repo" && "$generate" "$@") >"$work/run.log" 2>&1; }

# --- the real template, from a lightweight tag ---
email="$work/out/vote-email.txt"
if run "$template" v9.9.9-incubating-rc1 "$VERSION" 3 "$REGISTRY" "$IMAGE_TAG" "$email"; then
  pass "the real template is filled in"
else
  failed "generation should succeed: $(cat "$work/run.log")"
fi

expect_line() {
  local label="$1" line="$2"
  if grep -qxF -- "$line" "$email"; then pass "$label"; else failed "$label: missing line '$line'"; fi
}
expect_line "subject carries the version and RC number" \
  "Subject: [VOTE] Release Apache Texera (incubating) ${VERSION} RC3"
expect_line "staging directory is <version>-RC<n>" \
  "https://dist.apache.org/repos/dist/dev/incubator/texera/${VERSION}-RC3/"
expect_line "commit line names the tagged commit" "Commit: ${commit}"
expect_line "reproduce command carries the registry and image tag" \
  "  ./.github/scripts/create-release-tarballs.sh v9.9.9-incubating-rc1 ${VERSION} ${REGISTRY} ${IMAGE_TAG} /tmp/texera-rc"

if [[ "$(head -n 1 "$email")" == Subject:* ]] && ! grep -q '^#' "$email"; then
  pass "license header and the blank lines after it are dropped"
else
  failed "email should start at the Subject line with no '#' lines left"
fi

expected_images="  ${REGISTRY}/texera-computing-unit-2:${IMAGE_TAG}
  ${REGISTRY}/texera-file-service:${IMAGE_TAG}
  ${REGISTRY}/texera-web-application:${IMAGE_TAG}"
if [[ "$(grep -F "${REGISTRY}/texera-" "$email")" == "$expected_images" ]]; then
  pass "one image per Dockerfile, sorted, deduplicated, with registry and tag"
else
  failed "unexpected image list: $(grep -F "${REGISTRY}/texera-" "$email")"
fi

if grep -qE '\$\{[A-Z_]+\}' "$email"; then
  failed "template variables left unfilled: $(grep -nE '\$\{[A-Z_]+\}' "$email")"
else
  pass "every template variable is filled in"
fi

for placeholder in "signing key fingerprint" "signer email" "<PREVIOUS_TAG>" "<YOUR NAME>"; do
  if grep -qF -- "$placeholder" "$work/run.log"; then
    pass "reports the placeholder '$placeholder'"
  else
    failed "the run log should report the placeholder '$placeholder'"
  fi
done

# --- an annotated tag resolves to its commit, not to the tag object ---
email="$work/out/annotated.txt"
run "$template" v9.9.9-incubating-rc1-annotated "$VERSION" 1 "$REGISTRY" "$IMAGE_TAG" "$email" \
  || failed "generation from an annotated tag should succeed: $(cat "$work/run.log")"
if [[ "$commit" != "$tag_object" ]] && grep -qxF "Commit: ${commit}" "$email" && ! grep -qF "$tag_object" "$email"; then
  pass "annotated tag is peeled to its commit"
else
  failed "annotated tag should give 'Commit: ${commit}', not the tag object ${tag_object}"
fi

# --- a template with nothing left to fill ---
printf '# header\n\nVersion ${VERSION} at ${TAG_NAME}\n${IMAGE_LIST}\n' > "$work/plain-template.txt"
email="$work/out/plain.txt"
run "$work/plain-template.txt" v9.9.9-incubating-rc1 "$VERSION" 1 "$REGISTRY" "$IMAGE_TAG" "$email" \
  || failed "generation from a plain template should succeed: $(cat "$work/run.log")"
if grep -qF "no placeholders left to fill" "$work/run.log" \
  && [[ "$(head -n 1 "$email")" == "Version ${VERSION} at v9.9.9-incubating-rc1" ]]; then
  pass "a fully filled template reports no placeholders"
else
  failed "plain template: $(cat "$work/run.log")"
fi

# --- bad input is rejected before anything is written ---
expect_rejected() {
  local label="$1" want="$2"
  shift 2
  rm -rf "$work/bad"
  run "$@"
  local got=$?
  if [[ "$got" -eq "$want" && ! -e "$work/bad/vote-email.txt" ]]; then
    pass "$label -> exit $want, nothing written"
  else
    failed "$label should exit $want without output (got $got): $(cat "$work/run.log")"
  fi
}
bad="$work/bad/vote-email.txt"
expect_rejected "Dockerfile without an image name" 1 "$template" v9.9.9-incubating-rc2 "$VERSION" 1 "$REGISTRY" "$IMAGE_TAG" "$bad"
expect_rejected "unknown tag" 1 "$template" v0.0.0-missing "$VERSION" 1 "$REGISTRY" "$IMAGE_TAG" "$bad"
expect_rejected "missing template" 1 "$work/no-such-template.txt" v9.9.9-incubating-rc1 "$VERSION" 1 "$REGISTRY" "$IMAGE_TAG" "$bad"
expect_rejected "too few arguments" 2 "$template" v9.9.9-incubating-rc1 "$VERSION" 1 "$REGISTRY"
expect_rejected "RC number that is not a number" 2 "$template" v9.9.9-incubating-rc1 "$VERSION" rc1 "$REGISTRY" "$IMAGE_TAG" "$bad"
expect_rejected "image tag with a sed delimiter" 2 "$template" v9.9.9-incubating-rc1 "$VERSION" 1 "$REGISTRY" '1.0|x' "$bad"
expect_rejected "registry with a sed metacharacter" 2 "$template" v9.9.9-incubating-rc1 "$VERSION" 1 'ghcr.io/a&b' "$IMAGE_TAG" "$bad"
expect_rejected "empty version" 2 "$template" v9.9.9-incubating-rc1 "" 1 "$REGISTRY" "$IMAGE_TAG" "$bad"

if [[ "$rc" -ne 0 ]]; then
  echo "generate-vote-email regression tests FAILED"
  exit 1
fi
echo "generate-vote-email regression tests passed"
