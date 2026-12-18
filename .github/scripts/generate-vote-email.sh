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

# Fills in the release candidate vote email from its template.
#
# Usage: generate-vote-email.sh <template> <tag> <version> <rc-number> <image-registry> <image-tag> [output-file]
# Run inside the repository. The commit and the list of container images are
# read from the tag, so the template and this script may come from another ref.
# Writes output-file (default: vote-email.txt) and prints the placeholders the
# release manager still has to fill in.

set -euo pipefail

if [[ $# -lt 6 || $# -gt 7 ]]; then
  echo "Usage: $0 <template> <tag> <version> <rc-number> <image-registry> <image-tag> [output-file]" >&2
  exit 2
fi

template="$1"
tag="$2"
version="$3"
rc_num="$4"
image_registry="$5"
image_tag="$6"
output="${7:-vote-email.txt}"

export LC_ALL=C

# These land in sed replacements, so anything outside the characters a tag,
# version, image tag or registry path can contain is rejected.
check_arg() {
  if [[ ! "$2" =~ $3 ]]; then
    echo "Error: invalid $1 '$2'" >&2
    exit 2
  fi
}
check_arg tag "$tag" '^[A-Za-z0-9][A-Za-z0-9._/-]*$'
check_arg version "$version" '^[A-Za-z0-9][A-Za-z0-9._-]*$'
check_arg rc-number "$rc_num" '^[0-9]+$'
check_arg image-tag "$image_tag" '^[A-Za-z0-9_][A-Za-z0-9._-]*$'
check_arg image-registry "$image_registry" '^[A-Za-z0-9][A-Za-z0-9._:/-]*$'

if [[ ! -f "$template" ]]; then
  echo "Error: template '$template' does not exist" >&2
  exit 1
fi

# Peel annotated tags to the commit they point to.
if ! commit_hash=$(git rev-parse --verify --quiet "${tag}^{commit}"); then
  echo "Error: tag '$tag' does not exist" >&2
  exit 1
fi

rc_dir="${version}-RC${rc_num}"

# Artifacts are signed locally by the release manager, who fills these in.
gpg_key_id="<FILL IN: signing key fingerprint>"
gpg_email="<FILL IN: signer email>"

work="$(mktemp -d 2>/dev/null || mktemp -d -t vote-email)"
trap 'rm -rf "$work"' EXIT

# List every image the tag's build-and-push-images.yml publishes, one per
# Dockerfile, under the registry and tag the bundle's .env pins.
git show "${tag}:.github/workflows/build-and-push-images.yml" 2>/dev/null \
  | grep -oE 'image_name="texera-[a-z0-9-]+"' | cut -d'"' -f2 | sort -u > "$work/image-names.txt" || true
dockerfile_count=$(git ls-tree -r --name-only "$tag" bin/ \
  | grep -E '\.dockerfile$' | grep -vc 'postgres17-pgroonga' || true)
image_count=$(wc -l < "$work/image-names.txt" | tr -d ' ')
if [[ "$image_count" -eq 0 || "$image_count" -ne "$dockerfile_count" ]]; then
  echo "Error: derived $image_count image names for $dockerfile_count Dockerfiles:" >&2
  cat "$work/image-names.txt" >&2
  exit 1
fi
sed "s|^|  ${image_registry}/|; s|\$|:${image_tag}|" "$work/image-names.txt" > "$work/image-list.txt"
echo "Images listed in the vote email ($image_count):"
cat "$work/image-list.txt"

# Drop the template's license header and the blank lines after it, then fill it in.
sed -e '/^#/d' -e '/./,$!d' "$template" \
  | sed -e "/\${IMAGE_LIST}/r $work/image-list.txt" -e '/\${IMAGE_LIST}/d' \
  | sed \
      -e "s|\${VERSION}|${version}|g" \
      -e "s|\${RC_NUM}|${rc_num}|g" \
      -e "s|\${RC_DIR}|${rc_dir}|g" \
      -e "s|\${TAG_NAME}|${tag}|g" \
      -e "s|\${COMMIT_HASH}|${commit_hash}|g" \
      -e "s|\${GPG_KEY_ID}|${gpg_key_id}|g" \
      -e "s|\${GPG_EMAIL}|${gpg_email}|g" \
      -e "s|\${IMAGE_REGISTRY}|${image_registry}|g" \
      -e "s|\${IMAGE_TAG}|${image_tag}|g" \
  > "$work/vote-email.txt"
mkdir -p "$(dirname "$output")"
mv "$work/vote-email.txt" "$output"

if grep -nE '<[A-Z][^>]*>|\$\{[A-Z_]+\}' "$output"; then
  echo "Vote email generated; fill in the placeholders above before sending."
else
  echo "Vote email generated; no placeholders left to fill."
fi
