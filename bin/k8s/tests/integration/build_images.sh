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
# Builds the Texera images the integration test deploys from this checkout, as archives
# run_k3d_integration_test.sh can import:
#   bin/k8s/tests/integration/build_images.sh /tmp/texera-images
#   IMAGE_REGISTRY=texera-ci IMAGE_TAG=local IMAGE_ARCHIVES_DIR=/tmp/texera-images \
#     bin/k8s/tests/integration/run_k3d_integration_test.sh
#
# Needs docker, helm, JDK 17 and sbt, and a buildx builder that can export archives
# (docker buildx create --use). Takes about half an hour on a GitHub-hosted runner.
#
# Environment:
#   IMAGE_REGISTRY   registry prefix to tag the images with  (default texera-ci)
#   IMAGE_TAG        tag to give the images                  (default local)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHART_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
REPO_DIR="$(cd "$CHART_DIR/../.." && pwd)"

[ $# -eq 1 ] || { echo "usage: $0 OUTPUT_DIR" >&2; exit 2; }
mkdir -p "$1"
OUTPUT_DIR="$(cd "$1" && pwd)"
# Not a real registry: the archives are imported, so the chart's IfNotPresent never pulls.
IMAGE_REGISTRY="${IMAGE_REGISTRY:-texera-ci}"
IMAGE_TAG="${IMAGE_TAG:-local}"

cd "$REPO_DIR"

echo "Generating the jOOQ code the images compile against"
JOOQ_DIR=common/dao/src/main/scala/org/apache/texera/dao/jooq/generated
# jooqGenerate only warns when it fails and leaves earlier output in place, which would
# build the images against another commit's schema.
rm -rf "$JOOQ_DIR"
postgres="$(docker run --rm -d -e POSTGRES_PASSWORD=postgres -p 127.0.0.1::5432 postgres:17-alpine)"
trap 'docker rm -fv "$postgres" >/dev/null' EXIT
# Over TCP: the image's first-boot server, which it restarts, listens on the socket only.
for _ in $(seq 1 60); do
  docker exec "$postgres" pg_isready -q -h 127.0.0.1 -U postgres && break
  sleep 1
done
docker exec -i "$postgres" psql -q -h 127.0.0.1 -U postgres < sql/texera_ddl.sql
STORAGE_JDBC_URL="jdbc:postgresql://$(docker port "$postgres" 5432/tcp)/texera_db?currentSchema=texera_db,public" \
  STORAGE_JDBC_USERNAME=postgres STORAGE_JDBC_PASSWORD=postgres \
  sbt DAO/jooqGenerate < /dev/null
[ -d "$JOOQ_DIR" ] || { echo "jOOQ generated no code" >&2; exit 1; }

# What the chart deploys decides what to build, so a service added to it is covered.
helm dependency update "$CHART_DIR" >/dev/null
images="$(helm template texera "$CHART_DIR" --namespace texera \
  --values "$SCRIPT_DIR/values-ci.yaml" \
  --set texera.imageRegistry="$IMAGE_REGISTRY" --set texera.imageTag="$IMAGE_TAG" \
  | grep -o "$IMAGE_REGISTRY/[a-z0-9-]*:$IMAGE_TAG" | sort -u)"

for image in $images; do
  name="${image#"$IMAGE_REGISTRY"/}"
  name="${name%:*}"
  # The image names build-and-push-images.yml publishes the Dockerfiles under.
  case "$name" in
    texera-dashboard-service) dockerfile=texera-web-application ;;
    texera-workflow-execution-coordinator) dockerfile=computing-unit-master ;;
    *) dockerfile="${name#texera-}" ;;
  esac
  echo "Building $image from $dockerfile.dockerfile"
  docker buildx build . \
    --file "bin/dockerfiles/$dockerfile.dockerfile" \
    --platform linux/amd64 \
    --tag "$image" \
    --output "type=docker,dest=$OUTPUT_DIR/$name.tar"
done
