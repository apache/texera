#!/bin/sh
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

# Sets up a Lakekeeper that checks who uses it (storage.iceberg.catalog.rest.auth
# in storage.conf), around the commands that set up any Lakekeeper:
#
#   catalog-auth-setup.sh '<commands>'
#
# It signs in as the Dashboard Service, which may do everything because it is
# the first to bootstrap Lakekeeper, and runs the commands with every curl of
# theirs signed in the same way. Then it lets the Result Service read all results.
#
# Runs in an alpine container of every deployment that turns the sign-in on:
# docker-compose.catalog-auth.yml here, and the Helm chart in bin/k8s.
set -eu

: "${LAKEKEEPER_BASE_URI:?}"
: "${STORAGE_ICEBERG_CATALOG_REST_AUTH_ISSUER:?}"
: "${STORAGE_ICEBERG_CATALOG_REST_AUTH_SIGNING_KEY_FILE:?}"

apk add --no-cache curl openssl >/dev/null

base64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }

# Makes the same token as CatalogTokenIssuer.scala, for the next hour.
token_of() {
  key="$STORAGE_ICEBERG_CATALOG_REST_AUTH_SIGNING_KEY_FILE"
  modulus=$(openssl rsa -in "$key" -noout -modulus | cut -d= -f2 | xxd -r -p | base64url)
  key_id=$(printf '{"e":"AQAB","kty":"RSA","n":"%s"}' "$modulus" | openssl dgst -sha256 -binary | base64url)
  now=$(date +%s)
  header=$(printf '{"alg":"RS256","kid":"%s"}' "$key_id" | base64url)
  claims=$(printf '{"iss":"%s","aud":"lakekeeper","sub":"%s","iat":%s,"exp":%s}' \
    "$STORAGE_ICEBERG_CATALOG_REST_AUTH_ISSUER" "$1" "$now" "$((now + 3600))" | base64url)
  signature=$(printf '%s.%s' "$header" "$claims" | openssl dgst -sha256 -sign "$key" -binary | base64url)
  printf '%s.%s.%s' "$header" "$claims" "$signature"
}

# post <path> <body> <what it does> <the error that says it is done already>
post() {
  code=$(curl -s -o /tmp/answer.txt -w '%{http_code}' -X POST \
    -H 'Content-Type: application/json' -d "$2" "$LAKEKEEPER_BASE_URI$1" || true)
  case "$code" in
    2??) echo "$3: done" ;;
    *)
      if grep -q "\"$4\"" /tmp/answer.txt 2>/dev/null; then
        echo "$3: was done before"
      else
        echo "$3: failed (HTTP $code)"
        cat /tmp/answer.txt 2>/dev/null || true
        exit 1
      fi
      ;;
  esac
}

echo "Waiting for Lakekeeper, which waits for the Dashboard Service..."
until curl -sf "$LAKEKEEPER_BASE_URI/health" >/dev/null; do sleep 2; done

# curl reads this file by itself, so the commands need not know about the sign-in.
umask 077
printf 'header = "Authorization: Bearer %s"\n' "$(token_of dashboard-service)" >"$HOME/.curlrc"

post /management/v1/bootstrap '{"accept-terms-of-use": true, "is-operator": true}' \
  "Making the Dashboard Service the operator of Lakekeeper" CatalogAlreadyBootstrapped

/bin/sh -c "$1"

post /management/v1/permissions/project/00000000-0000-0000-0000-000000000000/assignments \
  '{"writes": [{"type": "select", "user": "oidc~result-service"}]}' \
  "Letting the Result Service read all results" TupleAlreadyExistsError
