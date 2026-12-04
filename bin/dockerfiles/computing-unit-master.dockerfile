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

# Apache Texera is an effort undergoing incubation at The Apache Software
# Foundation (ASF), sponsored by the Apache Incubator PMC. Incubation is
# required of all newly accepted projects until a further review indicates
# that the infrastructure, communications, and decision-making process have
# stabilized in a manner consistent with other successful ASF projects.
# While incubation status is not necessarily a reflection of the
# completeness or stability of the code, it does indicate that the project
# has yet to be fully endorsed by the ASF.

# The Python environment the image ships, built on the runtime's base image so
# the venv can be copied into it. Its packages' license metadata is collected
# here for the build stage to assemble the image's LICENSE and NOTICE from
# (project/licensing/README.md).
FROM docker.io/library/eclipse-temurin:17-jdk-noble@sha256:53686f59c44e08ac3310d39ef9c3e3d3bb03370366d9c45802229c86fa2d8369 AS python-env

COPY amber/requirements.txt /tmp/requirements.txt
COPY amber/operator-requirements.txt /tmp/operator-requirements.txt

# Install Python runtime dependencies
ARG PACKAGE_SNAPSHOT
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    bash /snapshot/install.sh apt python3-pip python3-dev python3-venv libpq-dev

# Install Python packages into a venv, as 24.04's python3 is externally managed
# (PEP 668). Its bin/ leads PATH, so the venv's is the `python3` that runs
# Python workers and creates PVEs when python.path in udf.conf (UDF_PYTHON_PATH)
# is unset. It is created in this layer so the pip upgrade removes the pip it
# is seeded with, whose .pyc files are not byte-compiled reproducibly.
ENV PATH=/opt/venv/bin:$PATH
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    /usr/bin/python3 -m venv /opt/venv \
 && bash /snapshot/install.sh pip --upgrade setuptools wheel \
 && bash /snapshot/install.sh pip-requirements /tmp/requirements.txt \
 && bash /snapshot/install.sh pip-requirements /tmp/operator-requirements.txt

COPY bin/licensing/collect_python_components.py /tmp/collect_python_components.py
RUN /opt/venv/bin/python -I /tmp/collect_python_components.py > /tmp/python-components.json

FROM docker.io/sbtscala/scala-sbt:eclipse-temurin-jammy-17.0.5_8_1.9.3_2.13.11@sha256:c20fad6183112843d6c87fd54bb9b507a424ab7893c6a570b1624acf2e0324c4 AS build

# Set working directory
WORKDIR /texera

# Copy modules for building the service
COPY common/ common/
COPY amber/ amber/
COPY project/ project/
COPY build.sbt build.sbt
COPY .jvmopts .jvmopts

# python3-pip installs the betterproto plugin; unzip + curl fetch protoc.
ARG PACKAGE_SNAPSHOT
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    bash /snapshot/install.sh apt netcat unzip curl libpq-dev python3-pip

# Install protoc (version pinned in bin/protoc-version.txt) and the
# betterproto plugin (version pinned via amber/requirements.txt as a
# pip constraint, so the runtime base `betterproto` and the build-time
# `betterproto[compiler]` stay in lockstep), then regenerate
# amber/src/main/python/proto/ before `sbt dist`.
COPY bin/protoc-version.txt bin/protoc-version.txt
COPY bin/python-proto-gen.sh bin/python-proto-gen.sh
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    PROTOC_VERSION=$(cat bin/protoc-version.txt) \
    && case "$(uname -m)" in \
         x86_64 | amd64) PROTOC_ARCH=x86_64 ;; \
         aarch64 | arm64) PROTOC_ARCH=aarch_64 ;; \
         *) echo "Unsupported architecture: $(uname -m)" >&2 && exit 1 ;; \
       esac \
    && curl -fsSL -o /tmp/protoc.zip "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-${PROTOC_ARCH}.zip" \
    && unzip -o /tmp/protoc.zip -d /usr/local \
    && chmod +x /usr/local/bin/protoc \
    && rm /tmp/protoc.zip \
    && bash /snapshot/install.sh pip -c amber/requirements.txt 'betterproto[compiler]' \
    && bash bin/python-proto-gen.sh

COPY LICENSE NOTICE DISCLAIMER ./
COPY licenses/ licenses/
COPY --from=python-env /tmp/python-components.json license-inputs/python.json

# Pins jar and dist-zip entry timestamps; pass the commit time
# (git log -1 --format=%ct) for a reproducible build.
ARG SOURCE_DATE_EPOCH
RUN sbt clean WorkflowExecutionService/dist "WorkflowExecutionService/licenseAssemble computing-unit-master"

# Unzip the texera binary
RUN unzip amber/target/universal/amber-*.zip -d amber/target/

# Ubuntu 24.04 rather than the 22.04 of the other images: Python workers run
# this image's python3, and 24.04's is 3.12, a version pyamber's CI tests.
FROM docker.io/library/eclipse-temurin:17-jdk-noble@sha256:53686f59c44e08ac3310d39ef9c3e3d3bb03370366d9c45802229c86fa2d8369 AS runtime

WORKDIR /texera/amber

# Python packages are installed in the python-env stage; its venv ships as is,
# so the LICENSE assembled from its package metadata describes exactly this.
ARG PACKAGE_SNAPSHOT
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    bash /snapshot/install.sh apt python3-pip python3-dev python3-venv libpq-dev
ENV PATH=/opt/venv/bin:$PATH
COPY --from=python-env /opt/venv /opt/venv

# Copy the built texera binary from the build phase
COPY --from=build /texera/amber/target/amber-* /texera/amber/
# Copy resources directories from build phase
COPY --from=build /texera/common/config/src/main/resources /texera/amber/common/config/src/main/resources
COPY --from=build /texera/amber/src/main/resources /texera/amber/src/main/resources
# Copy code for python UDF
COPY --from=build /texera/amber/src/main/python /texera/amber/src/main/python
# Copy ASF licensing files. The LICENSE and NOTICE assembled in the build
# stage from the dist's jars and the venv's packages (see
# project/licensing/README.md) describe the bundled third-party contents of
# this image; licenses/ holds the full texts the LICENSE cites.
COPY --from=build /texera/amber/target/license/computing-unit-master/LICENSE /texera/LICENSE
COPY --from=build /texera/amber/target/license/computing-unit-master/NOTICE /texera/NOTICE
COPY --from=build /texera/licenses /texera/licenses
COPY --from=build /texera/DISCLAIMER /texera/

# Dates the texera account in /etc/shadow; pass the commit time
# (git log -1 --format=%ct) for a reproducible build.
ARG SOURCE_DATE_EPOCH
RUN groupadd --system --gid 1001 texera \
 && useradd --system --uid 1001 --gid texera --home-dir /texera --no-create-home texera \
 && chown -R texera:texera /texera
USER texera

CMD ["bin/computing-unit-master"]

EXPOSE 8085
