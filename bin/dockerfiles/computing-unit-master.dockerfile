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

FROM docker.io/sbtscala/scala-sbt:eclipse-temurin-17.0.21_9_1.13.1_2.13.18@sha256:b309b0b3ca79b88ecd533f6acd49e83a4f7e234d68403c2574a82e3b249adc13 AS build

# Set working directory
WORKDIR /texera

# Copy modules for building the service
COPY common/ common/
COPY amber/ amber/
COPY project/ project/
COPY build.sbt build.sbt
COPY .jvmopts .jvmopts

# python3-minimal is needed by bin/licensing/concat_license_binary.py;
# python3-venv hosts the betterproto plugin; unzip + curl fetch protoc.
ARG PACKAGE_SNAPSHOT
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    bash /snapshot/install.sh apt netcat-openbsd unzip curl libpq-dev python3-minimal python3-venv

# Install protoc (version pinned in bin/protoc-version.txt) and the
# betterproto plugin (version pinned via amber/requirements.txt as a
# pip constraint, so the runtime base `betterproto` and the build-time
# `betterproto[compiler]` stay in lockstep), then regenerate
# amber/src/main/python/proto/ before `sbt dist`.
COPY bin/protoc-version.txt bin/protoc-version.txt
COPY bin/python-proto-gen.sh bin/python-proto-gen.sh
# The distribution's python3 is externally managed (PEP 668), so the betterproto
# compiler goes into a venv, whose bin/ leads PATH for python-proto-gen.sh.
ENV PATH=/opt/venv/bin:$PATH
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
    && /usr/bin/python3 -m venv /opt/venv \
    && bash /snapshot/install.sh pip -c amber/requirements.txt 'betterproto[compiler]' \
    && bash bin/python-proto-gen.sh

COPY LICENSE NOTICE DISCLAIMER ./
COPY licenses/ licenses/
COPY bin/licensing/ bin/licensing/

# Pins jar and dist-zip entry timestamps; pass the commit time
# (git log -1 --format=%ct) for a reproducible build.
ARG SOURCE_DATE_EPOCH
RUN sbt clean WorkflowExecutionService/dist

# Unzip the texera binary
RUN unzip amber/target/universal/amber-*.zip -d amber/target/

# Merge per-aspect LICENSE-binary files (java jars + python packages) into
# a single LICENSE-binary-combined keyed by license group, for the runtime
# image. Per-license-group merge keeps Scala/Java jars and Python packages
# inside the same Apache-2.0 / MIT / BSD / ... section instead of stacking
# the inputs end-to-end.
RUN python3 bin/licensing/concat_license_binary.py amber/LICENSE-binary-combined \
        amber/LICENSE-binary-java \
        amber/LICENSE-binary-python

# Ubuntu 24.04 rather than the 22.04 of the other images: Python workers run
# this image's python3, and 24.04's is 3.12, a version pyamber's CI tests.
FROM docker.io/library/eclipse-temurin:17-jdk-noble@sha256:f9a65c54cb51acb700c44ee0f36deb5e9219ab69d89ef29d5c4cd2c285d65d93 AS runtime

WORKDIR /texera/amber

COPY --from=build /texera/amber/requirements.txt /tmp/requirements.txt
COPY --from=build /texera/amber/operator-requirements.txt /tmp/operator-requirements.txt

# Install Python runtime dependencies
ARG PACKAGE_SNAPSHOT
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    bash /snapshot/install.sh apt python3-pip python3-dev python3-venv libpq-dev

# Install Python packages into a venv, as 24.04's python3 is externally managed
# (PEP 668). Its bin/ leads PATH, so the venv's is the `python3` that runs
# Python workers and creates PVEs when python.path in udf.conf (UDF_PYTHON_PATH)
# is unset. It is created in this layer so the pip upgrade removes the pip it
# is seeded with, whose .pyc files are not byte-compiled reproducibly.
#
# setuptools is uninstalled at the end: every release since 71.0 vendors
# autocommand, which is LGPL-3.0 (ASF Category X, #9974). torch lists it as
# a dependency but only uses it to build C++ extensions. Without it,
# torch.compile's default (inductor) backend fails; backend="aot_eager" works.
ENV PATH=/opt/venv/bin:$PATH
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    /usr/bin/python3 -m venv /opt/venv \
 && bash /snapshot/install.sh pip --upgrade wheel \
 && bash /snapshot/install.sh pip-requirements /tmp/requirements.txt \
 && bash /snapshot/install.sh pip-requirements /tmp/operator-requirements.txt \
 && python3 -m pip uninstall -y setuptools \
 && ! python3 -c 'import setuptools'

# Copy the built texera binary from the build phase
COPY --from=build /texera/amber/target/amber-* /texera/amber/
# Copy resources directories from build phase
COPY --from=build /texera/common/config/src/main/resources /texera/amber/common/config/src/main/resources
COPY --from=build /texera/amber/src/main/resources /texera/amber/src/main/resources
# Copy code for python UDF
COPY --from=build /texera/amber/src/main/python /texera/amber/src/main/python
# Copy ASF licensing files. LICENSE-binary and NOTICE-binary describe the
# bundled third-party contents of this image and ship as /texera/LICENSE
# and /texera/NOTICE; licenses/ holds the per-license full texts referenced
# by LICENSE-binary.
COPY --from=build /texera/amber/LICENSE-binary-combined /texera/LICENSE
COPY --from=build /texera/amber/NOTICE-binary /texera/NOTICE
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
