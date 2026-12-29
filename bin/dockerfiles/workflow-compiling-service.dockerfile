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
COPY workflow-compiling-service/ workflow-compiling-service/
COPY project/ project/
COPY build.sbt build.sbt
COPY .jvmopts .jvmopts

# Update system and install dependencies
ARG PACKAGE_SNAPSHOT
RUN --mount=type=bind,source=bin/dockerfiles/snapshot,target=/snapshot \
    bash /snapshot/install.sh apt netcat-openbsd unzip libpq-dev

COPY LICENSE NOTICE DISCLAIMER ./
COPY licenses/ licenses/

# Pins jar and dist-zip entry timestamps; pass the commit time
# (git log -1 --format=%ct) for a reproducible build.
ARG SOURCE_DATE_EPOCH
RUN sbt clean WorkflowCompilingService/dist

# Unzip the texera binary
RUN unzip workflow-compiling-service/target/universal/workflow-compiling-service-*.zip -d target/

<<<<<<< HEAD
FROM docker.io/library/eclipse-temurin:17-jre-jammy@sha256:97137382c6f0c30427d9b7c44ad8b2d55ac823b0768c171d81a643ed219023c5 AS runtime
=======
FROM docker.io/library/eclipse-temurin:17-jdk-jammy@sha256:8fa8154a51eb54bcc7d2579576ed1003beeb81e1efd6b9b2e2bee92d3e42ece3 AS runtime
>>>>>>> 74209e174 (chore(ci, pkg): bump base image version pins (#9788))

WORKDIR /texera

# Copy the built texera binary from the build phase
COPY --from=build /texera/target/workflow-compiling-service-* /texera/
# Copy resources directories from build phase
COPY --from=build /texera/common/config/src/main/resources /texera/common/config/src/main/resources
COPY --from=build /texera/workflow-compiling-service/src/main/resources /texera/workflow-compiling-service/src/main/resources
# Copy ASF licensing files. LICENSE-binary and NOTICE-binary describe the
# bundled third-party contents of this image and ship as /texera/LICENSE
# and /texera/NOTICE; licenses/ holds the per-license full texts referenced
# by LICENSE-binary.
COPY --from=build /texera/workflow-compiling-service/LICENSE-binary /texera/LICENSE
COPY --from=build /texera/workflow-compiling-service/NOTICE-binary /texera/NOTICE
COPY --from=build /texera/licenses /texera/licenses
COPY --from=build /texera/DISCLAIMER /texera/

# Dates the texera account in /etc/shadow; pass the commit time
# (git log -1 --format=%ct) for a reproducible build.
ARG SOURCE_DATE_EPOCH
RUN groupadd --system --gid 1001 texera \
 && useradd --system --uid 1001 --gid texera --home-dir /texera --no-create-home texera \
 && chown -R texera:texera /texera
USER texera

CMD ["bin/workflow-compiling-service"]

EXPOSE 9090