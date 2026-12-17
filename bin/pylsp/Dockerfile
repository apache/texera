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

# Use an official Python runtime as a parent image
FROM docker.io/library/python:3.12.16-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

# Set the working directory in the container
WORKDIR /usr/src/app

# Install pylsp
RUN pip install python-lsp-server[all]==1.14.0 python-lsp-server[websockets] pylint==4.0.6
RUN apt update
RUN apt install -y htop
RUN apt update && apt install -y --no-install-recommends bash htop

# Copy the bash script into the container
COPY run_pylsp.sh /usr/src/app/run_pylsp.sh

# Make the script executable
RUN chmod +x /usr/src/app/run_pylsp.sh

# Set the entrypoint to the script
ENTRYPOINT ["/usr/bin/env", "bash", "/usr/src/app/run_pylsp.sh"]

# Run pylsp on container startup
# ENTRYPOINT ["pylsp", "--ws", "--port", "3000", "--verbose", "--check-parent-process"]
