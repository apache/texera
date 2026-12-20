<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Kubernetes Deployment

Refer to https://github.com/Texera/texera/wiki/Install-Texera for details.

## Integration test

[`tests/integration/run_k3d_integration_test.sh`](tests/integration/run_k3d_integration_test.sh)
deploys this chart to a throwaway k3d cluster and runs a workflow on it, with the published
`latest` images or, after [`build_images.sh`](tests/integration/build_images.sh), with images of
your checkout.

CI runs it every night on the images it has just built, not on pull requests. When it fails twice
in a row, the same run bisects the commits since the last night it passed
([`bisect_failure.sh`](tests/integration/bisect_failure.sh)) and files an issue labeled
`k8s-integration-failure` that mentions the author of the breaking commit. If the images did not
build, the issue is labeled `k8s-integration-not-run` instead. Both close themselves.

To test a branch or bisect by hand, start the `K8s integration test` workflow manually.
