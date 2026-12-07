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

---
title: Architecture
description: The services and storage systems of a Texera deployment, and how they fit together.
weight: 10
---

![Texera architecture: a gateway in front of the services and the computing unit pool, with the storage systems below](architecture.drawio.svg)

A Texera deployment has three layers.

1. **Gateway:** the single entry point for the browser.
2. **Services and computing units:** the services answer requests, and the computing units execute workflows.
3. **Storage:** the databases and the object store that keep the data.

In the diagram, a box with a solid border is a deployment that is always running, and a box with a dashed border is a computing unit, which is created on demand. In the Storage section, a cylinder inside PostgreSQL is a database, a bucket inside RustFS is a bucket of the object store, and a cylinder below a storage system is the volume that keeps its data. The arrows show which part calls which.

## Gateway

The gateway forwards each request to a service by its path. For example, `/api/dataset` goes to the File Service and `/api/compile` goes to the Workflow Compiling Service.

Requests for a computing unit, such as the WebSocket of an execution, go to that unit. On Kubernetes, the gateway first asks the Access Control Service whether the user may use the unit.

## Services and Computing Units

Each box in the Services section is one deployment. The diagram groups the services by what they are for: resources, workflow editing, and AI and execution. The table lists them in the same order.

| Service | Code | What it does |
|---|---|---|
| Dashboard Service | `amber/` (`TexeraWebApplication`) | Serves the web UI. Handles sign-in and community resources such as users, workflows and projects. |
| File Service | `file-service/` | Manages datasets and models: their files, versions and access. |
| Result Service | `result-service/` | Serves the results of executions, so they can be read without a computing unit. |
| Config Service | `config-service/` | Serves the system configuration to the web UI. |
| Workflow Compiling Service | `workflow-compiling-service/` | Checks a workflow while it is edited: propagates schemas and reports errors. |
| Shared Editing Service | `bin/y-websocket-server/` | Keeps a workflow in sync between the users who edit it together. |
| Python Language Service | `bin/pylsp/` | Gives code completion and error checks in the Python UDF editor. |
| Notebook Migration Service | `notebook-migration-service/` | Backs the tool that migrates a Jupyter notebook to a workflow, including the JupyterLab that the tool shows. |
| Agent Service | `agent-service/` | Hosts the LLM agents that build and edit workflows with the user. |
| LiteLLM | Third party | Proxies LLM requests to the model providers. |
| Access Control Service | `access-control-service/` | Authorizes requests to computing units, and passes LLM requests on to LiteLLM. |
| Computing Unit Managing Service | `computing-unit-managing-service/` | Creates and terminates computing units, and manages access to them. |
| Computing unit | `amber/` (`ComputingUnitMaster`, `ComputingUnitWorker`) | Executes workflows with the Amber engine. |

The dashed boxes are computing units. On Kubernetes they are not fixed deployments: users create them on demand, and they live in the computing unit pool.

## Storage

| System | What it keeps |
|---|---|
| PostgreSQL | One server with several databases. The diagram shows the three main ones: the Texera database, which holds community resources and access control, the metadata of lakeFS, and the catalog data of Lakekeeper. LiteLLM also keeps its keys and usage there. |
| lakeFS | The versions of datasets and models. The files are in the object store. |
| Lakekeeper | The Iceberg catalog. Its tables hold what executions produce: results, console messages and statistics. The table files are in the object store. |
| RustFS | The S3-compatible object store. The diagram shows its two main buckets: one holds the dataset and model files, and one holds the Iceberg tables. A third bucket holds the large binary values that executions produce. |

PostgreSQL and RustFS keep their data on persistent volumes. lakeFS and Lakekeeper have no volume of their own: they keep their data in PostgreSQL and RustFS.

## Deployments

Texera runs on Kubernetes, from the Helm chart in [`bin/k8s/`](https://github.com/apache/texera/tree/main/bin/k8s), or on a single node, from the Docker Compose file in [`bin/single-node/`](https://github.com/apache/texera/tree/main/bin/single-node). The diagram covers both, with these differences.

1. **Gateway:** [Envoy Gateway](https://gateway.envoyproxy.io/) on Kubernetes, [Nginx](https://nginx.org/) on a single node.
2. **Computing units:** a single node has one computing unit that is always on, instead of a pool.
3. **Kubernetes only:** the Shared Editing Service and the Python Language Service.
4. **Off by default on Kubernetes:** the Notebook Migration Service.
5. **Object store:** on Kubernetes, an external S3 store such as Amazon S3 can replace RustFS.

The diagram leaves out the parts that are off by default or that belong to one service: the observability stack, the dataset mounter, and the JupyterLab pods of the Notebook Migration Service.

## Update the Diagram

The diagram is [`architecture.drawio.svg`](architecture.drawio.svg), stored beside this page. It is a draw.io editable SVG: one file that is both the picture and its draw.io source.

1. Open the file in [draw.io](https://www.drawio.com/), either the desktop app or [app.diagrams.net](https://app.diagrams.net/).
2. Edit it. To add a service, copy an existing box, so that the new box keeps the same style.
3. Save. The file stays an SVG, and this page shows the new picture.

Update the diagram and this page in the same pull request as a change that adds, removes or renames a service or a storage system.
