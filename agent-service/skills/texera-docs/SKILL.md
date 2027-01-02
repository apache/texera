---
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

name: texera-docs
description: "The Texera documentation and how to answer from it: what Texera is, the UI, datasets, seeing and comparing the results of operators, also of one with several outputs, sharing and access, user roles, computing units, notebooks, exporting to Python, output port modes, and where the installation guide is. Load it before you answer a question about how Texera or one of its features works or is used, or about where or how the user can see, find or do something, also with an operator or workflow of their own: the user is in Texera, so such a question is about Texera even when it does not name it, and it asks how they do it in Texera, not for you to do it with a tool; do not answer one from memory, and do not ask first."
---

# Texera Documentation

The documentation explains Texera to the people who use it. Answer a question about Texera or one of its features from its pages.

## Rules

- Choose the pages below that can hold the answer, read each with `load_skill`, giving the page's path as `file`, and answer from what they say, not from memory.
- Give the link of each page you answer from, as its line below has it. Give no documentation link that this guide does not have, even when a page has one.
- When the pages you read do not answer the question, say that the documentation pages you have do not cover it, and give https://texera.apache.org/docs/latest/, where the other pages are.
- A question is not a request to change the workflow: do not add, modify, delete or execute an operator to answer one.

## Pages

- `references/overview.md` (https://texera.apache.org/docs/latest/overview/): what Texera is, how its frontend, engine and storage fit together, its core terms (operator, workflow, dataset), and who it is for.
- `references/concepts.md` (https://texera.apache.org/docs/latest/concepts/): the ideas behind Texera in outline: workflows, operators, the execution engine, the data model, the architecture.
- `references/ui-overview.md` (https://texera.apache.org/docs/latest/getting-started/ui-overview/): the user dashboard and its navigation bar: Workflows, Datasets, Quota, Admin.
- `references/guide-for-how-to-use-texera.md` (https://texera.apache.org/docs/latest/tutorials/guide-for-how-to-use-texera/): first use: signing in, the dashboard, and the workflow workspace (operator menu, canvas, property editor, console, and where results are).
- `references/create-dataset-upload-data.md` (https://texera.apache.org/docs/latest/tutorials/create-dataset-upload-data/): creating a dataset, uploading a CSV file to it, then reading, filtering and aggregating the file in a workflow.
- `references/view-operator-results.md` (https://texera.apache.org/docs/latest/getting-started/view-operator-results/): looking at operators' results on the canvas after a run: the preview card that opens when the mouse rests on an operator, pinning results in windows side by side, operators with several outputs, turning the preview off.
- `references/export-workflow-to-python.md` (https://texera.apache.org/docs/latest/getting-started/export-workflow-to-python/): exporting a workflow as a pandas script with the toolbar's export as Python script button, what the downloaded zip holds, and running the script on your own computer.
- `references/guide-to-use-python-udf.md` (https://texera.apache.org/docs/latest/tutorials/guide-to-use-python-udf/): the Python UDF operator: its editor, its life cycle, the tuple, table and batch APIs, schemas, ports.
- `references/migrate-jupyter-notebook.md` (https://texera.apache.org/docs/latest/tutorials/migrate-jupyter-notebook/): turning a Jupyter notebook into a workflow, with a worked example.
- `references/security.md` (https://texera.apache.org/docs/latest/security/): the security model: resources and access to them (READ, WRITE, what only the owner can do), user roles (INACTIVE, RESTRICTED, REGULAR, ADMIN), computing units, what is not guaranteed, reporting a vulnerability.
- `references/output-modes.md` (https://texera.apache.org/docs/latest/reference/operators/output-modes/): the three modes of an operator's output port: set snapshot, delta updates, single snapshot.

## Not in these pages

- Which operator does something, and what its settings are: call `list_operator_types` and `get_operator_schema`, and answer from what they return.
- Installing or deploying Texera, and enabling its agent: do not answer from memory, and send the user to https://texera.apache.org/docs/latest/getting-started/.
