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
description: "The Texera documentation and how to answer from it: what Texera is, installing and deploying it, signing in, the UI, datasets, sharing and access, user roles, the AI agent, notebooks, and one page per operator with its properties. Load it before you answer a question about how Texera, one of its features or an operator works or is used, or about where the user can see, find or do something: the user is in Texera, so such a question is about Texera even when it does not name it, and it asks how they do it in Texera, not for you to do it with a tool; do not answer one from memory, and do not ask first."
---

# Texera Documentation

The documentation explains Texera to the people who use it. Answer a question about Texera, one of its features or an operator from its pages.

## Reading a page

- `read_doc` with a page's path returns the page. A long page comes back as its list of sections and the start of the page: call `read_doc` again with the `offset` its last line gives to read on, or with a `section` to read that section and the sections under it.
- `read_doc` with a directory's path lists the pages and directories in it.
- A result starts with the page's path and its link on the published site.

## Rules

- Choose the pages below that can hold the answer, read them, and answer from what they say, not from memory.
- Give the link of each page you answer from, as `read_doc` returned it. Give no documentation link that `read_doc` did not return.
- When the pages you read do not answer the question, say that the documentation does not cover it.
- A question is not a request to change the workflow: do not add, modify, delete or execute an operator to answer one.

## Pages

- `overview`: what Texera is, how its frontend, engine and storage fit together, its core terms (operator, workflow, dataset), and who it is for.
- `concepts/_index`: the ideas behind Texera in outline: workflows, operators, the execution engine, the data model, the architecture.
- `getting-started/_index`: where to begin: the installation guide, then the address of a local Texera.
- `getting-started/install-texera`: the two ways to install Texera, on one machine with Docker or on Kubernetes.
- `getting-started/installing-using-docker`: installing on one machine with Docker Compose: requirements, download, launch, stop, uninstall, enabling the Texera agent with an LLM API key, changing ports and data folders, adding LLMs, troubleshooting.
- `getting-started/run-on-kubernetes`: running on a local Kubernetes with Helm: install, verify, open the UI, troubleshooting, non-root containers, encrypting traffic with Linkerd.
- `getting-started/AccessLogin`: opening Texera in the browser and signing in with the default admin account.
- `getting-started/ui-overview`: the user dashboard and its navigation bar: Workflows, Datasets, Quota, Admin.
- `getting-started/view-operator-results`: looking at operators' results on the canvas after a run: the preview card that opens when the mouse rests on an operator, pinning results in windows side by side, operators with several outputs, turning the preview off.
- `getting-started/export-workflow-to-python`: exporting a workflow as a pandas script with the toolbar's export as Python script button, what the downloaded zip holds, and running the script on your own computer.
- `tutorials/_index`: what a tutorial is made of. The tutorials themselves are the `tutorials/` pages that follow.
- `tutorials/guide-for-how-to-use-texera`: first use: signing in, the dashboard, and the workflow workspace (operator menu, canvas, property editor, result panel).
- `tutorials/create-dataset-upload-data`: creating a dataset, uploading a CSV file to it, then reading, filtering and aggregating the file in a workflow.
- `tutorials/guide-to-use-python-udf`: the Python UDF operator: its editor, its life cycle, the tuple, table and batch APIs, schemas, ports.
- `tutorials/guide-to-enable-llm-agent`: enabling the Texera agent when Texera runs from source: LiteLLM, API keys, configuration.
- `tutorials/migrate-jupyter-notebook`: turning a Jupyter notebook into a workflow, with a worked example.
- `examples/_index`: the kinds of example workflows, and how to run one.
- `security/_index`: the security model: resources and access to them (READ, WRITE), user roles (INACTIVE, RESTRICTED, REGULAR, ADMIN), computing units, what is not guaranteed, reporting a vulnerability.
- `reference/_index`: what the reference section is for. Apart from the operator pages its pages are empty for now: `reference/configuration`, `reference/engine`, `reference/frontend`, `reference/project-structure`, `reference/storage`.

## Operator pages

Each operator has a page of its own, with its properties and its ports, in a directory under `reference/operators/` or in a sub-directory of one. The operator pages are not listed here: call `read_doc` on a directory to list them.

- `reference/operators/data-input/`: reading CSV, JSONL, Arrow and other files, listing the files of a dataset, text typed in by hand.
- `reference/operators/database-connector/`: reading from MySQL, PostgreSQL and AsterixDB.
- `reference/operators/search/`: keyword, substring, regular expression and dictionary matching.
- `reference/operators/data-cleaning/`: filter, projection, distinct, limit, type casting, and in sub-directories join, set, aggregate and sort.
- `reference/operators/machine-learning/`: scikit-learn training, prediction and testing, Hugging Face models, a scorer, all in sub-directories.
- `reference/operators/utilities/`: sampling, split, unnest string.
- `reference/operators/external-api/`: Reddit search, Twitter search, URL fetcher.
- `reference/operators/user-defined-functions/`: the Python, Java and R UDF operators, in sub-directories.
- `reference/operators/visualization/`: charts, tables, maps and viewers for HTML, images and URLs, most of them in sub-directories: basic, statistical, scientific, financial, media, advanced.
- `reference/operators/control-block/`: If and Sleep.
- `reference/operators/parameters/`: the parameter sets of the KNN and SVM operators of advanced scikit-learn.
- `reference/operators/_index`: every category with the number of operators in it.
- `reference/operators/output-modes`: the three modes an operator page gives for an output port: set snapshot, delta updates, single snapshot.
