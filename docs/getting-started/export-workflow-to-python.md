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
title: "Export a Workflow as Python"
date: 2026-12-04
weight: 90
description: >
  Turn a workflow into a pandas script and run it on your own computer.
categories: [Texera]
tags: [workflow, python, export]
---

{{% pageinfo %}}
Build and test a workflow in Texera, then take it with you as a plain Python script.
{{% /pageinfo %}}

Watch the [video tutorial](https://www.youtube.com/watch?v=XbceU_G-Qno) for the example at the end of this page.

## Export the script

1. Open the workflow in the workspace.
2. Click the **export as Python script** button in the toolbar. Its icon is `</>`.
3. A window shows the script, with one block of code for each operator.
4. Click the download button to save the script as a zip. The zip is named after the workflow.

The button is disabled while the workflow is empty or the canvas reports an error. Fix the error first.

## What is in the zip

| File | What it is |
|---|---|
| `script.py` | The workflow as pandas code. Run this file. |
| `texera_helpers.py` | Small functions the script imports. Keep it in the same folder as `script.py`. |

The zip does not contain your data. The script reads each input file by its file name from the folder it runs in. If the window says to save a file under another name, use that name.

## Run it on your computer

You need Python 3 and pandas. A script that uses other libraries, such as scikit-learn, imports them at the top of `script.py`, so install those too.

1. Unzip the file.
2. Put your data files next to `script.py`. You can download them from the dataset page in Texera.
3. Open a terminal in that folder and install pandas, for example in a virtual environment:

```shell
python3 -m venv .venv
source .venv/bin/activate
pip install pandas
```

4. Run the script:

```shell
python script.py
```

The script prints the result of each operator at the end of the workflow. The rows match what Texera shows for the same input.

## Example

This workflow has five operators. CSV File Scan reads the Iris dataset. Filter keeps the flowers with a sepal length above 5. Projection keeps the `species` and `petal_length` columns. Aggregate averages the petal length by species. Sort puts the longest petals first.

Running the exported script prints:

```text
[Sort] df5:
      species  avg_petal_length
2   virginica          5.573469
1  versicolor          4.317021
0      setosa          1.509091
```

The Iris dataset is from Fisher (1936), available from the UCI Machine Learning Repository.
