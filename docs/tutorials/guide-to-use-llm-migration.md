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
title: "Guide to Use the LLM Migration Tool"
date: 2026-12-07
weight: 50
description: >
  Turn an existing notebook, script or project folder into a Texera workflow with one upload.
categories: [Texera]
tags: [workflow, migration, llm, jupyter, python, r]
---

{{% pageinfo %}}
Upload the code you already have. An LLM writes the equivalent Texera workflow, and the original
stays open beside it so you can check operator against source.
{{% /pageinfo %}}

The LLM migration tool converts Python and R code into a Texera workflow. It accepts a Jupyter
notebook, a single script, or a whole project folder. When it finishes, Texera opens the generated
workflow with your original code in a side panel, and clicking either side highlights the matching
part of the other.

## Before you start

The tool is off by default. An administrator turns it on in `gui.conf`, or with the matching
environment variables:

| Setting | Environment variable | What it controls |
|---|---|---|
| `python-notebook-migration-enabled` | `GUI_WORKFLOW_WORKSPACE_PYTHON_NOTEBOOK_MIGRATION_ENABLED` | The whole tool, including the dashboard button |
| `r-notebook-migration-enabled` | `GUI_WORKFLOW_WORKSPACE_R_NOTEBOOK_MIGRATION_ENABLED` | Whether R input is accepted as well as Python |
| `python-notebook-migration-timeout-minutes` | `GUI_WORKFLOW_WORKSPACE_PYTHON_NOTEBOOK_MIGRATION_TIMEOUT_MINUTES` | How long each LLM request may run before it is cancelled. A conversion makes two requests, so it can take up to twice this long. The default is 10 |

R workflows are built entirely from R UDF operators, so the computing unit that runs them also
needs the `texera-rudf` package installed.

## 1. Open the dialog

1. Go to your workflow list on the dashboard.
2. Click the robot button in the toolbar, next to the upload button. Hovering it shows
   "AI generate a workflow from source code".

![The AI generate button in the workflow dashboard toolbar](/docs/tutorials/llm-migration/toolbar-button.png)

The dialog **AI Generate Workflow from Source Code** opens. If you do not see the button, the tool
is not enabled on your deployment.

## 2. Choose the input type

The dialog has one tab per kind of input. Each tab shows a diagram and a short description of what
that input becomes.

![The dialog on the Jupyter Notebook tab](/docs/tutorials/llm-migration/dialog.png)

| Tab | Accepts | What the LLM does |
|---|---|---|
| Jupyter Notebook | One `.ipynb` file | Converts each cell. A switch at the top of the tab picks Python Notebook or R Notebook |
| Python File | One `.py` file | A script has no cells, so the LLM also splits it into sections and records which section became which operator |
| Python Folder | A folder of `.py` files | Joins the files into one document, each behind a heading naming its file, so logic that crosses files is followed. Code one file imports from another is copied into the operator that needs it |
| R File | One `.R` file | Same as Python File, producing R UDF operators |
| R Folder | A folder of `.R` files | Same as Python Folder, producing R UDF operators |

Click the upload button on the tab and pick your file or folder. The row next to it then names what
you picked.

Three things to know:

- **Folders must be picked with the button.** Dropping a folder does not work, because the browser
  hands over its files one at a time with no folder structure. The tool tells you this if you try.
- **Switching tabs clears your file**, since each tab accepts something different. Your chosen model
  stays.
- **The tool checks the language.** Uploading an R script under a Python tab, or a notebook whose
  kernel does not match the switch, is rejected with a message saying where it belongs. If the other
  language is disabled on your deployment, the message says that instead.

If the R tabs and the R Notebook switch are greyed out, R is not enabled here.

## 3. Pick a model

Below the tabs, **Select Model Type** lists the models your deployment exposes. Pick one. The list
is shared by every tab.

If it reads "No models available", the model list could not be fetched. Ask an administrator to
check the LLM service.

## 4. Submit and wait

**Submit** turns on once you have both a file and a model.

Conversion runs in the dialog, which shows a spinner and the elapsed time. Expect one to five
minutes depending on how much code you sent.

![The dialog while a conversion is running](/docs/tutorials/llm-migration/converting.png)

While it runs the dialog locks itself: you cannot close it, click outside it, or press Escape. Leave
the tab open. If the conversion fails, the dialog unlocks with your file and model still selected,
so you can read the error and submit again.

## 5. What you get

When conversion finishes, Texera saves the workflow to your dashboard and opens it. The workflow is
named after your source with `_GENERATED_BY_LLM` appended, and the operators are laid out
automatically.

Two things open together:

**The generated workflow**, ready to edit and run, with one exception: it does not include your
data. The LLM sees only code, so you still need to create a dataset, upload your data files to it, and
point the workflow's source operator at them.

**The Uploaded Source Code panel**, a floating window holding your original code, read only. For a
script it is shown divided into the cells the LLM chose. For a folder it shows the one file that
runs your project.

![A generated workflow beside the Uploaded Source Code panel](/docs/tutorials/llm-migration/workspace.png)

The panel opens over the canvas. Drag it by its header to put it somewhere that suits you.

## 6. Read the mapping

The panel and the canvas are linked in both directions:

- Click a cell in the panel, and every operator the LLM generated from it is highlighted on the
  canvas, along with the links between those operators.
- Click an operator on the canvas, and the panel scrolls to the cell it came from and flashes it.

![A cell selected in the panel, with the operator it produced highlighted on the canvas](/docs/tutorials/llm-migration/mapping.png)

Highlighting an operator also opens its property editor, so you can read the code the LLM wrote for
it next to the code it came from.

This is how you check the conversion. Work down the cells in order and confirm each one turned into
operators that do the same thing.

You can drag the panel by its header, minimize it with the **minus** button, and reopen it later
with the **code** button in the workspace toolbar, labelled "expand uploaded source code". That
button appears only on workflows that have source code attached.

The **trash** button deletes the stored source code for that workflow. It asks first, and it cannot
be undone. The workflow itself is untouched; only the panel and the mapping go away.

## Tips

- **Check the generated operators before you run.** The LLM is translating, not testing. Compare
  each operator against its cell using the highlight mapping.
- **Replace UDFs with native operators where you can.** A generated Python UDF that only filters or
  projects is clearer and faster as a Filter or Projection operator. Texera has more than 110
  built-in operators.
- **Start smaller if a folder fails.** A large project can exceed the timeout. Converting the entry
  point script on its own is a good way to see what the tool makes of your code.
