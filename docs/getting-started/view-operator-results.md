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
title: "View the Results of Several Operators"
date: 2026-12-09
weight: 85
description: >
  Preview an operator's result on the canvas, and pin several results side by side.
categories: [Texera]
tags: [workflow, result, ui]
---

{{% pageinfo %}}
After a run, look at each operator's result right next to it on the canvas, several at a time.
{{% /pageinfo %}}

Watch the [video tutorial](https://www.youtube.com/watch?v=ZSKebIr2IU4) for the example at the end of this page.

## Preview a result

Run the workflow. Then rest the mouse on an operator for half a second. A card opens beside it.

The card shows:

| Part | What it says |
|---|---|
| Title | The operator's name. |
| Summary | How many rows and columns the result has, for example `150 rows · 5 columns`. |
| Table | The first 5 rows and the first 6 columns. A long cell is cut short; rest the mouse on it to read all of it. |

A chart operator's card says `chart`. An operator that failed says `failed` and shows its error.

If the card says `no result`, the run did not keep that operator's result. Texera keeps the result of the operators at the end of the workflow and of the operators whose eye icon is on. To turn the eye icon on, right-click the operator and choose **view result**, then run again.

In the **Form View**, results show as cards on the page instead.

## Pin a result

Click **Pin** on the card. The result opens in a window beside the operator, with a line joining them.

In a pinned window you can:

- Page through the whole result with the page numbers below the table.
- Read each column's statistics, such as **Min**, **Max** and **Non-Null Count**, under its name.
- Find a column by name with **Search Columns**, and see the rest of a wide table with **Previous Columns** and **Next Columns**.
- Click a row to see all of its values in **Row Details**.
- Drag the window by its title bar, and resize it from its corner.
- Move the operator. The window moves with it.
- Close it with the **×** in its title bar.

Pin as many operators as you like, and compare their results side by side. A chart operator's window shows the chart.

## Operators with two outputs

Some operators send rows to more than one output, such as Split. The card shows the first output and says so, for example `117 rows · 5 columns · first of 2 outputs`.

The pinned window has a tab for each output, named `Output 1`, `Output 2` and so on. Click a tab to see that output's rows.

Every tab updates while the workflow runs.

## Turn the preview off

Click **Layers** in the toolbar and uncheck **Result preview**. Resting the mouse on an operator then opens nothing. The preview is also off while the heat-map is on.

You can still pin a result: right-click the operator and choose **pin result**.

## Come back to your results

When you open a workflow again, you see the results of your latest run, even if its computing unit was terminated. A new run replaces them.

Terminating a Kubernetes computing unit keeps the results. A computing unit that keeps running clears them about 30 seconds after the run has ended and everyone has closed the workflow.

## The console

The panel at the bottom of the workspace now holds only the console. Results are on the canvas.

When no operator is selected, the console shows the messages of every operator. Each message names its operator. Click an operator to see its messages alone. The console then says `Showing:` and the operator's name. Click the **×** beside it to see every operator again.

## Example

This workflow has four operators. CSV File Scan reads the Iris dataset. Split sends about 80% of the rows to its first output and the rest to its second. Aggregate averages the petal length of the first output by species. Python UDF prints one line for each species.

Before you run it, right-click CSV File Scan, Split and Aggregate, and choose **view result** on each, so that the run keeps their results.

1. Run the workflow.
2. Rest the mouse on CSV File Scan. The card shows the first 5 flowers out of 150.
3. Click **Pin** on the card. Drag the window below the operator, and go to page 2.
4. Pin Aggregate. Its window shows the average petal length of each species.
5. Rest the mouse on Split. The card says `117 rows · 5 columns · first of 2 outputs`. Pin it, and click `Output 2` to see the other 33 rows.
6. Close the window of CSV File Scan. Uncheck **Layers** > **Result preview**, then right-click CSV File Scan and choose **pin result**.
7. Close the windows and open the console from the bottom left of the workspace. It shows the three lines Python UDF printed. Click Python UDF to see its messages alone.

The Iris dataset is from Fisher (1936), available from the UCI Machine Learning Repository.
