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

# AGENTS.md — frontend-react

Scoped agent rules for `frontend-react/`. Loaded automatically on top of the repo-root [`AGENTS.md`](../AGENTS.md).

**Start at [`README.md`](README.md)** for the stack, setup, common commands, the purpose of every file, and the conventions (where code goes, naming, testing, configuration, dependencies). The conventions are written there once. This file only carries what is not already in the README.

## Working with the conventions

- **Follow them for every new file**: its folder, its name, and a spec next to it.
- **When the README has no rule for a case**, follow the closest existing file and add the rule to the README in the same PR.
- **When a convention changes**, change the README and every file it affects in the same PR.
- **Before adding or removing a config setting**, measure what it changes: run the checks with and without it.

## Before finishing a change

Run the checks under "Before opening a PR" in the README from `frontend-react/`, and list the commands you ran under "How was this PR tested?".

## Pointers

- **Repo-wide rules** ("Tests come first", the issue and PR flow, commit naming with scope `frontend-react`): [`../AGENTS.md`](../AGENTS.md).
- **The Angular UI** that this app replaces page by page: [`../frontend/README.md`](../frontend/README.md).
