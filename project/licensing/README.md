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

# Generated LICENSE and NOTICE for binary distributions

Every binary distribution ships a LICENSE and NOTICE generated from what it
actually bundles: each Scala/Java dist zip, and each Docker image, which adds
Python or npm packages. Nothing is maintained by hand (except for the Jupyter
image, whose content is a third-party base image), and a dependency update needs
no LICENSE/NOTICE edit. This is an sbt port of the hyracks
`license-automation-plugin` that Apache AsterixDB uses, extended to Python and
npm metadata.

```
dist lib/ jars ────────────────► POM <licenses>, META-INF/NOTICE* ─┐
venv (python-env stage) ─ collect_python_components.py ─► JSON ────┤
frontend bundle ─ license-webpack-plugin ─► 3rdpartylicenses.json ─┼─► licenses.conf ─► templates/*.ftl ─► LICENSE, NOTICE
agent-service node_modules ─ collect-licenses.ts ─► JSON ──────────┘
```

| Piece | Where |
| --- | --- |
| Canonical licenses, overrides, vendored sources, configured notices | [`licenses.conf`](licenses.conf) |
| Output layout (FreeMarker) | [`templates/`](templates) |
| License texts each LICENSE section cites | [`licenses/`](../../licenses) |
| Release artifacts (images) and what they bundle | `licenseArtifacts` in [`amber/build.sbt`](../../amber/build.sbt) and the root [`build.sbt`](../../build.sbt) |
| sbt plugins and engine | [`project/src/main/scala/org/apache/texera/sbt/license`](../src/main/scala/org/apache/texera/sbt/license) |
| Python collector | [`bin/licensing/collect_python_components.py`](../../bin/licensing/collect_python_components.py) |
| Tests | `sbt "reload plugins" test`; `python3 -m unittest bin.licensing.test_collect_python_components` |

## Tasks

| Task | Does |
| --- | --- |
| `<Project>/licenseGenerate` | The dist zip's own LICENSE and NOTICE, in `<module>/target/license/`. Runs as part of `<Project>/dist`. |
| `<Project>/licenseAssemble <image>` | An image's LICENSE and NOTICE: the project's dist (if the image ships it) plus the inventories the artifact names, in `<module>/target/license/<image>/`. Agent-service, which ships no dist, is assembled from the root: `sbt "licenseAssemble agent-service"`. |
| `licenseCheckInventory <pypi\|npm> <file>` | Checks an inventory alone; CI runs it on the Python environment, the frontend bundle and agent-service, so a dependency change fails its PR rather than its image build. |

Each image's Dockerfile collects its inventory where the packages are installed
(the venv in a `python-env` stage that the runtime then copies as is; the
frontend build's output; agent-service's `node_modules`), puts it in
`license-inputs/`, and runs `licenseAssemble`.

## How a component's license is decided

1. An `overrides` entry matching the component, if any.
2. Otherwise its metadata: a jar's POM `<licenses>`; a Python distribution's
   PEP 639 `License-Expression`, else its `License ::` trove classifiers, else a
   short `License` field; an npm package's `license`. Declared licenses match
   `licenses.conf` by URL (ignoring scheme, `www.`, a trailing slash and
   extension), then by name (ignoring case). SPDX expressions are evaluated: a
   component under `A AND B` is listed under both, one under `A OR B` under the
   more permissive alternative. Among several declared licenses the first that
   is configured and not ASF category X wins: several POM entries can mean a
   choice or the licenses of bundled pieces, so order (the project's own comes
   first) decides, as in the hyracks plugin.

NOTICE: every distinct NOTICE that bundled components carry (jars'
`META-INF/NOTICE*`, Python distributions' NOTICE license files, npm packages'
NOTICE files), under a version-less heading so that a version bump that leaves
the upstream text unchanged changes nothing; then the `notices` configured for
components that do not carry theirs.

Components are named `group:artifact[:version]` in the configuration: Maven
coordinates for jars, `pypi:<name>` and `npm:<name>` otherwise. This project's
own content an image ships without being a package (`org.apache.texera:frontend`,
`org.apache.texera:pyamber`) is declared on the artifact, so that the
third-party code and assets inside it (`sources`) are listed.

## When the build fails

The build fails, naming the component, when its license cannot be decided:

| Message | What to do |
| --- | --- |
| *no configured license matches the declared license(s)* | If it is a known license under a new URL or name, add that to the license's `urls`/`names`. If the metadata is vague or wrong (a bare "BSD", the "BSD License" trove classifier, a project page), read the license the package actually ships and add an `overrides` entry with a `reason`. |
| *its metadata declares no license* | Same: review and add an `overrides` entry. |
| *only available under terms that include …, which the ASF does not allow* | Category X: the dependency may not be bundled. Remove or replace it. |
| *bundled, but not a managed dependency* | An unmanaged jar landed in `lib/`; make it a managed dependency. |
| *license texts … are missing from licenses/* | A newly used license: add its text under `licenses/` and its `file` in `licenses.conf`. |

A warning that an override is *redundant* means the metadata now resolves to
the same license on its own; delete the override.

Prefer a URL or name alias only when it is exactly the license (the Go license
*is* BSD-3-Clause). Use an override when one URL or name covers several licenses
(for example `opensource.org/licenses/bsd-license.php`, used for both BSD
variants). A license the ASF does not list needs a category decided by the PMC;
the configuration records why each such one is treated as it is.

## Not covered

- Base images (the JRE, Bun, the Jupyter image's base): their content is the
  base image's own distribution. `notebook-migration-service/LICENSE-binary-jupyter`
  stays hand-maintained for that reason.
- Code vendored inside a package that its metadata does not declare (pip's
  vendored libraries, native libraries in some wheels) is only covered where a
  `notices` or `sources` entry says so.
