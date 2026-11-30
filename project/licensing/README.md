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

# Generated LICENSE and NOTICE for Scala/Java distributions

Every sbt module that builds a `JavaAppPackaging` dist (the platform services
and amber's `WorkflowExecutionService`) ships a LICENSE and NOTICE generated
from the jars the dist actually bundles. Nothing is committed per module, and
a dependency update needs no manual LICENSE/NOTICE edit. This is an sbt port
of the hyracks `license-automation-plugin` that Apache AsterixDB uses.

```
dist lib/ jars ──► POM <licenses> ──► licenses.conf ──► templates/*.ftl ──► target/license/{LICENSE,NOTICE}
               └─► embedded META-INF/NOTICE* ─────────────────────────────┘        │
                                                                                   └─► dist zip, Docker images
```

| Piece | Where |
| --- | --- |
| Canonical licenses, overrides, vendored sources | [`licenses.conf`](licenses.conf) |
| Output layout (FreeMarker) | [`templates/`](templates) |
| sbt plugin and engine | [`project/src/main/scala/org/apache/texera/sbt/license`](../src/main/scala/org/apache/texera/sbt/license) |
| Its tests | `sbt "reload plugins" test` |

## Tasks

| Task | Does |
| --- | --- |
| `<Project>/licenseGenerate` | Writes `<module>/target/license/LICENSE` and `NOTICE`. Runs as part of `<Project>/dist`. |
| `<Project>/licenseCheck` | Only resolves licenses; fails on the same problems. |

## How a jar's license is decided

1. An `overrides` entry matching the jar, if any.
2. Otherwise the POM's declared licenses, in declaration order: the first one
   that matches a license in `licenses.conf` (by URL, ignoring scheme, `www.`,
   a trailing slash and extension; then by name, ignoring case) and is not ASF
   category X. Several POM entries can mean a choice or the licenses of bundled
   pieces, so order (the project's own license comes first) decides, as in the
   hyracks plugin.

NOTICE: each distinct NOTICE embedded in a bundled jar, under a version-less
heading, so a version bump that leaves the upstream text unchanged changes
nothing. (This is the former `bin/licensing/generate_notice_binary.py`, ported
with byte-identical output.)

## When the build fails

The dist build fails, naming the jar, when its license cannot be decided:

| Message | What to do |
| --- | --- |
| *no configured license matches the POM's license(s)* | If it is a known license under a new URL or name, add that to the license's `urls`/`names`. If the POM is vague or wrong (a bare "BSD", a project page), read the project's actual license and add an `overrides` entry with a `reason`. |
| *the POM declares no license* | Same: review and add an `overrides` entry. |
| *only available under …, which the ASF does not allow* | Category X: the dependency may not be bundled. Remove or replace it. |
| *bundled, but not a managed dependency* | An unmanaged jar landed in `lib/`; make it a managed dependency. |

A warning that an override is *redundant* means the POM now resolves to the
same license on its own; delete the override.

Prefer a URL or name alias only when it is exactly the license (the Go license
*is* BSD-3-Clause). Use an override when one URL covers several licenses (for
example `opensource.org/licenses/bsd-license.php`, used for both BSD variants).

## Not covered here

Python packages (`amber/LICENSE-binary-python`), npm bundles
(`frontend/LICENSE-binary`, `agent-service/LICENSE-binary`) and the Jupyter
image stay hand-maintained and are checked by `bin/licensing/check_binary_deps.py`.
Images that combine them with a Scala dist merge the files with
`bin/licensing/concat_license_binary.py`, so section headings in
`licenses.conf` must stay in step with those files.
