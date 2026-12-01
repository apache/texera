#!/usr/bin/env python3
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

"""Write a component inventory of the Python distributions installed in the
running interpreter's environment, for the license automation in
project/licensing (see its README).

Run it with the interpreter whose packages ship, after installing them:

  /opt/venv/bin/python -I bin/licensing/collect_python_components.py > python.json

Stdlib only. For each distribution it records the licenses its metadata
declares, most authoritative first:
  1. License-Expression (PEP 639), an SPDX expression;
  2. "License ::" trove classifiers;
  3. the License field, when it is a short name rather than a license text.
and the text of any NOTICE file it ships among its license files.

--exclude drops distributions by name (the installer itself, for example).
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from importlib import metadata

# A License field longer than this, or spanning lines, is a license text, not a name.
MAX_LICENSE_NAME = 80
NOTICE_NAME = re.compile(r"(^|/)NOTICE[^/]*$", re.IGNORECASE)
# Never part of what ships: the installer and its bootstrap.
DEFAULT_EXCLUDES = {"pip", "setuptools", "wheel"}


def canonical_name(name: str) -> str:
    """PEP 503 normalization: case-insensitive, runs of -_. are equal."""
    return re.sub(r"[-_.]+", "-", name).lower()


def declared_licenses(meta) -> list[dict]:
    licenses: list[dict] = []
    expression = meta.get("License-Expression")
    if expression and expression.strip():
        licenses.append({"name": expression.strip(), "expression": True})
    for classifier in meta.get_all("Classifier") or []:
        parts = [p.strip() for p in classifier.split("::")]
        if parts[0] == "License" and len(parts) > 1:
            name = parts[-1]
            if name not in ("OSI Approved", "Other/Proprietary License"):
                licenses.append({"name": name})
    field = (meta.get("License") or "").strip()
    if field and "\n" not in field and len(field) <= MAX_LICENSE_NAME and field.upper() != "UNKNOWN":
        licenses.append({"name": field})
    return licenses


def notice_text(dist) -> str | None:
    """The distribution's NOTICE files among its recorded files, joined."""
    pieces = []
    for f in sorted(dist.files or [], key=str):
        if NOTICE_NAME.search(str(f)) and ".dist-info/" in str(f).replace("\\", "/"):
            try:
                text = f.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError):
                continue
            text = text.replace("\r\n", "\n").replace("\r", "\n").strip()
            if text:
                pieces.append(text)
    return "\n\n".join(pieces) or None


def collect(excludes: set[str]) -> list[dict]:
    seen: dict[str, dict] = {}
    for dist in metadata.distributions():
        name = dist.metadata["Name"]
        if not name or canonical_name(name) in excludes:
            continue
        key = canonical_name(name)
        if key in seen:  # the same distribution on the path twice: first one wins, as for imports
            continue
        component = {
            "name": name,
            "version": dist.version,
            "licenses": declared_licenses(dist.metadata),
        }
        notice = notice_text(dist)
        if notice:
            component["notice"] = notice
        seen[key] = component
    return sorted(seen.values(), key=lambda c: canonical_name(c["name"]))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--exclude", action="append", default=[], help="distribution name to leave out")
    args = ap.parse_args()
    excludes = {canonical_name(n) for n in DEFAULT_EXCLUDES | set(args.exclude)}
    inventory = {"ecosystem": "pypi", "components": collect(excludes)}
    json.dump(inventory, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
