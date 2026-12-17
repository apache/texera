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

"""Tests for concat_license_binary that need a fresh interpreter.

Run via:
    python3 -m unittest discover -s bin/licensing -p "test_concat_license_binary.py"
"""
from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "concat_license_binary.py"
REPO_ROOT = SCRIPT.parents[2]

LICENSE_BINARY = """Apache License header
================================================================================
THIRD-PARTY COMPONENTS
================================================================================
Preamble.

--------------------------------------------------------------------------------
Dependencies under the MIT License
--------------------------------------------------------------------------------
React / npm packages:
  - café-über@1.0.0
"""


def run(*args: str) -> subprocess.CompletedProcess:
    # An open() or read_text() with no encoding raises here instead of using the locale's.
    return subprocess.run(
        [sys.executable, "-X", "warn_default_encoding", "-W", "error::EncodingWarning", str(SCRIPT), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


class EveryFileIsReadAndWrittenAsUtf8(unittest.TestCase):
    def test_merges_the_web_application_inputs(self):
        inputs = ["amber/LICENSE-binary-java", "frontend/LICENSE-binary", "frontend-react/LICENSE-binary"]
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "combined"
            result = run(str(out), *(str(REPO_ROOT / p) for p in inputs))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("React / npm packages:", out.read_text(encoding="utf-8"))

    def test_keeps_non_ascii_entries_intact(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "LICENSE-binary"
            source.write_bytes(LICENSE_BINARY.encode("utf-8"))
            out = Path(tmp) / "combined"
            result = run(str(out), str(source))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("  - café-über@1.0.0", out.read_bytes().decode("utf-8"))


if __name__ == "__main__":
    unittest.main()
