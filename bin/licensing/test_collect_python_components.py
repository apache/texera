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

"""Unit tests for collect_python_components.

Run from the repo root:
    python3 -m unittest bin.licensing.test_collect_python_components
"""
from __future__ import annotations

import sys
import unittest
from email.message import Message
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import collect_python_components as cpc  # noqa: E402


def meta(**fields) -> Message:
    m = Message()
    for key, value in fields.items():
        for v in value if isinstance(value, list) else [value]:
            m[key.replace("_", "-")] = v
    return m


class FakeFile:
    def __init__(self, path: str, text: str | bytes):
        self.path, self.text = path, text

    def __str__(self):
        return self.path

    def read_text(self, encoding="utf-8"):
        if isinstance(self.text, bytes):
            return self.text.decode(encoding)
        return self.text


class FakeDist:
    def __init__(self, name, version, files=(), **fields):
        self.metadata = meta(Name=name, **fields)
        self.version = version
        self.files = list(files)


class DeclaredLicensesTest(unittest.TestCase):
    def test_expression_first_then_classifiers_then_short_license_field(self):
        m = meta(
            License_Expression="Apache-2.0 OR BSD-2-Clause",
            Classifier=["License :: OSI Approved :: Apache Software License", "Programming Language :: Python"],
            License="Dual License",
        )
        self.assertEqual(
            cpc.declared_licenses(m),
            [
                {"name": "Apache-2.0 OR BSD-2-Clause", "expression": True},
                {"name": "Apache Software License"},
                {"name": "Dual License"},
            ],
        )

    def test_skips_generic_classifiers(self):
        m = meta(Classifier=["License :: OSI Approved", "License :: Other/Proprietary License",
                             "License :: OSI Approved :: MIT License"])
        self.assertEqual(cpc.declared_licenses(m), [{"name": "MIT License"}])

    def test_ignores_a_license_field_that_is_a_license_text(self):
        long_text = "Copyright (c) 2005, NumPy Developers.\nAll rights reserved.\n\nRedistribution ..."
        self.assertEqual(cpc.declared_licenses(meta(License=long_text)), [])
        self.assertEqual(cpc.declared_licenses(meta(License="x" * 81)), [])
        self.assertEqual(cpc.declared_licenses(meta(License="UNKNOWN")), [])

    def test_no_license_metadata(self):
        self.assertEqual(cpc.declared_licenses(meta()), [])
        self.assertEqual(cpc.declared_licenses(meta(License_Expression="  ")), [])


class NoticeTextTest(unittest.TestCase):
    def test_joins_notice_files_in_dist_info_only(self):
        dist = FakeDist("boto3", "1.0", files=[
            FakeFile("boto3-1.0.dist-info/licenses/NOTICE", "AWS SDK\r\nCopyright Amazon\r\n"),
            FakeFile("boto3-1.0.dist-info/NOTICE.txt", "second"),
            FakeFile("boto3/data/NOTICE", "a data file, not the package's notice"),
            FakeFile("boto3-1.0.dist-info/LICENSE", "Apache License"),
        ])
        # ordered by path, so the output does not depend on RECORD order
        self.assertEqual(cpc.notice_text(dist), "second\n\nAWS SDK\nCopyright Amazon")

    def test_none_without_notice_or_files(self):
        self.assertIsNone(cpc.notice_text(FakeDist("x", "1", files=[FakeFile("x-1.dist-info/LICENSE", "MIT")])))
        self.assertIsNone(cpc.notice_text(FakeDist("x", "1", files=[FakeFile("x-1.dist-info/NOTICE", "  \n")])))
        dist = FakeDist("x", "1")
        dist.files = None  # an installer that records no files
        self.assertIsNone(cpc.notice_text(dist))

    def test_skips_undecodable_notice(self):
        dist = FakeDist("x", "1", files=[FakeFile("x-1.dist-info/NOTICE", b"\xff\xfe\x00")])
        self.assertIsNone(cpc.notice_text(dist))


class CollectTest(unittest.TestCase):
    def collect(self, dists, excludes=()):
        with mock.patch.object(cpc.metadata, "distributions", return_value=dists):
            return cpc.collect({cpc.canonical_name(e) for e in excludes})

    def test_lists_distributions_sorted_by_canonical_name(self):
        out = self.collect([
            FakeDist("Typing_Extensions", "4.14.1", License_Expression="PSF-2.0"),
            FakeDist("aiohttp", "3.14.5", License_Expression="Apache-2.0 AND MIT"),
        ])
        self.assertEqual([c["name"] for c in out], ["aiohttp", "Typing_Extensions"])
        self.assertEqual(out[1], {"name": "Typing_Extensions", "version": "4.14.1",
                                  "licenses": [{"name": "PSF-2.0", "expression": True}]})

    def test_excludes_and_first_of_duplicate_wins(self):
        out = self.collect([
            FakeDist("pip", "26.0", License="MIT"),
            FakeDist("six", "1.17.0", License="MIT"),
            FakeDist("Six", "0.1", License="BSD"),
            FakeDist("", "1"),
        ], excludes=["PIP"])
        self.assertEqual([(c["name"], c["version"]) for c in out], [("six", "1.17.0")])

    def test_canonical_name(self):
        self.assertEqual(cpc.canonical_name("Zope.Interface__x"), "zope-interface-x")


if __name__ == "__main__":
    unittest.main()
