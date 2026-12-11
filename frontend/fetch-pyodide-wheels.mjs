/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Downloads into src/assets/pyodide/ the Python wheels the in-browser python
// language server loads (see src/app/workspace/service/python-language-server/).
// The Pyodide runtime itself is copied there from node_modules by angular.json.
// Runs before `yarn start` and `yarn build`. Every wheel is pinned and its
// sha256 checked, and a file already present with the right hash is not
// fetched again.

import { createHash } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const pyodideDir = dirname(createRequire(import.meta.url).resolve("pyodide/package.json"));
const outDir = join(here, "src", "assets", "pyodide");

// Packages Pyodide builds and publishes itself; their hashes come from the
// pyodide-lock.json of the pinned npm package.
const PYODIDE_PACKAGES = ["jedi", "parso", "pluggy", "ujson"];

// Pure-Python wheels from PyPI. pyflakes and pycodestyle are held to the ranges
// python-lsp-server 1.14.0 declares for its plugins; pandas-stubs follows the
// pandas the computing unit runs (amber/requirements.txt).
const PYPI_WHEELS = [
  {
    file: "python_lsp_server-1.14.0-py3-none-any.whl",
    sha256: "a71a917464effc48f4c70363f90b8520e5e3ba8201428da80b97a7ceb259e32a",
    url: "https://files.pythonhosted.org/packages/08/cf/587f913335e3855e0ddca2aee7c3f9d5de2d75a1e23434891e9f74783bcd/python_lsp_server-1.14.0-py3-none-any.whl",
  },
  {
    file: "python_lsp_jsonrpc-1.1.2-py3-none-any.whl",
    sha256: "7339c2e9630ae98903fdaea1ace8c47fba0484983794d6aafd0bd8989be2b03c",
    url: "https://files.pythonhosted.org/packages/cb/d9/656659d5b5d5f402b2b174cd0ba9bc827e07ce3c0bf88da65424baf64af8/python_lsp_jsonrpc-1.1.2-py3-none-any.whl",
  },
  {
    file: "pyflakes-3.2.0-py2.py3-none-any.whl",
    sha256: "84b5be138a2dfbb40689ca07e2152deb896a65c3a3e24c251c5c62489568074a",
    url: "https://files.pythonhosted.org/packages/d4/d7/f1b7db88d8e4417c5d47adad627a93547f44bdc9028372dbd2313f34a855/pyflakes-3.2.0-py2.py3-none-any.whl",
  },
  {
    file: "pycodestyle-2.12.1-py2.py3-none-any.whl",
    sha256: "46f0fb92069a7c28ab7bb558f05bfc0110dac69a0cd23c61ea0040283a9d78b3",
    url: "https://files.pythonhosted.org/packages/3a/d8/a211b3f85e99a0daa2ddec96c949cac6824bd305b040571b82a03dd62636/pycodestyle-2.12.1-py2.py3-none-any.whl",
  },
  {
    file: "pandas_stubs-2.2.3.250527-py3-none-any.whl",
    sha256: "cd0a49a95b8c5f944e605be711042a4dd8550e2c559b43d70ba2c4b524b66163",
    url: "https://files.pythonhosted.org/packages/ec/f8/46141ba8c9d7064dc5008bfb4a6ae5bd3c30e4c61c28b5c5ed485bf358ba/pandas_stubs-2.2.3.250527-py3-none-any.whl",
  },
];

const sha256 = bytes => createHash("sha256").update(bytes).digest("hex");

async function hasExpected(path, expected) {
  try {
    return sha256(await readFile(path)) === expected;
  } catch {
    return false;
  }
}

async function fetchVerified({ file, url, sha256: expected }) {
  const target = join(outDir, file);
  if (await hasExpected(target, expected)) return;
  const response = await fetch(url);
  if (!response.ok) throw new Error(`Fetching ${url} failed: ${response.status} ${response.statusText}`);
  const bytes = Buffer.from(await response.arrayBuffer());
  const actual = sha256(bytes);
  if (actual !== expected) throw new Error(`${file}: expected sha256 ${expected}, got ${actual}`);
  await writeFile(target, bytes);
  console.log(`fetch-pyodide-wheels: fetched ${file}`);
}

await mkdir(outDir, { recursive: true });

const { version } = JSON.parse(await readFile(join(pyodideDir, "package.json"), "utf8"));
const lock = JSON.parse(await readFile(join(pyodideDir, "pyodide-lock.json"), "utf8"));
const lockWheels = PYODIDE_PACKAGES.map(name => {
  const entry = lock.packages[name];
  if (!entry) throw new Error(`${name} is not in Pyodide ${version}'s package lock`);
  return {
    file: entry.file_name,
    sha256: entry.sha256,
    url: `https://cdn.jsdelivr.net/pyodide/v${version}/full/${entry.file_name}`,
  };
});

for (const wheel of [...lockWheels, ...PYPI_WHEELS]) {
  await fetchVerified(wheel);
}

// The worker loads Pyodide's own packages by name (resolved through the lock
// file next to the runtime) and these by file name.
await writeFile(
  join(outDir, "texera-wheels.json"),
  JSON.stringify({ packages: PYODIDE_PACKAGES, wheels: PYPI_WHEELS.map(w => w.file) }, null, 2) + "\n"
);
