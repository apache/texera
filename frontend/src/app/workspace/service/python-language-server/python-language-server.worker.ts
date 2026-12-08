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

// Runs pylsp in Pyodide for the python editors of this tab. The runtime and
// wheels are served from assets/pyodide (copied there by angular.json and
// fetch-pyodide-wheels.mjs) and the Python glue from
// assets/python-language-server.

import type { PyodideAPI } from "pyodide";

interface Session {
  consume(raw: string): void;
  close(): void;
  destroy(): void;
}

interface Bridge {
  open_session(send: (raw: string) => void): Session;
}

interface Manifest {
  packages: string[];
  wheels: string[];
}

const PYTHON_FILES = ["docstring_to_markdown.py", "texera_pylsp_bridge.py"];

let bridge: Promise<Bridge> | undefined;

async function boot(assetsUrl: string): Promise<Bridge> {
  const runtime = new URL("pyodide/", assetsUrl).href;
  const { loadPyodide } = (await import(/* webpackIgnore: true */ `${runtime}pyodide.mjs`)) as typeof import("pyodide");
  const pyodide: PyodideAPI = await loadPyodide({
    indexURL: runtime,
    stdout: line => console.debug("[python language server]", line),
    stderr: line => console.debug("[python language server]", line),
  });
  const manifest: Manifest = await fetchJson(`${runtime}texera-wheels.json`);
  const quiet = { messageCallback: () => {} };
  await pyodide.loadPackage(manifest.packages, quiet);
  await pyodide.loadPackage(
    manifest.wheels.map(wheel => runtime + wheel),
    quiet
  );
  pyodide.FS.mkdirTree("/texera");
  for (const file of PYTHON_FILES) {
    pyodide.FS.writeFile(`/texera/${file}`, await fetchText(new URL(`python-language-server/${file}`, assetsUrl).href));
  }
  pyodide.runPython("import sys; sys.path.insert(0, '/texera')");
  return pyodide.pyimport("texera_pylsp_bridge") as unknown as Bridge;
}

async function fetchText(url: string): Promise<string> {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url}: ${response.status} ${response.statusText}`);
  return response.text();
}

async function fetchJson<T>(url: string): Promise<T> {
  return JSON.parse(await fetchText(url));
}

/** Serves one editor: its messages are handled in order, once Python is up. */
function serve(port: MessagePort, ready: Promise<Bridge>): void {
  let session: Session | undefined;
  let pending: Promise<unknown> = ready.then(b => {
    session = b.open_session(raw => port.postMessage(JSON.parse(raw)));
  });
  port.onmessage = (event: MessageEvent) => {
    pending = pending
      .then(() => {
        if (event.data?.texeraPythonLanguageServer === "close") {
          session?.close();
          session?.destroy();
          session = undefined;
          port.close();
          return;
        }
        session?.consume(JSON.stringify(event.data));
      })
      .catch(error => console.error("[python language server]", error));
  };
}

addEventListener("message", (event: MessageEvent) => {
  if (event.data?.type !== "connect") return;
  bridge ??= boot(event.data.assetsUrl);
  serve(event.data.port, bridge);
});
