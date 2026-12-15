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
// fetch-pyodide-wheels.mjs) and the Python glue from this folder.
//
// This is a static asset rather than part of the Angular bundle: Pyodide only
// runs in a module worker, and the bundler turns every worker it builds into a
// classic one. PythonLanguageServerService starts it with { type: "module" }.

const PYTHON_FILES = ["docstring_to_markdown.py", "texera_pylsp_bridge.py"];

/** Resolves to the texera_pylsp_bridge module once Python is up; started by the first editor. */
let bridge;

async function boot(assetsUrl) {
  const runtime = new URL("pyodide/", assetsUrl).href;
  const { loadPyodide } = await import(`${runtime}pyodide.mjs`);
  const pyodide = await loadPyodide({
    indexURL: runtime,
    stdout: line => console.debug("[python language server]", line),
    stderr: line => console.debug("[python language server]", line),
  });
  // { packages: names Pyodide resolves through its lock file, wheels: file names }
  const manifest = await fetchJson(`${runtime}texera-wheels.json`);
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
  return pyodide.pyimport("texera_pylsp_bridge");
}

async function fetchText(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url}: ${response.status} ${response.statusText}`);
  return response.text();
}

async function fetchJson(url) {
  return JSON.parse(await fetchText(url));
}

/** Serves one editor: its messages are handled in order, once Python is up. */
function serve(port, ready) {
  let session;
  let pending = ready.then(b => {
    session = b.open_session(raw => port.postMessage(JSON.parse(raw)));
  });
  port.onmessage = event => {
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

addEventListener("message", event => {
  if (event.data?.type !== "connect") return;
  bridge ??= boot(event.data.assetsUrl);
  serve(event.data.port, bridge);
});
