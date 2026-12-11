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

import { Injectable } from "@angular/core";
import { LcWorker } from "monaco-languageclient/lcwrapper";

/** Tells the worker an editor's session is over. */
export const CLOSE_SESSION = { texeraPythonLanguageServer: "close" } as const;

/**
 * The python language server, run in the browser: pylsp inside Pyodide
 * (CPython compiled to WebAssembly) in one Web Worker per tab. Booting Python
 * takes seconds, so the worker is started on the first python editor and then
 * kept; every editor gets its own session over its own MessageChannel.
 */
@Injectable({ providedIn: "root" })
export class PythonLanguageServerService {
  private worker?: Worker;

  /** Opens a session with the language server and returns the editor's end of it. */
  connect(): MessagePort {
    const assetsUrl = new URL("assets/", document.baseURI).href;
    // A static asset, not `new URL("./...", import.meta.url)`: the bundler would
    // build that worker itself and make it a classic one, which Pyodide refuses.
    this.worker ??= new Worker(new URL("python-language-server/python-language-server.worker.mjs", assetsUrl), {
      type: "module",
    });
    const channel = new MessageChannel();
    this.worker.postMessage({ type: "connect", port: channel.port2, assetsUrl }, [channel.port2]);
    return channel.port1;
  }
}

/**
 * The language client's connection over one session's MessagePort.
 *
 * LcWorker already speaks JSON-RPC over anything with a worker's message API,
 * which a MessagePort has, and uses a worker it is handed instead of starting
 * one. Only shutting down differs: the shared worker must outlive the editor,
 * so this closes the session rather than terminating the worker.
 */
export class PythonLanguageServerConnection extends LcWorker {
  constructor(private readonly session: MessagePort) {
    super();
    this.updateWorker(session as unknown as Worker);
  }

  override restart(): void {}

  override dispose(): void {
    this.session.postMessage(CLOSE_SESSION);
    this.session.close();
  }
}
