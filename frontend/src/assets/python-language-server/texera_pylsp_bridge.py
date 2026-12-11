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

"""Runs pylsp (python-lsp-server) inside Pyodide, in the browser.

The python language server worker (python-language-server.worker.mjs) loads
Pyodide and the wheels, writes this file into Pyodide's in-memory filesystem,
imports it, and calls open_session() once for every python editor that opens.

pylsp is written to run as its own process, talking JSON-RPC over stdio or a
socket. Here it is a library instead: each Session owns one PythonLSPServer
and exchanges messages with the worker as JSON text, so the TypeScript side
never handles Python objects.

pylsp also expects two things a normal Python has and Pyodide does not:
  - threads: pylsp delays linting with threading.Timer (see _LoopTimer);
  - subprocesses: hover formats signatures by running `black` (see _SETTINGS).
"""

import asyncio
import json
import threading


class _LoopTimer:
    """A stand-in for threading.Timer that runs on the event loop.

    pylsp debounces linting: each edit restarts a short threading.Timer and the
    linters only run once it fires (pylsp._utils.debounce). Pyodide cannot
    start threads, so a real Timer fails with "can't start new thread" on the
    first edit. This class has the same constructor, start() and cancel(), and
    schedules the call with call_later on Pyodide's event loop, which is driven
    by the browser's own event loop. The call still happens after `interval`
    seconds, just on the one thread there is.
    """

    def __init__(self, interval, function, args=None, kwargs=None):
        self.interval = interval
        self.function = function
        self.args = args or []
        self.kwargs = kwargs or {}
        self._handle = None  # set by start(); what cancel() cancels

    def start(self):
        self._handle = asyncio.get_event_loop().call_later(
            self.interval, self.function, *self.args, **self.kwargs
        )

    def cancel(self):
        # pylsp cancels the pending timer when another edit arrives first.
        if self._handle is not None:
            self._handle.cancel()


# pylsp calls threading.Timer through the threading module, so replacing it
# there covers all of pylsp. It is done before the import so no pylsp code can
# run with the real Timer.
threading.Timer = _LoopTimer

# This import comes after the Timer swap above rather than at the top of the
# file. "noqa: E402" tells Python linters (flake8, ruff) not to report it as
# an import that is not at the top of the file.
from pylsp.python_lsp import PythonLSPServer  # noqa: E402

# Settings this server always starts with. They replace whatever
# initializationOptions the editor sends with its initialize request.
#   signature.formatter = None: on hover, pylsp formats a function's signature
#   by running `black` in a subprocess, which the browser cannot start. With no
#   formatter the signature is shown as written. (black is also never loaded.)
_SETTINGS = {"pylsp": {"signature": {"formatter": None}}}


class Session:
    """One python editor's language server.

    `send` is a JavaScript function from the worker; it receives every message
    pylsp sends to the editor (responses, diagnostics, ...) as a JSON string.
    """

    def __init__(self, send):
        self._send = send
        # No input/output streams (None, None): messages are pushed in with
        # consume() and come back out through the consumer callback.
        self._server = PythonLSPServer(None, None, consumer=self._emit)

    def _emit(self, message):
        """Called by pylsp with each outgoing message, as a dict."""
        self._send(json.dumps(message))

    def consume(self, raw):
        """Hands pylsp one message from the editor, given as a JSON string."""
        message = json.loads(raw)
        # The editor's first message; apply this server's fixed settings.
        if message.get("method") == "initialize":
            params = message.setdefault("params", {}) or {}
            params["initializationOptions"] = _SETTINGS
            # Hide the editor's support for progress reports. With it, pylsp
            # asks the editor for a progress token before every lint and blocks
            # for the reply, which cannot arrive while it blocks: the one
            # thread waits out a 1 s timeout each time. Without it, pylsp
            # simply skips progress reporting.
            window = (params.get("capabilities") or {}).get("window")
            if isinstance(window, dict):
                window.pop("workDoneProgress", None)
            message["params"] = params
        self._server.consume(message)

    def close(self):
        """Shuts pylsp down when the editor goes away (closes its workspaces)."""
        self._server.m_shutdown()


def open_session(send):
    """Called by the worker for each python editor that connects."""
    return Session(send)
