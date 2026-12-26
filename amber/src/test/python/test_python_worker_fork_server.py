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

import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    not hasattr(os, "fork"), reason="the fork server needs os.fork"
)

PYTHON_SRC = Path(__file__).resolve().parents[2] / "main" / "python"

# The server with a stand-in worker: "sleep" runs until killed, a number exits with it.
SERVER = """
import sys, time
import texera_run_python_worker as entry
entry.main = lambda raw: time.sleep(60) if raw == "sleep" else sys.exit(int(raw))
import texera_python_worker_fork_server as fork_server
fork_server.ForkServer(sys.argv[1]).serve()
"""


@pytest.fixture
def server():
    # A Unix socket path is limited to about 100 characters, too few for tmp_path on macOS.
    directory = tempfile.TemporaryDirectory(dir="/tmp")
    socket_path = os.path.join(directory.name, "fork.sock")
    process = subprocess.Popen(
        [sys.executable, "-c", SERVER, socket_path],
        cwd=PYTHON_SRC,
        stdin=subprocess.PIPE,
    )
    deadline = time.time() + 60
    while not os.path.exists(socket_path):
        assert process.poll() is None, "the fork server exited before it was ready"
        assert time.time() < deadline, "the fork server never became ready"
        time.sleep(0.05)
    yield process, socket_path
    process.kill()
    process.wait()
    directory.cleanup()


def request(socket_path: str, raw_config: str):
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.connect(socket_path)
    conn.sendall(f"{raw_config}\n".encode())
    reader = conn.makefile("r")
    return conn, reader, int(reader.readline())


def gone(pid: int, timeout: float = 10) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.05)
    return False


def test_reports_the_exit_code_of_each_child(server):
    _, socket_path = server
    for code in (0, 3):
        _, reader, pid = request(socket_path, str(code))
        assert pid > 0
        assert reader.readline() == f"{code}\n"


def test_reports_a_killed_child_as_128_plus_the_signal(server):
    _, socket_path = server
    _, reader, pid = request(socket_path, "sleep")
    os.kill(pid, signal.SIGKILL)
    assert reader.readline() == "137\n"


def test_closing_the_connection_terminates_the_child(server):
    _, socket_path = server
    conn, reader, pid = request(socket_path, "sleep")
    reader.close()
    conn.close()
    assert gone(pid)


def test_a_client_leaving_before_its_pid_does_not_stop_the_server(server):
    process, socket_path = server
    first_conn, _, first = request(socket_path, "sleep")
    leaving = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    leaving.connect(socket_path)
    leaving.sendall(b"sleep\n")
    leaving.close()
    _, reader, _ = request(socket_path, "0")
    assert reader.readline() == "0\n"
    assert process.poll() is None
    assert not gone(first, timeout=1)
    first_conn.close()


def test_exits_and_terminates_children_when_its_input_closes(server):
    process, socket_path = server
    _, _, pid = request(socket_path, "sleep")
    process.stdin.close()
    process.wait(timeout=10)
    assert gone(pid)
    assert not os.path.exists(socket_path)
