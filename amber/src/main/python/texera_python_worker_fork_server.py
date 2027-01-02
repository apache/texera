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

"""Start Python workers by forking a process that has already imported them.

A new Python worker spends most of its start importing pandas, pyarrow and the
engine. The computing unit starts this server once; it pays those imports up
front and then forks one child per worker, so each child starts with them done.

The JVM (PythonForkServer) talks to it over a Unix socket, one connection per
worker:
  request: the worker's Base64 startup config, then a newline;
  reply:   the child's pid, or "refused" when forking is not safe, then a newline;
  later:   the child's exit code, then a newline, once the child exits.
Closing a connection terminates its child. When the JVM goes away, standard
input reaches end of file and the server terminates its children and exits.
"""

import os
import selectors
import signal
import socket
import sys
import threading
import traceback

import texera_run_python_worker as entry


def run_worker(raw_config: str) -> int:
    """Run one worker and return the exit code a standalone process would have."""
    try:
        entry.main(raw_config)
        return 0
    except SystemExit as e:
        if e.code is None:
            return 0
        if isinstance(e.code, int):
            return e.code
        print(e.code, file=sys.stderr)
        return 1
    except BaseException:
        traceback.print_exc()
        return 1


def exit_code(status: int) -> int:
    """An exit code as the JVM reports one: 128 plus the signal for a killed child."""
    code = os.waitstatus_to_exitcode(status)
    return 128 - code if code < 0 else code


class ForkServer:
    def __init__(self, socket_path: str):
        self.socket_path = socket_path
        self.selector = selectors.DefaultSelector()
        self.requests = {}
        self.children = {}

    def serve(self) -> None:
        wake_read, self.wake_write = os.pipe()
        os.set_blocking(wake_read, False)
        os.set_blocking(self.wake_write, False)
        signal.set_wakeup_fd(self.wake_write)
        signal.signal(signal.SIGCHLD, lambda *_: None)
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

        # Bound only now, after the imports: a connection that succeeds means ready.
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(self.socket_path)
        server.listen()
        self.selector.register(server, selectors.EVENT_READ, self.accept)
        self.selector.register(wake_read, selectors.EVENT_READ, self.reap)
        self.selector.register(sys.stdin, selectors.EVENT_READ, self.check_parent)
        try:
            while True:
                for key, _ in self.selector.select():
                    key.data(key.fileobj)
        finally:
            for pid in self.children:
                self.terminate(pid)
            os.unlink(self.socket_path)

    def accept(self, server: socket.socket) -> None:
        conn, _ = server.accept()
        self.requests[conn] = b""
        self.selector.register(conn, selectors.EVENT_READ, self.read_request)

    def read_request(self, conn: socket.socket) -> None:
        chunk = conn.recv(65536)
        request = self.requests[conn] + chunk
        if chunk and not request.endswith(b"\n"):
            self.requests[conn] = request
            return
        del self.requests[conn]
        self.selector.unregister(conn)
        if not chunk:
            conn.close()
        elif threading.active_count() > 1:
            # Forking a process with other threads can deadlock the child.
            conn.sendall(b"refused\n")
            conn.close()
        else:
            self.fork(conn, request.decode().strip())

    def fork(self, conn: socket.socket, raw_config: str) -> None:
        # Held until the child restores the default action, so an early SIGTERM still ends it.
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
        pid = os.fork()
        if pid == 0:
            signal.set_wakeup_fd(-1)
            signal.signal(signal.SIGCHLD, signal.SIG_DFL)
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGTERM})
            for key in list(self.selector.get_map().values()):
                if isinstance(key.fileobj, socket.socket):
                    key.fileobj.close()
                elif isinstance(key.fileobj, int):
                    os.close(key.fileobj)
            self.selector.close()
            os.close(self.wake_write)
            conn.close()
            os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
            code = run_worker(raw_config)
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(code)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGTERM})
        try:
            conn.sendall(f"{pid}\n".encode())
        except OSError:
            # The client left before reading the pid, so nobody owns this child.
            self.terminate(pid)
            conn.close()
            return
        self.children[pid] = conn
        self.selector.register(conn, selectors.EVENT_READ, self.release)

    def release(self, conn: socket.socket) -> None:
        """The JVM closed a worker's connection: terminate that worker."""
        if not conn.recv(1):
            self.selector.unregister(conn)
            pid = next(p for p, c in self.children.items() if c is conn)
            self.terminate(pid)

    def terminate(self, pid: int) -> None:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    def reap(self, wake_read: int) -> None:
        try:
            while os.read(wake_read, 512):
                pass
        except BlockingIOError:
            pass
        while True:
            try:
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return
            if pid == 0:
                return
            conn = self.children.pop(pid, None)
            if conn is not None:
                if conn.fileno() in self.selector.get_map():
                    self.selector.unregister(conn)
                try:
                    conn.sendall(f"{exit_code(status)}\n".encode())
                except OSError:
                    pass
                conn.close()

    def check_parent(self, stdin) -> None:
        if not os.read(stdin.fileno(), 4096):
            sys.exit(0)


if __name__ == "__main__":
    ForkServer(sys.argv[1]).serve()
