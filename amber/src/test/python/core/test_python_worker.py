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

from unittest.mock import create_autospec

import pytest

import core.python_worker as pw


@pytest.fixture
def worker(monkeypatch):
    for cls in (pw.NetworkReceiver, pw.NetworkSender, pw.MainLoop, pw.Heartbeat):
        monkeypatch.setattr(pw, cls.__name__, create_autospec(cls, spec_set=True))
    pw.NetworkReceiver.return_value.proxy_server.get_port_number.return_value = 12345
    return pw.PythonWorker(worker_id="w-1", host="localhost", output_port=9999)


class TestPythonWorker:
    @pytest.mark.timeout(5)
    def test_construction_wires_dependencies(self, worker):
        # NetworkSender must receive the handshake port from the receiver's
        # proxy server — this is the Java→Python wiring contract.
        assert worker._network_sender is pw.NetworkSender.return_value
        pw.NetworkSender.assert_called_once_with(
            worker._output_queue, host="localhost", port=9999, handshake_port=12345
        )
        # The receiver's shutdown callback is wired to worker.stop so a
        # client-side disconnect tears the worker down.
        worker._network_receiver.register_shutdown.assert_called_once_with(worker.stop)

    @pytest.mark.timeout(5)
    def test_stop_cascades_to_main_loop_sender_and_heartbeat(self, worker):
        worker.stop()

        worker._main_loop.stop.assert_called_once_with()
        worker._network_sender.stop.assert_called_once_with()
        worker._heartbeat.stop.assert_called_once_with()

    @pytest.mark.timeout(5)
    def test_run_sets_stop_event_after_main_loop_returns(self, worker):
        # The test doubles return immediately, so run() drains all threads
        # without blocking. The contract is that the heartbeat stop event
        # is set after the main loop / sender threads join, so the
        # heartbeat thread can exit cleanly.
        worker.run()

        assert worker._stop_event.is_set()
