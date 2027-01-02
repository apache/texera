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


import asyncio
from types import SimpleNamespace

import pytest

from core.architecture.handlers.control.query_statistics_handler import (
    QueryStatisticsHandler,
)
from core.architecture.managers.context import WORKER_STATE_TRANSITIONS
from core.architecture.managers.state_manager import StateManager
from core.architecture.managers.statistics_manager import StatisticsManager
from proto.org.apache.texera.amber.core import PortIdentity
from proto.org.apache.texera.amber.engine.architecture.rpc import (
    EmptyRequest,
    WorkerMetricsResponse,
)
from proto.org.apache.texera.amber.engine.architecture.worker import WorkerState


def _context(state: WorkerState = WorkerState.READY) -> SimpleNamespace:
    return SimpleNamespace(
        state_manager=StateManager(WORKER_STATE_TRANSITIONS, state),
        statistics_manager=StatisticsManager(),
    )


def _query(context) -> WorkerMetricsResponse:
    return asyncio.run(QueryStatisticsHandler(context).query_statistics(EmptyRequest()))


class TestQueryStatisticsHandler:
    @pytest.mark.parametrize(
        "state",
        [
            WorkerState.UNINITIALIZED,
            WorkerState.READY,
            WorkerState.RUNNING,
            WorkerState.PAUSED,
            WorkerState.COMPLETED,
        ],
    )
    def test_reports_the_current_worker_state(self, state):
        assert _query(_context(state)).metrics.worker_state == state

    def test_reports_the_state_version_alongside_the_state(self):
        context = _context(WorkerState.READY)
        context.state_manager.transit_to(WorkerState.RUNNING)
        _, version = context.state_manager.get_state_with_version()

        metrics = _query(context).metrics

        assert metrics.worker_state == WorkerState.RUNNING
        assert metrics.state_version == version

    def test_a_fresh_worker_reports_empty_statistics(self):
        stats = _query(_context()).metrics.worker_statistics

        assert stats.input_tuple_metrics == []
        assert stats.output_tuple_metrics == []
        assert stats.data_processing_time == 0
        assert stats.control_processing_time == 0
        assert stats.idle_time == 0

    def test_reports_per_port_tuple_counts_and_sizes(self):
        context = _context(WorkerState.RUNNING)
        stats_manager = context.statistics_manager
        port0, port1 = PortIdentity(id=0), PortIdentity(id=1)
        stats_manager.increase_input_statistics(port0, 10)
        stats_manager.increase_input_statistics(port0, 5)
        stats_manager.increase_input_statistics(port1, 7)
        stats_manager.increase_output_statistics(port0, 3)

        stats = _query(context).metrics.worker_statistics

        inputs = {m.port_id.id: m.tuple_metrics for m in stats.input_tuple_metrics}
        assert (inputs[0].count, inputs[0].size) == (2, 15)
        assert (inputs[1].count, inputs[1].size) == (1, 7)
        (output,) = stats.output_tuple_metrics
        assert output.port_id == port0
        assert (output.tuple_metrics.count, output.tuple_metrics.size) == (1, 3)

    def test_reports_processing_times_and_derived_idle_time(self):
        context = _context(WorkerState.RUNNING)
        stats_manager = context.statistics_manager
        stats_manager.initialize_worker_start_time(100)
        stats_manager.increase_data_processing_time(30)
        stats_manager.increase_control_processing_time(20)
        stats_manager.update_total_execution_time(200)

        stats = _query(context).metrics.worker_statistics

        assert stats.data_processing_time == 30
        assert stats.control_processing_time == 20
        assert stats.idle_time == 50

    def test_idle_time_is_never_negative(self):
        context = _context(WorkerState.RUNNING)
        stats_manager = context.statistics_manager
        stats_manager.increase_data_processing_time(80)
        stats_manager.update_total_execution_time(50)

        assert _query(context).metrics.worker_statistics.idle_time == 0

    def test_querying_does_not_change_state_or_statistics(self):
        context = _context(WorkerState.RUNNING)
        context.statistics_manager.increase_input_statistics(PortIdentity(id=0), 4)
        before = context.state_manager.get_state_with_version()

        first = _query(context)
        second = _query(context)

        assert context.state_manager.get_state_with_version() == before
        assert first == second
