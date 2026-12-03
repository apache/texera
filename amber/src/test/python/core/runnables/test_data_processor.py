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

import pandas
import pytest

from core.architecture.handlers.control.end_channel_handler import EndChannelHandler
from core.architecture.handlers.control.start_channel_handler import StartChannelHandler
from core.architecture.managers import Context
from core.models import PortOutput, Schema, State, Tuple, TupleOperatorV2
from core.models.internal_queue import InternalQueue
from core.models.internal_marker import EndChannel, InternalMarker, StartChannel
from core.models.operator import LoopStartOperator
from core.runnables.data_processor import DataProcessor
from proto.org.apache.texera.amber.core import (
    ActorVirtualIdentity,
    ChannelIdentity,
    PortIdentity,
)
from proto.org.apache.texera.amber.engine.architecture.rpc import (
    ConsoleMessageType,
    EmptyRequest,
)


@pytest.fixture
def context():
    return Context(worker_id="test-worker", input_queue=InternalQueue())


@pytest.fixture
def data_processor(context, monkeypatch):
    """
    DataProcessor with `_switch_context` swapped for a counter so each test
    can drive the synchronous parts of the per-call boilerplate without
    blocking on the cross-thread handshake.
    """
    dp = DataProcessor(context)
    dp.switch_calls = 0

    def fake_switch():
        dp.switch_calls += 1

    monkeypatch.setattr(dp, "_switch_context", fake_switch)
    return dp


class _StubExecutor:
    """
    Records what `process_internal_marker` invokes on it so the test can
    assert the StartChannel / EndChannel branches of `data_processor`
    without standing up a real Operator.
    """

    def __init__(self):
        self.calls = []
        # A real Operator carries this, and a finishing port declares its schema
        # into it so an operator handed no rows can still say what it read.
        self.input_schemas = {}

    def produce_state_on_start(self, port_id):
        self.calls.append(("produce_state_on_start", port_id))
        return {"phase": "start"}

    def produce_state_on_finish(self, port_id):
        self.calls.append(("produce_state_on_finish", port_id))
        return {"phase": "finish"}

    def on_finish(self, port_id):
        self.calls.append(("on_finish", port_id))
        return iter([])

    def process_tuple(self, tuple_, port_id):
        self.calls.append(("process_tuple", port_id))
        return iter([])


class TestProcessInternalMarker:
    @pytest.mark.parametrize(
        "marker", [None, InternalMarker(), SimpleNamespace(port_id=1)]
    )
    def test_rejects_non_port_markers_before_entering_executor(
        self, context, data_processor, marker
    ):
        executor = _StubExecutor()
        context.executor_manager.executor = executor
        with pytest.raises(TypeError, match="PortMarker"):
            data_processor.process_internal_marker(marker)
        assert executor.calls == []
        assert data_processor.switch_calls == 0

    @pytest.mark.parametrize("finish", [False, True])
    @pytest.mark.timeout(2)
    def test_handlers_route_empty_second_port_to_lifecycle_callbacks(
        self, context, data_processor, finish
    ):
        executor = _StubExecutor()
        context.executor_manager.executor = executor
        channels = []
        for port_id in (0, 1):
            port = PortIdentity(port_id, False)
            channel = ChannelIdentity(
                ActorVirtualIdentity(f"upstream-{port_id}"),
                ActorVirtualIdentity(context.worker_id),
                False,
            )
            context.input_manager.add_input_port(port, Schema(), [], [])
            context.input_manager.register_input(channel, port)
            channels.append(channel)

        tpm = context.tuple_processing_manager
        if finish:
            context.current_input_channel_id = channels[0]
            tpm.current_input_port_id = context.input_manager.get_port_id(channels[0])
            tpm.current_input_tuple = Tuple({"value": 1})
            data_processor.process_tuple()
            assert executor.calls == [("process_tuple", 0)]
        else:
            assert tpm.current_input_port_id is None

        context.current_input_channel_id = channels[1]
        if finish:
            asyncio.run(EndChannelHandler(context).end_channel(EmptyRequest()))
        else:
            asyncio.run(StartChannelHandler(context).start_channel(EmptyRequest()))
        data_processor.process_internal_marker(tpm.get_internal_marker())

        expected = (
            [("process_tuple", 0), ("produce_state_on_finish", 1), ("on_finish", 1)]
            if finish
            else [("produce_state_on_start", 1)]
        )
        assert executor.calls == expected
        assert not context.exception_manager.has_exception()
        assert not context.input_manager.get_port(PortIdentity(0, False)).completed
        assert (
            context.input_manager.get_port(PortIdentity(1, False)).completed is finish
        )

    @pytest.mark.parametrize("marker", [StartChannel, EndChannel])
    @pytest.mark.parametrize("port_id", [-1, True, "1"])
    def test_channel_markers_reject_invalid_port_identity(self, marker, port_id):
        with pytest.raises(ValueError, match="nonnegative integer"):
            marker(port_id)

    @pytest.mark.timeout(2)
    def test_start_channel_invokes_produce_state_on_start(
        self, context, data_processor
    ):
        executor = _StubExecutor()
        context.executor_manager.executor = executor

        context.tuple_processing_manager.current_input_port_id = object()
        data_processor.process_internal_marker(StartChannel(2))

        # The marker owns its port.  A stale data-port slot must not redirect
        # control to whichever input happened to deliver the last tuple.
        assert executor.calls == [("produce_state_on_start", 2)]
        out = context.state_processing_manager.current_output_state
        assert isinstance(out, State)
        assert out["phase"] == "start"
        # `_executor_session` always switches once on exit.
        assert data_processor.switch_calls == 1

    @pytest.mark.timeout(2)
    def test_end_channel_flushes_state_then_drains_on_finish(
        self, context, data_processor
    ):
        executor = _StubExecutor()
        context.executor_manager.executor = executor

        context.tuple_processing_manager.current_input_port_id = object()
        data_processor.process_internal_marker(EndChannel(1))

        # EndChannel must call produce_state_on_finish first, switch
        # context to flush that state separately from the on_finish
        # tuple stream, then drain on_finish. The session itself adds
        # its own trailing switch on exit.
        assert executor.calls == [
            ("produce_state_on_finish", 1),
            ("on_finish", 1),
        ]
        # 1 switch from the explicit flush + 1 from `_executor_session`
        # exit. `_set_output_tuple` exits early on an empty iterator and
        # does not switch.
        assert data_processor.switch_calls == 2


class _StateSpy(TupleOperatorV2):
    """
    Records what `loop_variables` holds at the moment `process_state` runs, so
    the test can pin that the runtime registers the state message BEFORE the
    callback rather than after it.
    """

    def __init__(self):
        super().__init__()
        self.seen = []

    def process_tuple(self, tuple_, port):
        yield tuple_

    def process_state(self, state, port):
        self.seen.append((dict(self.loop_variables), port))
        return super().process_state(state, port)


class _LoopVariableReader(TupleOperatorV2):
    """For every tuple, outputs the loop variable `i` it reads off `loop_variables`."""

    def process_tuple(self, tuple_, port):
        yield Tuple({"x": self.loop_variables["i"]})


class _LoopStart(LoopStartOperator):
    """A Loop Start whose `initialization` seeds one loop variable, `i = 0`."""

    def open(self):
        self.run_initialization("i = 0")

    def process_table(self, table, port):
        yield table


class TestProcessState:
    @pytest.mark.timeout(2)
    def test_registers_state_before_invoking_process_state(
        self, context, data_processor
    ):
        executor = _StateSpy()
        context.executor_manager.executor = executor
        context.tuple_processing_manager.current_input_port_id = PortIdentity(0, False)

        state = State({"i": 2})
        data_processor.process_state(state)

        # The callback observed the state already registered, on its port...
        assert executor.seen == [({"i": 2}, 0)]
        # ...it stays registered afterwards, and the default still forwards.
        assert executor.loop_variables == {"i": 2}
        assert context.state_processing_manager.current_output_state is state
        assert not context.exception_manager.has_exception()
        # `_executor_session` always switches once on exit.
        assert data_processor.switch_calls == 1

    @pytest.mark.timeout(2)
    def test_a_later_state_message_adds_to_the_registered_one(
        self, context, data_processor
    ):
        # A copy of the loop's state (another upstream worker's), then a state
        # with one more name: the operator holds both names, on its port.
        executor = _StateSpy()
        context.executor_manager.executor = executor
        context.tuple_processing_manager.current_input_port_id = PortIdentity(1, False)

        data_processor.process_state(State({"i": 0}))
        data_processor.process_state(State({"i": 0}))
        data_processor.process_state(State({"i": 0, "j": 1}))

        assert executor.seen == [({"i": 0}, 1), ({"i": 0}, 1), ({"i": 0, "j": 1}, 1)]
        assert executor.loop_variables == {"i": 0, "j": 1}
        assert not context.exception_manager.has_exception()

    @pytest.mark.timeout(2)
    def test_reading_a_loop_variable_two_states_disagree_on_fails(
        self, context, data_processor, monkeypatch
    ):
        # Xiaozhen's case on #8642: inside a loop, a body operator upstream
        # returns i = 99 from produce_state_on_finish, after the loop's i = 0,
        # both at depth 0. A JVM operator whose setting refers to i fails;
        # this operator fails the same way when it reads i in process_tuple,
        # and outputs nothing.
        schema = Schema(raw_schema={"x": "INTEGER"})
        monkeypatch.setattr(
            context.output_manager,
            "get_output_schema",
            lambda *args, **kwargs: schema,
        )
        context.executor_manager.executor = _LoopVariableReader()
        tpm = context.tuple_processing_manager
        tpm.current_input_port_id = PortIdentity(0, False)

        data_processor.process_state(State({"i": 0}), 0)
        data_processor.process_state(State({"i": 99}), 0)
        assert not context.exception_manager.has_exception(), (
            "registering the two states does not fail; reading i does"
        )

        outputs = []

        def switch_and_collect():
            if tpm.current_output_tuple is not None:
                outputs.append(tpm.get_output_tuple())
            # Ends process_tuple's loop even when the operator raises.
            tpm.finished_current.set()

        data_processor._switch_context = switch_and_collect
        tpm.current_input_tuple = Tuple({"x": 0})
        data_processor.process_tuple()

        assert context.exception_manager.has_exception()
        exc_type, exc_value, _ = context.exception_manager.get_exc_info()
        assert exc_type is RuntimeError
        assert str(exc_value) == (
            "loop variable i got two different values in one iteration, 0 and 99: "
            "a loop's variables must not change inside its body"
        )
        assert outputs == []

    @pytest.mark.timeout(2)
    def test_registers_on_the_running_operator_only(self, context, data_processor):
        # The default lives on the class, so a registration written to the
        # class (instead of the running instance) would reach every operator.
        target, bystander = _StateSpy(), _StateSpy()
        context.executor_manager.executor = target
        context.tuple_processing_manager.current_input_port_id = PortIdentity(0, False)

        data_processor.process_state(State({"i": 5}))

        assert target.loop_variables == {"i": 5}
        assert not bystander.loop_variables
        assert not _StateSpy().loop_variables

    @pytest.mark.timeout(2)
    def test_reads_the_loop_variable_after_another_operators_state_arrives(
        self, context, data_processor, monkeypatch
    ):
        # Xiaozhen's scenario on #8642: inside a loop, a body operator upstream
        # returns its own state from produce_state_on_finish, which reaches
        # this operator after the loop's state, both at depth 0. The operator
        # must still read the loop's i, here in process_tuple.
        schema = Schema(raw_schema={"x": "INTEGER"})
        monkeypatch.setattr(
            context.output_manager,
            "get_output_schema",
            lambda *args, **kwargs: schema,
        )
        context.executor_manager.executor = _LoopVariableReader()
        tpm = context.tuple_processing_manager
        tpm.current_input_port_id = PortIdentity(0, False)

        data_processor.process_state(State({"i": 2}), 0)
        data_processor.process_state(State({"note": "from-body-op"}), 0)

        outputs = []

        def switch_and_collect():
            if tpm.current_output_tuple is not None:
                outputs.append(tpm.get_output_tuple())
            # Ends process_tuple's loop even when the operator raises.
            tpm.finished_current.set()

        data_processor._switch_context = switch_and_collect
        tpm.current_input_tuple = Tuple({"x": 0})
        data_processor.process_tuple()

        assert not context.exception_manager.has_exception(), (
            context.exception_manager.get_exc_info()
        )
        assert [output["x"] for output in outputs] == [2]

    @pytest.mark.timeout(2)
    def test_an_inner_loops_value_wins_over_an_outer_one_arriving_after_it(
        self, context, data_processor
    ):
        # i = 1 from the outer loop (depth 1), i = 5 from the inner loop
        # (depth 0), then the outer message again: the operator reads the
        # inner i, as a JVM operator binds it.
        executor = _StateSpy()
        context.executor_manager.executor = executor
        context.tuple_processing_manager.current_input_port_id = PortIdentity(0, False)

        data_processor.process_state(State({"i": 1}), 1)
        data_processor.process_state(State({"i": 5}), 0)
        data_processor.process_state(State({"i": 1}), 1)

        assert executor.seen == [({"i": 1}, 0), ({"i": 5}, 0), ({"i": 5}, 0)]
        assert executor.loop_variables == {"i": 5}

    @pytest.mark.timeout(2)
    def test_a_loop_start_keeps_its_own_state_apart_from_the_loop_variables(
        self, context, data_processor
    ):
        # A LoopStart keeps its own loop variables on `state`, as on main; the
        # runtime registers the incoming message on `loop_variables`, so the
        # first-entry merge still merges the message into the LoopStart's own
        # variables and leaves the message itself unchanged.
        executor = _LoopStart()
        executor.open()
        context.executor_manager.executor = executor
        context.tuple_processing_manager.current_input_port_id = PortIdentity(0, False)

        state = State({"seed": 7})
        data_processor.process_state(state)

        assert executor.loop_variables == {"seed": 7}
        assert state == State({"seed": 7}), "the registered message is unchanged"
        assert executor.state == State({"i": 0, "seed": 7})
        # LoopStart forwards nothing on first entry.
        assert context.state_processing_manager.current_output_state is None
        assert not context.exception_manager.has_exception()


class TestExecutorSession:
    @pytest.mark.timeout(2)
    def test_exception_inside_session_is_reported_before_the_switch(
        self, context, data_processor
    ):
        # Order matters: MainLoop's _check_exception flushes pending
        # console messages and then immediately enters EXCEPTION_PAUSE,
        # so the stack trace must already be in the buffer at the moment
        # _executor_session calls _switch_context. Capture the buffer
        # state from inside the fake switch to pin that ordering.
        seen_at_switch = []

        def capturing_switch():
            seen_at_switch.extend(
                context.console_message_manager.get_messages(force_flush=True)
            )
            data_processor.switch_calls += 1

        data_processor._switch_context = capturing_switch

        with data_processor._executor_session() as session:
            assert session is not None
            raise RuntimeError("boom-from-executor")

        # Exception was routed into the manager so MainLoop's
        # _check_exception can see it.
        assert context.exception_manager.has_exception()
        exc_info = context.exception_manager.get_exc_info()
        assert exc_info[0] is RuntimeError
        assert "boom-from-executor" in str(exc_info[1])
        # And the stack-trace console message was queued *before* the
        # finally-clause switch — without this, the worker would pause
        # before ever sending the error to the coordinator.
        assert len(seen_at_switch) == 1
        msg = seen_at_switch[0]
        assert msg.worker_id == "test-worker"
        assert msg.msg_type == ConsoleMessageType.ERROR
        assert "RuntimeError: boom-from-executor" in msg.title
        # Exit always switches back to MainLoop, even on the failure path.
        assert data_processor.switch_calls == 1

    @pytest.mark.timeout(2)
    def test_clean_session_does_not_record_an_exception(self, context, data_processor):
        with data_processor._executor_session():
            pass

        assert not context.exception_manager.has_exception()
        assert (
            list(context.console_message_manager.get_messages(force_flush=True)) == []
        )
        # Even on the success path, the finally clause yields control
        # back to MainLoop exactly once.
        assert data_processor.switch_calls == 1


_PORT_0_SCHEMA = Schema(raw_schema={"k": "INTEGER"})
_PORT_1_SCHEMA = Schema(raw_schema={"html": "STRING"})


class TestSetOutputTupleRoutesByPort:
    """Each produced tuple is finalized against the schema of the output port
    it targets, and that port is handed to MainLoop next to the tuple."""

    @pytest.fixture
    def two_port_context(self, context):
        context.output_manager.add_output_port(
            PortIdentity(0, internal=False), _PORT_0_SCHEMA
        )
        context.output_manager.add_output_port(
            PortIdentity(1, internal=False), _PORT_1_SCHEMA
        )
        return context

    @staticmethod
    def _capture_outputs(context, data_processor):
        """Record (tuple, port) as MainLoop would see it at each switch."""
        seen = []
        tpm = context.tuple_processing_manager

        def fake_switch():
            data_processor.switch_calls += 1
            if tpm.current_output_tuple is not None:
                seen.append(tpm.get_output_tuple_and_port())

        data_processor._switch_context = fake_switch
        return seen

    def test_port_output_is_finalized_against_its_ports_schema(
        self, two_port_context, data_processor
    ):
        seen = self._capture_outputs(two_port_context, data_processor)

        data_processor._set_output_tuple(iter([PortOutput({"html": "<p/>"}, 1)]))

        ((tuple_, port),) = seen
        assert port == 1
        assert tuple_ == Tuple({"html": "<p/>"})
        assert tuple_._schema is _PORT_1_SCHEMA
        assert two_port_context.tuple_processing_manager.finished_current.is_set()

    def test_port_output_to_port_0_is_finalized_against_port_0(
        self, two_port_context, data_processor
    ):
        seen = self._capture_outputs(two_port_context, data_processor)

        data_processor._set_output_tuple(iter([PortOutput({"k": 1}, port=0)]))

        ((tuple_, port),) = seen
        assert port == 0
        assert tuple_._schema is _PORT_0_SCHEMA

    @pytest.mark.parametrize(
        "bare", [{"k": 1}, Tuple({"k": 1}), [{"k": 1}]], ids=["dict", "Tuple", "list"]
    )
    def test_a_bare_yield_on_a_two_port_operator_raises_naming_the_ports(
        self, two_port_context, data_processor, bare
    ):
        # Even a row valid on port 0 must name its port, so a forgotten
        # wrapper is never routed to port 0 silently.
        seen = self._capture_outputs(two_port_context, data_processor)
        with pytest.raises(
            ValueError,
            match=r"2 output ports \[0, 1\].*PortOutput\(value, port=0\)",
        ):
            data_processor._set_output_tuple(iter([bare]))
        assert seen == []

    def test_a_bare_dataframe_row_names_the_dataframe(
        self, two_port_context, data_processor
    ):
        # A batch UDF's bare DataFrame reaches here as pandas.Series rows.
        self._capture_outputs(two_port_context, data_processor)
        row = pandas.DataFrame({"k": [1]}).iloc[0]
        with pytest.raises(ValueError, match=r"row of a DataFrame.*wrap the whole"):
            data_processor._set_output_tuple(iter([row]))

    def test_a_bare_yield_after_a_port_output_raises_at_the_bare_one(
        self, two_port_context, data_processor
    ):
        seen = self._capture_outputs(two_port_context, data_processor)
        with pytest.raises(ValueError, match="got a bare dict"):
            data_processor._set_output_tuple(
                iter([PortOutput({"k": 1}, port=0), {"k": 2}])
            )
        assert [(t.as_dict(), p) for t, p in seen] == [({"k": 1}, 0)]

    def test_a_bare_none_on_a_two_port_operator_means_no_output(
        self, two_port_context, data_processor
    ):
        seen = self._capture_outputs(two_port_context, data_processor)

        data_processor._set_output_tuple(iter([None]))

        assert seen == []
        assert two_port_context.tuple_processing_manager.finished_current.is_set()

    @pytest.mark.timeout(2)
    def test_a_bare_yield_on_a_two_port_operator_is_reported_to_the_udf_author(
        self, two_port_context, data_processor
    ):
        self._capture_outputs(two_port_context, data_processor)
        with data_processor._executor_session():
            data_processor._set_output_tuple(iter([{"k": 1}]))
        exc_info = two_port_context.exception_manager.get_exc_info()
        assert exc_info[0] is ValueError
        assert "every output must name its port" in str(exc_info[1])

    def test_a_bare_yield_on_a_one_port_operator_goes_to_port_0(
        self, context, data_processor
    ):
        context.output_manager.add_output_port(
            PortIdentity(0, internal=False), _PORT_0_SCHEMA
        )
        seen = self._capture_outputs(context, data_processor)

        data_processor._set_output_tuple(iter([{"k": 1}]))

        ((tuple_, port),) = seen
        assert port == 0
        assert tuple_._schema is _PORT_0_SCHEMA

    def test_mixed_outputs_keep_their_own_ports_in_order(
        self, two_port_context, data_processor
    ):
        seen = self._capture_outputs(two_port_context, data_processor)

        data_processor._set_output_tuple(
            iter(
                [
                    PortOutput({"k": 1}, port=0),
                    PortOutput([{"html": "a"}, {"html": "b"}], port=1),
                    PortOutput({"k": 2}, port=0),
                ]
            )
        )

        assert [(t.as_dict(), p) for t, p in seen] == [
            ({"k": 1}, 0),
            ({"html": "a"}, 1),
            ({"html": "b"}, 1),
            ({"k": 2}, 0),
        ]

    def test_a_port_1_row_sent_to_port_0_fails_port_0_validation(
        self, two_port_context, data_processor
    ):
        # The same row that is valid on port 1 is rejected on port 0 through
        # the existing finalize/validate_schema error path.
        self._capture_outputs(two_port_context, data_processor)
        with pytest.raises(KeyError, match="html"):
            data_processor._set_output_tuple(iter([PortOutput({"html": "<p/>"}, 0)]))

    def test_a_port_0_row_sent_to_port_1_fails_port_1_validation(
        self, two_port_context, data_processor
    ):
        self._capture_outputs(two_port_context, data_processor)
        with pytest.raises(KeyError, match="k"):
            data_processor._set_output_tuple(iter([PortOutput({"k": 1}, 1)]))

    @pytest.mark.parametrize(
        "value",
        [
            {"k": 1},
            pandas.DataFrame({"k": [1]}),
            pandas.DataFrame({"k": []}),
            [],
            None,
        ],
        ids=["row", "frame", "empty-frame", "empty-list", "None"],
    )
    def test_an_unknown_port_raises_naming_the_port(
        self, two_port_context, data_processor, value
    ):
        # The port is checked before the value is expanded into rows, so a
        # wrong port is caught even when the value has no rows.
        self._capture_outputs(two_port_context, data_processor)
        with pytest.raises(ValueError, match=r"output port 7.*\[0, 1\]"):
            data_processor._set_output_tuple(iter([PortOutput(value, 7)]))

    @pytest.mark.timeout(2)
    def test_an_unknown_port_is_reported_to_the_udf_author(
        self, two_port_context, data_processor
    ):
        # Inside an executor session (as in process_tuple / on_finish), the
        # ValueError reaches the exception manager, i.e. the UDF's console.
        self._capture_outputs(two_port_context, data_processor)
        with data_processor._executor_session():
            data_processor._set_output_tuple(iter([PortOutput({"k": 1}, 7)]))
        exc_info = two_port_context.exception_manager.get_exc_info()
        assert exc_info[0] is ValueError
        assert "output port 7" in str(exc_info[1])

    @pytest.mark.parametrize(
        "empty", [[], pandas.DataFrame({"html": []})], ids=["list", "frame"]
    )
    def test_an_empty_value_on_a_valid_port_sends_nothing(
        self, two_port_context, data_processor, empty
    ):
        seen = self._capture_outputs(two_port_context, data_processor)

        data_processor._set_output_tuple(iter([PortOutput(empty, port=1)]))

        assert seen == []
        assert two_port_context.tuple_processing_manager.finished_current.is_set()

    def test_none_output_targets_its_port_without_finalizing(
        self, two_port_context, data_processor
    ):
        tpm = two_port_context.tuple_processing_manager
        ports = []

        def fake_switch():
            ports.append((tpm.current_output_tuple, tpm.current_output_port))

        data_processor._switch_context = fake_switch
        data_processor._set_output_tuple(iter([PortOutput(None, 1)]))

        assert (None, 1) in ports


class TestRunInvariant:
    """
    `run()` enforces that exactly one of marker / state / tuple is queued per
    iteration. The invariant raises a RuntimeError otherwise — that branch
    is otherwise unreachable in the integration tests, so cover it directly.
    """

    @staticmethod
    def _drive_run_synchronously(context, monkeypatch) -> DataProcessor:
        # `run()` opens with a condition.wait() so MainLoop can hand off
        # control. Stub that out so the test thread can call run() directly
        # and reach the invariant check on the very first iteration without
        # any cross-thread coordination.
        cond = context.tuple_processing_manager.context_switch_condition
        monkeypatch.setattr(cond, "wait", lambda *a, **kw: None)
        return DataProcessor(context)

    @pytest.mark.timeout(2)
    def test_zero_queued_inputs_raises_invariant_error(self, context, monkeypatch):
        dp = self._drive_run_synchronously(context, monkeypatch)
        # Nothing is set on tpm/spm — has_marker + has_state + has_tuple == 0.
        with pytest.raises(RuntimeError) as excinfo:
            dp.run()
        assert "expected exactly one queued input" in str(excinfo.value)
        assert "marker=False, state=False, tuple=False" in str(excinfo.value)

    @pytest.mark.timeout(2)
    def test_hands_a_queued_state_its_loop_counter(self, context, monkeypatch):
        # MainLoop queues a state message with the nesting depth its envelope
        # carried; run() passes both on, so the operator can tell an inner
        # loop's value from an outer one's.
        dp = self._drive_run_synchronously(context, monkeypatch)
        spm = context.state_processing_manager
        spm.current_input_state = State({"i": 1})
        spm.current_input_loop_counter = 1
        calls = []

        def record(state, loop_counter):
            calls.append((state, loop_counter))
            dp.stop()

        monkeypatch.setattr(dp, "process_state", record)
        dp.run()

        assert calls == [(State({"i": 1}), 1)]

    @pytest.mark.timeout(2)
    def test_two_queued_inputs_raises_invariant_error(self, context, monkeypatch):
        dp = self._drive_run_synchronously(context, monkeypatch)
        # Populate two slots — has_marker + has_tuple == 2.
        context.tuple_processing_manager.current_internal_marker = StartChannel(0)
        context.tuple_processing_manager.current_input_tuple = ("payload",)
        with pytest.raises(RuntimeError) as excinfo:
            dp.run()
        assert "expected exactly one queued input" in str(excinfo.value)
        assert "marker=True" in str(excinfo.value)
        assert "tuple=True" in str(excinfo.value)


class _ReturningExecutor:
    """process_tuple uses `return` instead of `yield`."""

    def process_tuple(self, tuple_, port_id):
        return tuple_


class TestUDFOutputMistakes:
    @pytest.fixture
    def output_schema(self, context, monkeypatch):
        schema = Schema(raw_schema={"x": "INTEGER"})
        monkeypatch.setattr(
            context.output_manager,
            "get_output_schema",
            lambda *args, **kwargs: schema,
        )
        return schema

    @pytest.mark.timeout(2)
    def test_process_tuple_return_says_to_yield(self, context, data_processor):
        context.executor_manager.executor = _ReturningExecutor()
        context.tuple_processing_manager.current_input_tuple = Tuple({"x": 1})

        def switch_and_stop():
            data_processor.switch_calls += 1
            context.tuple_processing_manager.finished_current.set()

        data_processor._switch_context = switch_and_stop
        data_processor.process_tuple()

        exc_info = context.exception_manager.get_exc_info()
        assert exc_info[0] is TypeError
        assert "process_tuple must `yield` results, not `return` them" in str(
            exc_info[1]
        )

    def test_dict_of_dataframes_says_to_yield_the_dataframe(
        self, data_processor, output_schema
    ):
        import pandas

        with pytest.raises(TypeError) as exc_info:
            data_processor._set_output_tuple(
                iter([{"x": pandas.DataFrame({"x": [1]})}])
            )
        assert "yield the DataFrame itself instead of a dict" in str(exc_info.value)

    def test_dataframe_hint_looks_inside_a_port_output(
        self, data_processor, output_schema
    ):
        import pandas

        with pytest.raises(TypeError) as exc_info:
            data_processor._set_output_tuple(
                iter([PortOutput({"x": pandas.DataFrame({"x": [1]})}, port=0)])
            )
        assert "yield the DataFrame itself instead of a dict" in str(exc_info.value)

    def test_schema_mismatch_points_to_output_columns(
        self, data_processor, output_schema
    ):
        with pytest.raises(KeyError) as exc_info:
            data_processor._set_output_tuple(iter([{"y": 1}]))
        message = str(exc_info.value)
        assert "expected but missing" in message
        assert "Extra output column(s)" in message


class _FinishReturningExecutor:
    """on_finish uses `return` instead of `yield`."""

    def produce_state_on_finish(self, port_id):
        return None

    def on_finish(self, port_id):
        return {"x": 1}


class TestUDFOutputMistakesFollowUp:
    def _use_schema(self, context, monkeypatch, raw_schema):
        schema = Schema(raw_schema=raw_schema)
        monkeypatch.setattr(
            context.output_manager,
            "get_output_schema",
            lambda *args, **kwargs: schema,
        )

    def test_dict_holding_a_dataframe_into_a_binary_column_still_works(
        self, context, data_processor, monkeypatch
    ):
        import pandas

        # BINARY columns pickle any value, so this is valid output on main.
        self._use_schema(context, monkeypatch, {"result": "BINARY"})
        data_processor._set_output_tuple(
            iter([{"result": pandas.DataFrame({"x": [1]})}])
        )
        assert context.tuple_processing_manager.finished_current.is_set()

    def test_wrong_column_type_points_to_output_columns(
        self, context, data_processor, monkeypatch
    ):
        self._use_schema(context, monkeypatch, {"x": "INTEGER"})
        with pytest.raises(TypeError) as exc_info:
            data_processor._set_output_tuple(iter([{"x": "not a number"}]))
        message = str(exc_info.value)
        assert "Unmatched type for field 'x'" in message
        assert "Extra output column(s)" in message

    @pytest.mark.timeout(2)
    def test_on_finish_return_says_to_yield(self, context, data_processor):
        context.executor_manager.executor = _FinishReturningExecutor()
        data_processor.process_internal_marker(EndChannel(0))
        exc_info = context.exception_manager.get_exc_info()
        assert exc_info[0] is TypeError
        assert "on_finish must `yield` results, not `return` them" in str(exc_info[1])

    def test_misspelled_column_next_to_a_dataframe_gets_the_column_hint(
        self, context, data_processor, monkeypatch
    ):
        import pandas

        # The DataFrame is fine (BINARY column); the column name is wrong.
        self._use_schema(context, monkeypatch, {"result": "BINARY"})
        with pytest.raises(KeyError) as exc_info:
            data_processor._set_output_tuple(
                iter([{"res": pandas.DataFrame({"x": [1]})}])
            )
        message = str(exc_info.value)
        assert "Extra output column(s)" in message
        assert "dict of DataFrames" not in message

    def test_dataframe_in_a_non_binary_column_says_to_yield_the_dataframe(
        self, context, data_processor, monkeypatch
    ):
        import pandas

        self._use_schema(context, monkeypatch, {"result": "STRING"})
        with pytest.raises(TypeError) as exc_info:
            data_processor._set_output_tuple(
                iter([{"result": pandas.DataFrame({"x": [1]})}])
            )
        assert "yield the DataFrame itself" in str(exc_info.value)

    def test_missing_column_is_reported_even_with_a_dataframe_in_another_column(
        self, context, data_processor, monkeypatch
    ):
        import pandas

        # The real problem is the missing "count" column, not the DataFrame.
        self._use_schema(
            context,
            monkeypatch,
            {"name": "STRING", "count": "INTEGER", "stats": "STRING"},
        )
        with pytest.raises(KeyError) as exc_info:
            data_processor._set_output_tuple(
                iter([{"name": "a", "stats": pandas.DataFrame({"v": [1]})}])
            )
        message = str(exc_info.value)
        assert "'count'" in message and "expected but missing" in message
        assert "DataFrame" not in message.split("]")[-1]

    def test_dataframe_hint_names_the_column_and_keeps_the_original_error(
        self, context, data_processor, monkeypatch
    ):
        import pandas

        self._use_schema(context, monkeypatch, {"r": "LARGE_BINARY"})
        with pytest.raises(TypeError) as exc_info:
            data_processor._set_output_tuple(
                iter([{"r": pandas.DataFrame({"x": [1]})}])
            )
        message = str(exc_info.value)
        assert "Unmatched type for field 'r'" in message
        assert "column 'r'" in message

    def test_column_hint_mentions_the_source_udf_columns_setting(
        self, context, data_processor, monkeypatch
    ):
        self._use_schema(context, monkeypatch, {"x": "INTEGER"})
        with pytest.raises(KeyError) as exc_info:
            data_processor._set_output_tuple(iter([{"y": 1}]))
        assert "'Columns'" in str(exc_info.value)
