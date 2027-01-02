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

from contextlib import contextmanager

import pandas
from threading import Event
from typing import Iterator, Optional

from core.architecture.managers import Context
from core.models import AttributeType, Schema, State, TupleLike
from core.models.internal_marker import EndChannel, PortMarker, StartChannel
from core.models.operator import require_yielded
from core.models.table import all_output_to_tuple
from core.util import Stoppable
from core.util.console_message.replace_print import replace_print
from core.util.runnable import Runnable


class DataProcessor(Runnable, Stoppable):
    def __init__(self, context: Context):
        self._running = Event()
        self._context = context

    def run(self) -> None:
        """
        Start the data processing loop. Wait for context switch conditions to be met,
        then continuously process markers or tuples until stopped.
        """
        with self._context.tuple_processing_manager.context_switch_condition:
            self._context.tuple_processing_manager.context_switch_condition.wait()
        self._running.set()
        self._check_and_process_debug_command()
        while self._running.is_set():
            tpm = self._context.tuple_processing_manager
            spm = self._context.state_processing_manager
            has_marker = tpm.current_internal_marker is not None
            has_state = spm.current_input_state is not None
            has_tuple = tpm.current_input_tuple is not None
            has_frame = tpm.current_input_frame is not None
            # MainLoop is single-threaded and sets at most one of
            # current_internal_marker / current_input_state /
            # current_input_tuple / current_input_frame per cycle before
            # switching to here, so exactly one slot must be populated on
            # every iteration.
            if has_marker + has_state + has_tuple + has_frame != 1:
                raise RuntimeError(
                    "DataProcessor expected exactly one queued input per "
                    f"iteration, got marker={has_marker}, state={has_state}, "
                    f"tuple={has_tuple}, frame={has_frame}"
                )
            if has_marker:
                self.process_internal_marker(tpm.get_internal_marker())
            elif has_state:
                self.process_state(
                    spm.get_input_state(), spm.current_input_loop_counter
                )
            elif has_frame:
                self.process_frame()
            else:
                self.process_tuple()

    def process_internal_marker(self, internal_marker: PortMarker) -> None:
        if not isinstance(internal_marker, PortMarker):
            raise TypeError("expected a PortMarker")
        with self._executor_session(internal_marker.port_id) as (executor, port_id):
            if isinstance(internal_marker, StartChannel):
                self._set_output_state(executor.produce_state_on_start(port_id))
            elif isinstance(internal_marker, EndChannel):
                # The operator finishes the port: bind its loop variables, in
                # case no tuple did (a port with no rows, or a source).
                executor.bind_loop_variables()
                self._set_output_state(executor.produce_state_on_finish(port_id))
                # Flush the state to MainLoop before producing tuples so the
                # state and the tuple stream don't share a single switch.
                self._switch_context()
                self._declare_input_schema(executor, port_id)
                self._set_output_tuple(
                    require_yielded(executor.on_finish(port_id), "on_finish")
                )

    def _declare_input_schema(self, executor, port_id: int) -> None:
        """
        Tell the executor what the finishing port was declared to carry, so an
        operator handed no rows can still say what its columns were.

        The marker names the port by number, but a port is registered under its
        whole identity, so the channel the marker arrived on is what can name
        the port object holding the schema.
        """
        channel_id = self._context.current_input_channel_id
        if channel_id is None:
            return
        try:
            port_identity = self._context.input_manager.get_port_id(channel_id)
        except KeyError:
            # A channel the input manager does not know is no port of ours.
            return
        executor.input_schemas[port_id] = self._context.input_manager.get_port(
            port_identity
        ).get_schema()

    def process_state(self, state: State, loop_counter: int = 0) -> None:
        """
        Process an input marker by invoking appropriate state
        or tuple generation based on the marker type.
        """
        with self._executor_session() as (executor, port_id):
            # Register the state message, with the nesting depth its envelope
            # carried, before the callback runs, so process_state (and every
            # call after it) can read its values in self.loop_variables.
            executor.register_state(state, loop_counter)
            self._set_output_state(executor.process_state(state, port_id))

    def process_tuple(self) -> None:
        """
        Process an input tuple by invoking the executor's tuple processing method.
        """
        finished_current = self._context.tuple_processing_manager.finished_current
        while not finished_current.is_set():
            with self._executor_session() as (executor, port_id):
                tuple_ = self._context.tuple_processing_manager.get_input_tuple()
                # The operator sees data: bind its loop variables (only the
                # first tuple, on any port, does).
                executor.bind_loop_variables()
                self._set_output_tuple(
                    require_yielded(
                        executor.process_tuple(tuple_, port_id), "process_tuple"
                    )
                )

    def process_frame(self) -> None:
        """
        Hand a table operator a batch of input rows, which it only keeps until
        the port finishes, as process_tuple would for each row.
        """
        with self._executor_session() as (executor, port_id):
            frame = self._context.tuple_processing_manager.get_input_frame()
            # The operator sees data: bind its loop variables, as before its
            # first tuple.
            executor.bind_loop_variables()
            executor.collect_frame(frame, port_id)

    @contextmanager
    def _executor_session(self, marker_port_id: int | None = None):
        """
        Open one executor invocation: hand back (executor, port_id) under a
        print-capture session, route any exception to the exception manager
        and queue the stack trace as a console message, and always switch
        back to MainLoop on exit. Reporting must happen *before* the
        switch: MainLoop's post-switch hook flushes console messages and
        then enters EXCEPTION_PAUSE, so anything queued after the switch
        would arrive at the coordinator only after the worker resumes.
        """
        try:
            executor = self._context.executor_manager.executor
            port_id = (
                self._context.tuple_processing_manager.get_input_port_id()
                if marker_port_id is None
                else marker_port_id
            )
            with replace_print(
                self._context.worker_id,
                self._context.console_message_manager.print_buf,
            ):
                yield executor, port_id
        except Exception as err:
            self._context.report_exception(err)
        finally:
            self._switch_context()

    def _set_output_tuple(self, output_iterator: Iterator[Optional[TupleLike]]) -> None:
        """
        Set the output tuple after processing by the executor.
        """
        for output in output_iterator:
            # output could be a None, a TupleLike, or a TableLike.
            for output_tuple in all_output_to_tuple(output):
                if output_tuple is not None:
                    schema = self._context.output_manager.get_port().get_schema()
                    try:
                        output_tuple.finalize(schema)
                    except (KeyError, TypeError) as error:
                        # Only explain on failure, so valid rows are not inspected.
                        raise self._explain_schema_mismatch(
                            output, schema, error
                        ) from error
                self._switch_context()
                self._context.tuple_processing_manager.current_output_tuple = (
                    output_tuple
                )
                self._switch_context()
        self._context.tuple_processing_manager.finished_current.set()

    @staticmethod
    def _explain_schema_mismatch(output, schema: Schema, error: Exception) -> Exception:
        """
        Rebuild a schema check failure with a hint on how to fix the output,
        keeping the original message. The schema check reports missing or
        extra columns (KeyError) before wrong types (TypeError), so only a
        TypeError can be caused by a DataFrame sitting in a column; a
        DataFrame is valid in a BINARY column, where it is pickled.
        """
        message = error.args[0] if error.args else str(error)
        if isinstance(error, TypeError) and isinstance(output, dict):
            columns = set(schema.get_attr_names())
            for key, value in output.items():
                if (
                    isinstance(value, pandas.DataFrame)
                    and key in columns
                    and schema.get_attr_type(key) != AttributeType.BINARY
                ):
                    return TypeError(
                        f"{message} A DataFrame was put in column '{key}'. To "
                        "output its rows, yield the DataFrame itself instead of "
                        "a dict; to keep it as one value, make the column binary."
                    )
        return type(error)(
            f"{message} The yielded columns and their types must match the "
            "operator's output columns: 'Retain input columns' and 'Extra output "
            "column(s)' for a Python UDF, or 'Columns' for a 1-out Python UDF."
        )

    def _set_output_state(self, output_state: State) -> None:
        """
        Set the output state after processing by the executor.
        """
        if output_state is not None and not isinstance(output_state, State):
            output_state = State(output_state)
        self._context.state_processing_manager.current_output_state = output_state

    def _switch_context(self) -> None:
        """
        Notify the MainLoop thread and wait here until being switched back.
        """
        with self._context.tuple_processing_manager.context_switch_condition:
            self._context.tuple_processing_manager.context_switch_condition.notify()
            self._context.tuple_processing_manager.context_switch_condition.wait()
        self._check_and_process_debug_command()

    def _check_and_process_debug_command(self) -> None:
        """
        If a debug command is available, invokes the debugger from this frame.
        """
        if self._context.debug_manager.has_debug_command():
            # Let debugger trace from the current frame.
            # This line will also trigger cmdloop in the debugger.
            # This line has no side effects on the current debugger state.
            self._context.debug_manager.debugger.set_trace()

    def stop(self):
        self._running.clear()
