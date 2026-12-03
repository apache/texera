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
from typing import Dict, Iterator, Union

from core.architecture.managers import Context
from core.models import AttributeType, Schema, State, TableLike, TupleLike
from core.models.internal_marker import EndChannel, PortMarker, StartChannel
from core.models.operator import require_yielded
from core.models.port_output import PortOutput
from core.models.table import all_output_to_port_tuples
from core.util import Stoppable
from core.util.console_message.replace_print import replace_print
from core.util.runnable import Runnable
from proto.org.apache.texera.amber.core import PortIdentity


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
            # MainLoop is single-threaded and sets at most one of
            # current_internal_marker / current_input_state /
            # current_input_tuple per cycle before switching to here, so
            # exactly one slot must be populated on every iteration.
            if has_marker + has_state + has_tuple != 1:
                raise RuntimeError(
                    "DataProcessor expected exactly one queued input per "
                    f"iteration, got marker={has_marker}, state={has_state}, "
                    f"tuple={has_tuple}"
                )
            if has_marker:
                self.process_internal_marker(tpm.get_internal_marker())
            elif has_state:
                self.process_state(
                    spm.get_input_state(), spm.current_input_loop_counter
                )
            else:
                self.process_tuple()

    def process_internal_marker(self, internal_marker: PortMarker) -> None:
        if not isinstance(internal_marker, PortMarker):
            raise TypeError("expected a PortMarker")
        with self._executor_session(internal_marker.port_id) as (executor, port_id):
            if isinstance(internal_marker, StartChannel):
                self._set_output_state(executor.produce_state_on_start(port_id))
            elif isinstance(internal_marker, EndChannel):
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
                self._set_output_tuple(
                    require_yielded(
                        executor.process_tuple(tuple_, port_id), "process_tuple"
                    )
                )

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

    def _set_output_tuple(
        self, output_iterator: Iterator[Union[TupleLike, TableLike, PortOutput, None]]
    ) -> None:
        """
        Set the output tuple after processing by the executor.

        Each tuple is finalized against the schema of the output port it
        targets: `PortOutput.port`, or port 0 for a bare value. That port is
        handed to MainLoop next to the tuple.

        An operator with two or more output ports must name the port of every
        output, so a bare value there raises a ValueError instead of quietly
        going to port 0. A bare None still means "no output".
        """
        tpm = self._context.tuple_processing_manager
        output_manager = self._context.output_manager
        ports = output_manager.get_external_port_indices()
        # Look up each port's schema once per call, not once per tuple.
        schemas: Dict[int, Schema] = {}
        for output in output_iterator:
            # output could be a None, a TupleLike, or a TableLike, optionally
            # wrapped in a PortOutput.
            if (
                len(ports) > 1
                and output is not None
                and not isinstance(output, PortOutput)
            ):
                # A batch UDF's bare DataFrame arrives here split into rows.
                got = (
                    "row of a DataFrame (pandas.Series); wrap the whole DataFrame"
                    if isinstance(output, pandas.Series)
                    else type(output).__name__
                )
                raise ValueError(
                    f"this operator has {len(ports)} output ports {ports}, so "
                    f"every output must name its port, e.g. "
                    f"yield PortOutput(value, port={ports[0]}); got a bare "
                    f"{got}"
                )
            if isinstance(output, PortOutput) and output.port not in schemas:
                # Check the named port before expanding the value, so a wrong
                # port raises even when the value has no rows.
                schemas[output.port] = output_manager.get_output_schema(
                    PortIdentity(output.port)
                )
            for output_tuple, port in all_output_to_port_tuples(output):
                if output_tuple is not None:
                    schema = schemas.get(port)
                    if schema is None:
                        schema = output_manager.get_output_schema(PortIdentity(port))
                        schemas[port] = schema
                    try:
                        output_tuple.finalize(schema)
                    except (KeyError, TypeError) as error:
                        # Only explain on failure, so valid rows are not inspected.
                        # Explain against what the UDF wrapped, not the wrapper.
                        raise self._explain_schema_mismatch(
                            (
                                output.value
                                if isinstance(output, PortOutput)
                                else output
                            ),
                            schema,
                            error,
                        ) from error
                self._switch_context()
                tpm.current_output_tuple = output_tuple
                tpm.current_output_port = port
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
