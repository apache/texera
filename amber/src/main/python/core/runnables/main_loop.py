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

import copy
import math
import threading
import time
import typing
from loguru import logger
from overrides import overrides
from pampy import match
from typing import Any, Iterator, Mapping, Optional

from core.architecture.managers.context import Context
from core.architecture.managers.pause_manager import PauseType
from core.architecture.rpc.async_rpc_client import AsyncRPCClient
from core.architecture.rpc.async_rpc_server import AsyncRPCServer
from core.models import (
    InternalQueue,
    StateFrame,
    Table,
    Tuple,
)
from core.models.internal_marker import StartChannel, EndChannel
from core.models.internal_queue import (
    DataElement,
    DCMElement,
    ECMElement,
    InternalQueueElement,
)
from core.models.operator import (
    LOOP_VARIABLES,
    LoopEndOperator,
    LoopStartOperator,
    without_definitions,
)
from core.models.state import State
from core.runnables.data_processor import DataProcessor
from core.storage.document_factory import DocumentFactory
from core.storage.vfs_uri_factory import VFSURIFactory
from core.util import StoppableQueueBlockingRunnable, get_one_of
from core.util.console_message.replace_print import replace_print
from core.util.console_message.timestamp import current_time_in_local_timezone
from core.util.customized_queue.queue_base import QueueElement
from core.util.virtual_identity import get_logical_op_id
from proto.org.apache.texera.amber.core import (
    ActorVirtualIdentity,
    PortIdentity,
    ChannelIdentity,
    EmbeddedControlMessageIdentity,
    OperatorIdentity,
)
from proto.org.apache.texera.amber.engine.architecture.rpc import (
    ConsoleMessage,
    ControlInvocation,
    ConsoleMessageType,
    ReturnInvocation,
    PortCompletedRequest,
    EmptyRequest,
    ConsoleMessageTriggeredRequest,
    EmbeddedControlMessageType,
    EmbeddedControlMessage,
    AsyncRpcContext,
    ControlRequest,
    JumpToOperatorRegionRequest,
)
from proto.org.apache.texera.amber.engine.architecture.worker import (
    WorkerState,
)


def _conflict(name: str, earlier: Any, later: Any) -> RuntimeError:
    """The error for a loop variable that got two different values in one
    iteration at one depth, as a JVM operator words it (StateReferenceBinding)
    and as reading the name in ``Operator.loop_variables`` raises it."""
    return RuntimeError(
        f"loop variable {name} got two different values in one iteration, "
        f"{earlier} and {later}: a loop's variables must not change inside its "
        "body"
    )


def _same(earlier: Any, later: Any) -> bool:
    """Whether a loop variable that holds ``earlier`` keeps its value as
    ``later``: Python's ``==``, except that NaN equals NaN, also inside lists,
    tuples and dicts. Under ``==`` a NaN equals no float, itself included, so
    neither would a NaN that process_state computes again."""
    if earlier is later:
        return True
    if isinstance(earlier, float) and isinstance(later, float):
        return earlier == later or (math.isnan(earlier) and math.isnan(later))
    if (isinstance(earlier, list) and isinstance(later, list)) or (
        isinstance(earlier, tuple) and isinstance(later, tuple)
    ):
        return len(earlier) == len(later) and all(map(_same, earlier, later))
    if isinstance(earlier, dict) and isinstance(later, dict):
        return earlier.keys() == later.keys() and all(
            _same(value, later[key]) for key, value in earlier.items()
        )
    return earlier == later


def _change(name: str, earlier: Any, later: Any) -> RuntimeError:
    """The error for a process_state that gives a loop variable another
    value."""
    return RuntimeError(
        f"process_state changed loop variable {name} from {earlier} to {later}: "
        "a loop's variables must not change inside its body; send the new value "
        "under a new name"
    )


def _check_once(values: Mapping[str, Any], state: Mapping[str, Any], error) -> None:
    """Raise ``error(name, held, new)`` for the first name to which ``state``
    gives another value than the one ``values`` holds; an equal value
    (``_same``) is not another value."""
    for name, value in state.items():
        if name in values and not _same(values[name], value):
            raise error(name, values[name], value)


def _merge_once(values: dict, state: Mapping[str, Any], error=_conflict) -> None:
    """Merge ``state`` into ``values`` write-once: a name ``values`` lacks is
    added, a name it holds with an equal value (``_same``) is ignored, and a
    name it holds with another value raises ``error``, naming the variable,
    before anything of ``state`` is added."""
    _check_once(values, state, error)
    for name, value in state.items():
        values.setdefault(name, value)


class MainLoop(StoppableQueueBlockingRunnable):
    def __init__(
        self,
        worker_id: str,
        input_queue: InternalQueue,
        output_queue: InternalQueue,
    ):
        super().__init__(self.__class__.__name__, queue=input_queue)
        self._input_queue: InternalQueue = input_queue
        self._output_queue: InternalQueue = output_queue
        # Captured from the consumed StateFrame envelope when a matching
        # LoopEnd (loop_counter == 0) takes a state; used for the jump RPC
        # and the setup-config URI lookup (context.loop_start_port_uris).
        self._loop_start_id: str = ""
        # The loop variables of the iteration this worker runs, which a loop's
        # states (the ones stamped with their Loop Start) carried, or this
        # operator's process_state added to one: each name's value, per depth
        # (loop_counter). A worker runs one iteration, as each iteration
        # re-executes its regions on fresh workers. See _take_loop_state.
        self._loop_values: dict[int, dict[str, Any]] = {}
        # Per depth and input port, the names the loop's states that arrived
        # there carried: a loop's state that brings none new is a copy.
        self._loop_names: dict[tuple[int, int], set[str]] = {}
        # Whether this LoopEnd took an UNstamped counter-0 state. Paired with
        # _loop_start_id by _check_loop_state_arrived: taking one and never
        # capturing a stamp means the loop's own state reached here with its
        # stamp lost.
        self._took_unstamped_state: bool = False
        # Every state a LoopEnd takes for its own loop, stamped or not, merged
        # write-once (_merge_once) until its input ends, and handed to the
        # operator at EndChannel (see _consume_pending_loop_state for why the
        # table read must not overlap this worker's own materialization
        # reader). None until one arrives.
        self._collected: Optional[dict[str, Any]] = None
        # The names Loop Start's state listed under LOOP_VARIABLES, read at
        # EndChannel: the variables the back-edge saves besides the names the
        # update binds (_next_iteration_state).
        self._loop_start_names: frozenset[str] = frozenset()
        # Whether this worker, an inner LoopEnd, has reset its output for the
        # enclosing loop's iteration (_process_state_frame).
        self._reset_for_enclosing_iteration: bool = False

        self.context = Context(worker_id, input_queue)
        self._async_rpc_server = AsyncRPCServer(output_queue, context=self.context)
        self._async_rpc_client = AsyncRPCClient(output_queue, context=self.context)

        self.data_processor = DataProcessor(self.context)
        threading.Thread(
            target=self.data_processor.run, daemon=True, name="data_processor_thread"
        ).start()

    def _loop_start_base_uri(self) -> str:
        # The loop's bookkeeping base URI is setup config, keyed by the
        # captured id (see InitializeExecutorRequest.loopStartPortUris). Fail
        # loud on a missing entry: anything raised here is reported by the
        # caller's guard as an operator-facing error.
        uri = self.context.loop_start_port_uris.get(self._loop_start_id)
        if not uri:
            raise RuntimeError(
                f"no loop bookkeeping URI configured for LoopStart "
                f"'{self._loop_start_id}' "
                f"(have: {sorted(self.context.loop_start_port_uris)})"
            )
        return uri

    def _read_loop_input_table(self) -> Table:
        # The loop's input table is the Loop Start's input-port
        # materialization: the output doc of whatever feeds this loop level.
        # It is stable for the duration of the loop level that reads it -- the
        # back-edge rewrites only the state doc under the same base URI, never
        # this result doc. For an INNER loop that upstream is the outer Loop
        # Start, whose output doc is recreated on each OUTER iteration; that is
        # still stable across every inner iteration that reads it, which is the
        # window that matters here. Reading it means the table never has to
        # ride inside the State content through the loop body. Callers must
        # invoke this OUTSIDE the window where this worker's own materialization
        # reader is streaming -- see _consume_pending_loop_state.
        result_uri = VFSURIFactory.result_uri(self._loop_start_base_uri())
        document, schema = DocumentFactory.open_document(result_uri)
        # Normalize the same way as the only other reader of this doc: the
        # input-port reader casts every tuple to the doc's schema before it
        # reaches an operator (input_port_materialization_reader_runnable), so
        # this read must too -- two readers of one document normalizing
        # differently would diverge on the first storage/provider change.
        rows = []
        for tup in document.get():
            tup.cast_to_schema(schema)
            rows.append(tup)
        return Table(rows)

    def _consume_pending_loop_state(self, executor: LoopEndOperator) -> None:
        # Run the matching consume that _process_state_frame deferred.
        #
        # The loop's input table is read from the Loop Start's input-port
        # materialization (see _read_loop_input_table for its lifetime). The
        # read is deferred to here rather than done when the state arrives: at
        # arrival time THIS worker's own materialization reader is still
        # streaming its input, and in runs where this read overlapped that
        # reader, the reader failed with S3 "Access Denied" (which was MinIO's
        # answer for a deleted key; RustFS returns the standard NoSuchKey, so a
        # recurrence will surface under that code instead) while iterating a
        # lazily-pinned snapshot of a doc that region re-execution drops and
        # recreates. Removing the overlap made those failures stop; that the
        # overlap CAUSED them is the working hypothesis, not a ruled-out fact
        # -- a doc dropped under a live reader would break the reader with or
        # without this read -- so treat a recurrence as new evidence. By
        # EndChannel the reader has finished, so the two never overlap.
        if self._collected is None:
            return
        # The update and the condition read every state of the loop, merged;
        # Loop Start's list of its names is the runtime's, not theirs.
        values = dict(self._collected)
        names = values.pop(LOOP_VARIABLES, None)
        self._loop_start_names = frozenset(names or ())
        pending = State(values)
        executor.attach_loop_table(self._read_loop_input_table())
        # A Loop End has exactly one input port (port 0); the generated
        # operator's process_state ignores the port anyway. That single input
        # port is also what makes THIS a safe place for the read above:
        # EndChannel is PORT_ALIGNMENT (dispatched once every channel of the
        # port has delivered it) and each reader emits its EndChannel only
        # after its iterator is exhausted, so with one input port every reader
        # of this worker has finished before the read. A second input port
        # would break that -- alignment is per port -- and silently
        # reintroduce the reader/read overlap this deferral removes.
        # The user's `update` runs here, on the main loop thread rather than
        # inside DataProcessor._executor_session, so capture its prints
        # explicitly -- otherwise they go to the worker's stdout instead of
        # the console.
        with replace_print(
            self.context.worker_id, self.context.console_message_manager.print_buf
        ):
            # This deferred consume bypasses DataProcessor.process_state, so
            # register the state here too, before the callback runs. A
            # matching loop state is consumed at loop_counter == 0.
            executor.register_state(pending, 0)
            executor.process_state(pending, 0)

    def _jump_to_loop_start(
        self, executor: LoopEndOperator, coordinator_interface
    ) -> None:
        # Resolve the write address BEFORE the jump RPC so a misconfigured
        # loop does not rewind the schedule without a back-edge write.
        # Anything raised here (a missing URI, or a failed state write after
        # the jump) is reported by complete()'s guard as an operator-facing
        # error.
        uri = VFSURIFactory.state_uri(self._loop_start_base_uri())
        coordinator_interface.jump_to_operator_region(
            JumpToOperatorRegionRequest(OperatorIdentity(self._loop_start_id))
        )
        writer = DocumentFactory.create_document(uri, State.SCHEMA).writer("0")
        # The back-edge fires only after the matching LoopEnd consumed at
        # loop_counter == 0, so the next iteration's input starts at depth 0.
        writer.put_one(self._next_iteration_state(executor).to_tuple(0))
        writer.close()
        self._reset_loop_iteration()

    def _next_iteration_state(self, executor: LoopEndOperator) -> State:
        # The back-edge saves the loop's own variables for the next iteration,
        # with the values they ended with: Loop Start's variables and every
        # name the update bound when it ran. Loop Start's variables are the
        # names its state listed (LOOP_VARIABLES), with the upstream values it
        # merged and what earlier iterations saved. Every body operator sends
        # that state on, so it arrives here unless it reaches only an input
        # port that an operator reads before it has output ports; without it,
        # only the names the update binds are saved. A name a body operator
        # sent, which the update does not bind, is the body's result for this
        # iteration: the update and the condition read it, and saving it would
        # hand the next iteration a value for a name the body sends again,
        # which would then conflict. The update keeps such a value by binding
        # a name the body does not send: a running value (`best = max(best,
        # score)`, with `best` set by Loop Start) or a copy (`prev = score`).
        # An update that binds the body's own name (`score = score * 2`) makes
        # it a loop variable, so the body's value in the next iteration
        # conflicts with it at Loop End. A module, function or class the
        # update defined is never saved, nor a name that starts and ends with
        # two underscores (without_definitions).
        return without_definitions(
            {
                name: value
                for name, value in executor.state.items()
                if name in self._loop_start_names or name in executor.bound_names
            }
        )

    def _reset_loop_iteration(self) -> None:
        # Once the back-edge is written, forget what this iteration collected,
        # so a LoopEnd worker that ran another iteration would start it from
        # nothing: in particular, one that then takes only an unstamped state
        # fails _check_loop_state_arrived instead of passing on this stamp.
        self._loop_start_id = ""
        self._took_unstamped_state = False
        self._collected = None
        self._loop_start_names = frozenset()

    def _check_loop_state_arrived(self) -> None:
        # Keep the LOUD failure for a real loop state that lost its stamp
        # upstream. Taking unstamped states (in _process_state_frame) is right
        # for a body operator's own boundary state, but a hop that blanks the
        # envelope (the bug class #6660/#6661 fixed) makes the loop's own
        # state arrive unstamped too, with no LoopStart left to jump back to.
        #
        # The two cases are told apart once the input port is done rather than
        # on arrival: a LoopEnd that took an unstamped state and never a
        # stamped one cannot have been looking at a body operator's
        # boundary state -- its own state never arrived. Deciding at EndChannel
        # is order-independent (the body operator's state may arrive before or
        # after the loop's; EndChannel is PORT_ALIGNMENT, so every channel on
        # the port has been drained) and reads nothing out of the State, so it
        # keeps working once the input table stops riding inside it (#6971).
        #
        # Called from _process_end_channel, NOT complete(): complete() runs
        # after port_completed has gone out for the input port and every output
        # port, and region completion is port-based, so a raise there would be
        # reported only once the coordinator already considers the region done.
        #
        # The check is deliberately narrow -- "took an unstamped state AND
        # never a stamped one", not "never took a stamped one". A LoopEnd
        # completing without any matching state is legal (see
        # LoopEndOperator.eval_condition's _loop_table guard); only positive
        # evidence that a boundary state arrived unstamped is a lost envelope.
        #
        # "Took a stamped one" is read off _loop_start_id, which only the
        # stamped branch writes and only the back-edge write clears
        # (_reset_loop_iteration), so this guard stays correct wherever it is
        # called from within an iteration.
        if self._took_unstamped_state and not self._loop_start_id:
            raise RuntimeError(
                "Loop End received a loop-boundary state with no LoopStart "
                "stamp and never received its own (stamped) loop state: the "
                "loop envelope was lost upstream, so this loop would silently "
                "stop after one iteration"
            )

    def complete(self) -> None:
        """
        Complete the DataProcessor, marking state to COMPLETED, and notify the
        coordinator.
        """
        # flush the buffered console prints
        self._check_and_report_console_messages(force_flush=True)
        coordinator_interface = self._async_rpc_client.coordinator_stub()
        executor = self.context.executor_manager.executor
        if isinstance(executor, LoopEndOperator):
            # condition() evaluates a user-supplied expression, and the
            # loop-back edge writes state to iceberg after the jump DCM --
            # both on this main loop thread, outside DataProcessor's guarded
            # executor session. A UDF error on the data path is caught and
            # reported via Context.report_exception
            # (DataProcessor._executor_session); reuse it here so a bad
            # condition (a typo, an undefined name) or a failed back-edge
            # write surfaces as an operator-facing error and pauses the
            # worker, instead of killing the thread through run()'s
            # @logger.catch(reraise=True).
            try:
                # condition() is user code on the main loop thread, same as the
                # `update` in the deferred consume: capture its prints too.
                with replace_print(
                    self.context.worker_id,
                    self.context.console_message_manager.print_buf,
                ):
                    should_iterate = executor.condition()
                if should_iterate:
                    self._jump_to_loop_start(executor, coordinator_interface)
            except Exception as err:
                self.context.report_exception(err)
                self._check_exception()
                return
            # The opening flush above happened before condition() ran, and the
            # worker is about to shut down, so anything it printed would never
            # be sent. (_check_exception flushes on the error path.)
            self._check_and_report_console_messages(force_flush=True)
        executor.close()
        # stop the data processing thread
        self.data_processor.stop()
        self.context.state_manager.transit_to(WorkerState.COMPLETED)
        self.context.statistics_manager.update_total_execution_time(time.time_ns())
        coordinator_interface.worker_execution_completed(EmptyRequest())
        self.context.close()

    def _check_and_process_control(self) -> None:
        """
        Check if there exists any ControlElement(s) in the input_queue, if so, take and
        process them one by one.

        This is used very frequently as we want to prioritize the process of
        ControlElement, and will be invoked many times during a DataElement's
        processing lifecycle. Thus, this method's invocation could appear in any
        stage while processing a DataElement.
        """
        while (
            not self._input_queue.is_control_empty()
            or not self._input_queue.is_data_enabled()
        ):
            next_entry = self.interruptible_get()
            match(
                next_entry,
                DCMElement,
                self._process_dcm,
                ECMElement,
                self._process_ecm,
            )

    @overrides
    def pre_start(self) -> None:
        self.context.state_manager.assert_state(WorkerState.UNINITIALIZED)
        self.context.state_manager.transit_to(WorkerState.READY)
        self.context.statistics_manager.initialize_worker_start_time(time.time_ns())

    @overrides
    def receive(self, next_entry: QueueElement) -> None:
        """
        Main entry point of the DataProcessor. Upon receipt of an next_entry,
        process it respectfully.

        :param next_entry: An entry from input_queue, could be one of the followings:
                    1. a ControlElement;
                    2. a DataElement.
        """
        if isinstance(next_entry, InternalQueueElement):
            self.context.current_input_channel_id = next_entry.tag

        match(
            next_entry,
            DataElement,
            self._process_data_element,
            DCMElement,
            self._process_dcm,
            ECMElement,
            self._process_ecm,
        )

    def process_input_tuple(self) -> None:
        """
        Process the current input tuple with the current input link.
        Send all result Tuples or State to downstream workers.

        This is being invoked for each Tuple that are unpacked from the DataElement.
        """
        if isinstance(self.context.tuple_processing_manager.current_input_tuple, Tuple):
            self.context.statistics_manager.increase_input_statistics(
                self.context.tuple_processing_manager.current_input_port_id,
                self.context.tuple_processing_manager.current_input_tuple.in_mem_size(),
            )

        for output_tuple in self.process_tuple_with_udf():
            self._check_and_process_control()
            if output_tuple is not None:
                self.context.statistics_manager.increase_output_statistics(
                    PortIdentity(0), output_tuple.in_mem_size()
                )
                self._emit_batches(
                    self.context.output_manager.tuple_to_batch(output_tuple)
                )
                self.context.output_manager.save_tuple_to_storage_if_needed(
                    output_tuple
                )

    def process_input_state(
        self,
        output_loop_counter: int = 0,
        output_loop_start_id: str = "",
        loop_state: Optional[State] = None,
        handed: Optional[State] = None,
    ) -> None:
        """
        Run the operator's process_state on the current input state, or take
        what produce_state_on_start/finish returned, and send the output on.

        ``loop_state`` is the state that arrived when it is a loop's state (one
        stamped with its Loop Start), and ``handed`` the copy of it that
        process_state got. A body operator sends a loop's state on whatever
        process_state returns: as it arrived, with the names process_state
        added to its copy or returned in a State. A name it deleted from its
        copy goes on as it arrived. A change to a loop variable, in a returned
        State or made in place to the copy, also inside a list or a dict, fails
        the operator instead, and nothing is sent; so does a process_state that
        raises.
        """
        errors = len(self.context.exception_manager.exc_info_history)
        self._switch_context()
        output_state = self.context.state_processing_manager.get_output_state()
        if loop_state is not None:
            if len(self.context.exception_manager.exc_info_history) > errors:
                # process_state raised; the error is reported, and the worker
                # holds (_process_end_channel).
                return
            try:
                output_state = self._loop_state_to_send(
                    loop_state, handed, output_state, output_loop_counter
                )
            except Exception as err:
                self.context.report_exception(err)
                self._check_exception()
                return
        if output_state is not None:
            executor = self.context.executor_manager.executor
            if isinstance(executor, LoopStartOperator):
                # A LoopStart stamps its own logical op id; the write address
                # is setup config (InitializeExecutorRequest.loop_start_port_uris).
                output_loop_start_id = get_logical_op_id(self.context.worker_id)
            self._emit_and_save_state(
                output_state,
                output_loop_counter,
                output_loop_start_id,
            )

    def _loop_state_to_send(
        self, arriving: State, handed: State, output: Optional[State], depth: int
    ) -> State:
        # What a body operator sends on for a loop's state it processed at
        # `depth`: the state as it arrived, with the names process_state added
        # to the copy it got (`handed`) or returned in `output`, so the
        # operators after it and the Loop End get the loop's variables whatever
        # process_state returns. A body operator can add names but not drop
        # them: a name process_state deleted from its copy goes on as it
        # arrived. No name the worker holds at that depth may get another
        # value. For the names the loop's states carried, the values held are
        # those of the states that arrived, which process_state never got, so
        # a change it made in place to its copy, also inside a list or a dict,
        # is caught too. Every name the worker holds goes on with the value it
        # holds, so an equal value of another type (2.0 for 2) changes
        # nothing. The names the output adds are held from now on, so a later
        # state that gives one of them another value fails on arrival; but
        # what the worker sends before it has output ports reaches no one (an
        # operator that reads one input port before another), so the names
        # added then are not held, and process_state may give them another
        # value on the next port.
        held = self._loop_values.setdefault(depth, {})
        sent = {**arriving, **handed, **(output or {})}
        if self.context.output_manager.is_missing_output_ports():
            _check_once(held, sent, _change)
        else:
            _merge_once(held, sent, _change)
        return State({name: held.get(name, value) for name, value in sent.items()})

    def _emit_batches(self, batches) -> None:
        """Put each (receiver, batch) pair on the output queue as a DataElement."""
        for to, batch in batches:
            self._output_queue.put(
                DataElement(
                    tag=ChannelIdentity(
                        ActorVirtualIdentity(self.context.worker_id), to, False
                    ),
                    payload=batch,
                )
            )

    def _emit_and_save_state(
        self,
        state: State,
        loop_counter: int,
        loop_start_id: str = "",
    ) -> None:
        # State serialization (state.to_tuple -> to_json) and the storage write
        # run here on the main loop thread, outside DataProcessor's guarded
        # executor session. A non-serializable loop variable (e.g. a numpy
        # array) would otherwise raise a TypeError that propagates through
        # run()'s @logger.catch(reraise=True), killing the thread and hanging
        # the workflow with no operator-facing error. Report it like a UDF error
        # (exception manager + ERROR console message + EXCEPTION_PAUSE) instead;
        # callers on the end-channel path check has_exception and hold the
        # region so the reported error is not a silent, false success.
        try:
            self._emit_batches(
                self.context.output_manager.emit_state(
                    state, loop_counter, loop_start_id
                )
            )
            self.context.output_manager.save_state_to_storage_if_needed(
                state, loop_counter, loop_start_id
            )
        except Exception as err:
            self.context.report_exception(err)
            self._check_exception()

    def process_tuple_with_udf(self) -> Iterator[Optional[Tuple]]:
        """
        Process the Tuple/InputExhausted with the current link.

        This is a wrapper to invoke processing of the executor.

        :return: Iterator[Tuple], iterator of result Tuple(s).
        """
        finished_current = self.context.tuple_processing_manager.finished_current
        finished_current.clear()

        while not finished_current.is_set():
            self._check_and_process_control()
            self._switch_context()
            yield self.context.tuple_processing_manager.get_output_tuple()

    def _process_dcm(self, dcm_element: DCMElement) -> None:
        """
        Upon receipt of a ControlElement, unpack it into tag and payload to be handled.

        :param dcm_element: DirectControlMessageElement to be handled.
        """
        start_time = time.time_ns()
        match(
            (dcm_element.tag, get_one_of(dcm_element.payload, sealed=False)),
            typing.Tuple[ChannelIdentity, ControlInvocation],
            self._async_rpc_server.receive,
            typing.Tuple[ChannelIdentity, ReturnInvocation],
            self._async_rpc_client.receive,
        )
        end_time = time.time_ns()
        self.context.statistics_manager.increase_control_processing_time(
            end_time - start_time
        )
        self.context.statistics_manager.update_total_execution_time(end_time)

    def _process_tuple(self, tuple_: Tuple) -> None:
        self.context.tuple_processing_manager.current_input_tuple = tuple_
        self.process_input_tuple()
        self._check_and_process_control()

    def _process_state_frame(self, frame: StateFrame) -> None:
        # The runtime owns loop_counter; loop operators never see or mutate it.
        # The LoopStart/LoopEnd nested pass-through branches are handled here --
        # forwarding the state and skipping the operator -- so the operator's
        # process_state only ever runs the first-entry / consume path.
        state = frame.frame
        in_counter = frame.loop_counter
        executor = self.context.executor_manager.executor

        if isinstance(executor, LoopEndOperator) and in_counter > 0:
            # An inner Loop End receiving the enclosing (outer) loop's boundary
            # state (loop_counter > 0): the signal that the outer loop has
            # advanced. Reset this Loop End's output on the first such state,
            # before forwarding it, so the new outer iteration's inner results
            # accumulate from empty instead of concatenating across outer
            # iterations. The input reader replays all states before any data
            # each region execution, so the result/state tables still hold the
            # PREVIOUS outer iteration's rows at this point. The outer states
            # reach here only in the first inner iteration of each outer
            # iteration (the inner LoopStart's output, and thus this
            # pass-through, is recreated on every inner back-edge), on a worker
            # of its own, so resetting once per worker resets once per outer
            # iteration. One outer iteration can bring several states of the
            # outer loop -- the outer Loop Start's, one per branch an outer-body
            # operator added names on, and a copy of each per path -- and a
            # reset for a later one would drop the rows of the earlier ones,
            # which the outer Loop End needs. The flag is not cleared by this
            # worker's own back-edge, which ends an inner iteration, not an
            # outer one. A single / outermost Loop End never reaches this
            # branch (no enclosing loop, so never loop_counter > 0) and so never
            # resets -- it accumulates all of its own iterations.
            if not self._reset_for_enclosing_iteration:
                self._reset_for_enclosing_iteration = True
                self.context.output_manager.reset_output_storage()
            # State belongs to an outer loop: step one level out and forward,
            # carrying the outer loop's id unchanged.
            self._emit_and_save_state(state, in_counter - 1, frame.loop_start_id)
            self._check_and_process_control()
            return
        if isinstance(executor, LoopStartOperator) and frame.loop_start_id:
            # Outer loop's state flowing through an inner LoopStart -- detected
            # by the outer LoopStart's id stamped on the envelope (a first-entry
            # state has no stamp): step one level deeper and forward, keeping
            # the outer loop's id.
            self._emit_and_save_state(state, in_counter + 1, frame.loop_start_id)
            self._check_and_process_control()
            return

        # A LoopStart handles only the STAMPED case above. An UNstamped
        # counter-0 state at a LoopStart takes neither branch: it falls all the
        # way through to process_input_state at the bottom, and the operator's
        # process_state MERGES its keys into the loop variables. The back-edge
        # writes the next iteration's variables to the LoopStart's own
        # input-port state URI with that very same "no loop" envelope
        # (_jump_to_loop_start -> State.to_tuple(0)), so an unstamped counter-0
        # frame at a LoopStart is indistinguishable from -- and normally IS --
        # the loop's own state. Consequence of the merge: an upstream or body
        # operator emitting a key that collides with a loop variable
        # overwrites it, and one emitting `table` trips _reserved_name_error in
        # produce_state_on_finish (see #7248).

        if isinstance(executor, LoopEndOperator):
            # Matching LoopEnd (in_counter == 0): it takes every state of its
            # loop until its input ends, merged write-once: Loop Start's state,
            # stamped with its id, the states body operators sent it on in,
            # with the names they added, and a state a body operator's
            # produce_state_on_start/finish (a public API on both engine sides)
            # emitted with the "no loop" envelope. A name another state of the
            # loop gave another value raises, naming it; _process_data_element
            # reports it, and _process_end_channel then holds the region.
            # Copies arriving through several branches or from several upstream
            # workers merge as no-ops, so the order states arrive in does not
            # matter. Nothing is sent downstream: the loop's own values stay
            # inside the block.
            #
            # The operator runs its update at EndChannel instead of here,
            # because the loop's input table is read from storage and that
            # read must not overlap this worker's own materialization reader
            # (see _consume_pending_loop_state).
            if frame.loop_start_id:
                # Remember which LoopStart to jump to (it rides the envelope)
                # for complete()/_jump_to_loop_start.
                self._loop_start_id = frame.loop_start_id
            else:
                # An unstamped state must not clobber the captured back-jump id
                # with "", which would fail the deferred consume's
                # bookkeeping-URI lookup for LoopStart ''.
                self._took_unstamped_state = True
            # After the stamp bookkeeping, so that a stamped state that fails
            # to merge is not also taken for a lost envelope at EndChannel.
            if self._collected is None:
                self._collected = {}
            _merge_once(self._collected, state)
            self._check_and_process_control()
            return

        # A loop's state is taken write-once first: one that gives a name this
        # worker holds another value raises here (and _process_data_element
        # reports it), and a copy is dropped. Other states are processed as
        # they come.
        if frame.loop_start_id and not self._take_loop_state(state, in_counter):
            self._check_and_process_control()
            return
        # process_state gets a copy of a loop's state, so that what it does to
        # the copy in place, a deletion or a change inside a list or a dict
        # included, is told apart from the state that arrived when the worker
        # sends the loop's state on (_loop_state_to_send).
        handed = copy.deepcopy(state) if frame.loop_start_id else state
        self.context.state_processing_manager.current_input_state = handed
        self.context.state_processing_manager.current_input_loop_counter = in_counter
        self.process_input_state(
            output_loop_counter=in_counter,
            output_loop_start_id=frame.loop_start_id,
            loop_state=state if frame.loop_start_id else None,
            handed=handed if frame.loop_start_id else None,
        )
        self._check_and_process_control()

    def _take_loop_state(self, state: State, depth: int) -> bool:
        """
        Take a loop's state that arrived at ``depth`` on the current input port
        into this worker's loop variables, write-once: raise, naming the
        variable, when it gives a name the worker holds at that depth another
        value, and otherwise add the names it does not hold. Return whether to
        process it: not when it is a copy, every name it carries having arrived
        on this port at this depth before. The first state on a port is
        processed, even when the worker holds all of its values: an operator
        that reads one input port before another, before it has output ports,
        sends what it processes on the first port to no one.
        """
        _merge_once(self._loop_values.setdefault(depth, {}), state)
        key = (depth, self.context.tuple_processing_manager.get_input_port_id())
        names = self._loop_names.get(key)
        if names is not None and names.issuperset(state):
            return False
        self._loop_names.setdefault(key, set()).update(state)
        return True

    def _process_start_channel(self) -> None:
        self._send_ecm_to_data_channels(
            "StartChannel", EmbeddedControlMessageType.NO_ALIGNMENT
        )
        self.process_input_state()

    def _process_end_channel(self) -> None:
        self.process_input_state()
        try:
            self._check_loop_state_arrived()
        except Exception as err:
            self.context.report_exception(err)
            self._check_exception()
        if self.context.exception_manager.has_exception():
            # A state-emission error was reported on the main loop thread (see
            # _emit_and_save_state). Hold the region BEFORE any loop work --
            # no storage read and no user `update` stacked on top of an
            # already-reported error -- and skip port_completed / complete()
            # so the coordinator does not mark the region complete (region
            # completion is port-based) with partial, single-iteration
            # results. The reported error surfaces instead of a false success.
            return
        # Run the deferred loop consume HERE, not in complete(): complete() is
        # the tail of this method, by which point port_completed has been sent
        # for every output port, so a failing read or `update` would be
        # reported after the coordinator already considers the region done
        # (region completion is port-based) -- a reported error that still
        # reads as success. This is still past the reader: EndChannel means it
        # finished streaming.
        executor = self.context.executor_manager.executor
        if isinstance(executor, LoopEndOperator):
            try:
                self._consume_pending_loop_state(executor)
            except Exception as err:
                self.context.report_exception(err)
                self._check_exception()
        if self.context.exception_manager.has_exception():
            # The deferred consume failed (the table read or the user's
            # update). Hold the region for the same reason as above.
            return
        self.process_input_tuple()

        input_port_id = self.context.input_manager.get_port_id(
            self.context.current_input_channel_id
        )

        if input_port_id is not None:
            self._async_rpc_client.coordinator_stub().port_completed(
                PortCompletedRequest(
                    port_id=input_port_id,
                    input=True,
                )
            )

        if self.context.input_manager.all_ports_completed():
            # Special case for the hack of input port dependency.
            # See documentation of is_missing_output_ports
            if self.context.output_manager.is_missing_output_ports():
                return
            self.context.output_manager.close_port_storage_writers()

            self._send_ecm_to_data_channels(
                "EndChannel", EmbeddedControlMessageType.PORT_ALIGNMENT
            )

            # Need to send port completed even if there is no downstream link
            for port_id in self.context.output_manager.get_port_ids():
                self._async_rpc_client.coordinator_stub().port_completed(
                    PortCompletedRequest(port_id=port_id, input=False)
                )
            self.complete()

    def _process_ecm(self, ecm_element: ECMElement):
        """
        Processes a received ECM and handles synchronization,
        command execution, and forwarding to downstream channels if applicable.

        Args:
            ecm_element (ECMElement): The received ECM element.
        """
        ecm = ecm_element.payload
        command = ecm.command_mapping.get(self.context.worker_id)
        channel_id = self.context.current_input_channel_id
        logger.debug(
            "receive channel ECM from {}, id = {}, cmd = {}",
            channel_id,
            ecm.id,
            command,
        )
        if ecm.ecm_type != EmbeddedControlMessageType.NO_ALIGNMENT:
            self.context.pause_manager.pause_input_channel(
                PauseType.ECM_PAUSE, channel_id
            )

        if self.context.ecm_manager.is_ecm_aligned(channel_id, ecm):
            logger.debug(
                "process channel ECM from {}, id = {}, cmd = {}",
                channel_id,
                ecm.id,
                command,
            )

            if command is not None:
                self._async_rpc_server.receive(channel_id, command)

            downstream_channels_in_scope = {
                scope
                for scope in ecm.scope
                if scope.from_worker_id == ActorVirtualIdentity(self.context.worker_id)
            }
            if downstream_channels_in_scope:
                for (
                    active_channel_id
                ) in self.context.output_manager.get_output_channel_ids():
                    if active_channel_id in downstream_channels_in_scope:
                        logger.debug(
                            "send ECM to {}, id = {}, cmd = {}",
                            active_channel_id,
                            ecm.id,
                            command,
                        )
                        self._send_ecm_to_channel(active_channel_id, ecm)

            if ecm.ecm_type != EmbeddedControlMessageType.NO_ALIGNMENT:
                self.context.pause_manager.resume(PauseType.ECM_PAUSE)

            if self.context.tuple_processing_manager.current_internal_marker:
                {
                    StartChannel: self._process_start_channel,
                    EndChannel: self._process_end_channel,
                }[type(self.context.tuple_processing_manager.current_internal_marker)]()

    def _send_ecm_to_data_channels(
        self, method_name: str, alignment: EmbeddedControlMessageType
    ) -> None:
        for active_channel_id in self.context.output_manager.get_output_channel_ids():
            if not active_channel_id.is_control:
                ecm = EmbeddedControlMessage(
                    EmbeddedControlMessageIdentity(method_name),
                    alignment,
                    [],
                    {
                        active_channel_id.to_worker_id.name: ControlInvocation(
                            method_name,
                            ControlRequest(empty_request=EmptyRequest()),
                            AsyncRpcContext(
                                ActorVirtualIdentity(), ActorVirtualIdentity()
                            ),
                            -1,
                        )
                    },
                )
                self._send_ecm_to_channel(active_channel_id, ecm)

    def _send_ecm_to_channel(
        self, channel_id: ChannelIdentity, ecm: EmbeddedControlMessage
    ) -> None:
        for batch in self.context.output_manager.emit_ecm(channel_id.to_worker_id, ecm):
            tag = channel_id
            element = (
                ECMElement(tag=tag, payload=batch)
                if isinstance(batch, EmbeddedControlMessage)
                else DataElement(tag=tag, payload=batch)
            )
            self._output_queue.put(element)

    def _process_data_element(self, data_element: DataElement) -> None:
        """
        Upon receipt of a DataElement, unpack it into Tuples and States,
        and process them one by one.

        :param data_element: DataElement, a batch of data.
        """

        self.context.tuple_processing_manager.current_input_port_id = (
            self.context.input_manager.get_port_id(
                self.context.current_input_channel_id
            )
        )

        # Update state to RUNNING
        if self.context.state_manager.confirm_state(WorkerState.READY):
            self.context.state_manager.transit_to(WorkerState.RUNNING)

        self.context.tuple_processing_manager.current_input_tuple_iter = (
            self.context.input_manager.process_data_payload(
                data_element.tag, data_element.payload
            )
        )

        if self.context.tuple_processing_manager.current_input_tuple_iter is None:
            return
        # here the self.context.processing_manager.current_input_iter
        # could be modified during iteration, thus we are using the while :=
        # way to iterate through the iterator, instead of the for-each-loop
        # syntax sugar.
        while (
            element := next(
                self.context.tuple_processing_manager.current_input_tuple_iter, None
            )
        ) is not None:
            try:
                match(
                    element,
                    Tuple,
                    self._process_tuple,
                    StateFrame,
                    self._process_state_frame,
                )
            except Exception as err:
                self.context.report_exception(err)
                self._check_exception()
                return

    def _send_console_message(self, console_message: ConsoleMessage):
        self._async_rpc_client.coordinator_stub().console_message_triggered(
            ConsoleMessageTriggeredRequest(console_message=console_message)
        )

    def _switch_context(self) -> None:
        """
        Notify the DataProcessor thread and wait here until being switched back.
        """
        start_time = time.time_ns()
        with self.context.tuple_processing_manager.context_switch_condition:
            self.context.tuple_processing_manager.context_switch_condition.notify()
            self.context.tuple_processing_manager.context_switch_condition.wait()
        self._post_switch_context_checks()
        end_time = time.time_ns()
        self.context.statistics_manager.increase_data_processing_time(
            end_time - start_time
        )
        self.context.statistics_manager.update_total_execution_time(end_time)

    def _check_and_report_debug_event(self) -> None:
        if self.context.debug_manager.has_debug_event():
            debug_event = self.context.debug_manager.get_debug_event()
            self._send_console_message(
                ConsoleMessage(
                    worker_id=self.context.worker_id,
                    timestamp=current_time_in_local_timezone(),
                    msg_type=ConsoleMessageType.DEBUGGER,
                    source="(Pdb)",
                    title=debug_event,
                    message="",
                )
            )
            self._check_and_report_console_messages(force_flush=True)
            self.context.pause_manager.pause(PauseType.DEBUG_PAUSE)

    def _check_exception(self) -> None:
        if self.context.exception_manager.has_exception():
            self._check_and_report_console_messages(force_flush=True)
            self.context.pause_manager.pause(PauseType.EXCEPTION_PAUSE)

    def _check_and_report_console_messages(self, force_flush=False) -> None:
        for msg in self.context.console_message_manager.get_messages(force_flush):
            self._send_console_message(msg)

    def _post_switch_context_checks(self) -> None:
        """
        Post callback for switch context.

        One step in DataProcessor could produce some results, which includes
            - print messages
            - Debug Event
            - Exception
        We check and report them each time coming back from DataProcessor.
        """
        self._check_and_report_console_messages(force_flush=True)
        self._check_and_report_debug_event()
        self._check_exception()
