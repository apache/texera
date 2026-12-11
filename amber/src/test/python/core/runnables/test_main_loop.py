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

import inspect
import itertools
import numpy as np
import pandas
import pickle
import pyarrow
import pytest
import sys
import time
import uuid
from threading import Thread
from types import SimpleNamespace

from core.models import (
    DataFrame,
    InternalQueue,
    Schema,
    State,
    StateFrame,
    Table,
    Tuple,
)
from core.models.internal_queue import (
    DataElement,
    DCMElement,
    ECMElement,
)
from core.models.operator import LoopEndOperator, LoopStartOperator
from core.storage.vfs_uri_factory import VFSURIFactory
from core.runnables import MainLoop
from core.util import set_one_of
from proto.org.apache.texera.amber.core import (
    ActorVirtualIdentity,
    PhysicalLink,
    PhysicalOpIdentity,
    OperatorIdentity,
    ChannelIdentity,
    PortIdentity,
    OpExecWithCode,
    OpExecInitInfo,
    EmbeddedControlMessageIdentity,
)
from core.architecture.managers.context import Context
from core.architecture.managers.pause_manager import PauseType
from core.util.console_message.timestamp import current_time_in_local_timezone
from proto.org.apache.texera.amber.engine.architecture.rpc import (
    ControlRequest,
    AssignPortRequest,
    ControlInvocation,
    AddInputChannelRequest,
    InitializeExecutorRequest,
    EmptyReturn,
    ReturnInvocation,
    ControlReturn,
    WorkerMetricsResponse,
    AddPartitioningRequest,
    EmptyRequest,
    PortCompletedRequest,
    AsyncRpcContext,
    WorkerStateResponse,
    EmbeddedControlMessageType,
    EmbeddedControlMessage,
    ConsoleMessage,
    ConsoleMessageType,
)
from proto.org.apache.texera.amber.engine.architecture.sendsemantics import (
    OneToOnePartitioning,
    Partitioning,
)
from proto.org.apache.texera.amber.engine.architecture.worker import (
    WorkerMetrics,
    WorkerState,
    WorkerStatistics,
    PortTupleMetricsMapping,
    TupleMetrics,
)
from proto.org.apache.texera.amber.engine.common import DirectControlMessagePayloadV2
from pytexera.udf.examples.count_batch_operator import CountBatchOperator
from pytexera.udf.examples.echo_operator import EchoOperator
from pytexera.udf.udf_operator import UDFOperatorV2, UDFTableOperator


class _FalseLoopEnd(LoopEndOperator):
    def condition(self):
        return False


class EmptyOnFinishOperator(UDFOperatorV2):
    # Echoes each input tuple, but its on_finish is a zero-yield generator
    # (`return` before `yield` makes the body unreachable while still marking
    # the function as a generator). This is the BatchOperator-fed-an-exact-
    # multiple-of-BATCH_SIZE shape: the EndChannel on_finish produces NOTHING,
    # so DataProcessor._set_output_tuple exhausts the iterator in a single
    # hand-off (no per-output switch dance) and sets finished_current straight
    # away. MainLoop must not lose that completion signal.
    def process_tuple(self, tuple_, port):
        yield tuple_

    def on_finish(self, port):
        return
        yield


class RecordingOperator(UDFOperatorV2):
    # Records the port and a copy of each state its process_state gets, and
    # hands the state back, as the default process_state does.
    def __init__(self):
        super().__init__()
        self.calls = []

    def process_state(self, state, port):
        self.calls.append((port, dict(state)))
        return state

    def process_tuple(self, tuple_, port):
        yield tuple_


class AddingOperator(UDFOperatorV2):
    # A UDF whose process_state returns only the names `add` computes from the
    # state it gets, as a body operator that sends new names does.
    def __init__(self, add):
        super().__init__()
        self._add = add

    def process_state(self, state, port):
        return State(self._add(state))

    def process_tuple(self, tuple_, port):
        yield tuple_


class StateChangingOperator(UDFOperatorV2):
    # A UDF whose process_state changes the state it gets in place with
    # `change`, as a user's callback may, and returns it.
    def __init__(self, change):
        super().__init__()
        self._change = change

    def process_state(self, state, port):
        self._change(state)
        return state

    def process_tuple(self, tuple_, port):
        yield tuple_


class PortColumnsTableOperator(UDFTableOperator):
    # Reports which port it was finished on and what the table it was handed
    # carried, one tuple per port. A port that received no rows has to arrive
    # under its own id and with the columns it was declared to carry.
    def process_table(self, table, port):
        yield {"test-1": ",".join(map(str, table.columns)), "test-2": port}


class TestMainLoop:
    @pytest.fixture
    def command_sequence(self):
        return 1

    @pytest.fixture
    def mock_link(self):
        return PhysicalLink(
            from_op_id=PhysicalOpIdentity(OperatorIdentity("from"), "from"),
            from_port_id=PortIdentity(0, internal=False),
            to_op_id=PhysicalOpIdentity(OperatorIdentity("to"), "to"),
            to_port_id=PortIdentity(0, internal=False),
        )

    @pytest.fixture
    def mock_tuple(self):
        return Tuple({"test-1": "hello", "test-2": 10})

    @pytest.fixture
    def mock_binary_tuple(self):
        return Tuple({"test-1": [1, 2, 3, 4], "test-2": 10})

    @pytest.fixture
    def mock_batch(self):
        batch_list = []
        for i in range(57):
            batch_list.append(Tuple({"test-1": "hello", "test-2": i}))
        return batch_list

    @pytest.fixture
    def mock_sender_actor(self):
        return ActorVirtualIdentity("sender")

    @pytest.fixture
    def mock_data_input_channel(self):
        return ChannelIdentity(
            ActorVirtualIdentity("sender"),
            ActorVirtualIdentity("dummy_worker_id"),
            False,
        )

    @pytest.fixture
    def mock_data_output_channel(self):
        return ChannelIdentity(
            ActorVirtualIdentity("dummy_worker_id"),
            ActorVirtualIdentity("dummy_worker_id"),
            False,
        )

    @pytest.fixture
    def mock_control_input_channel(self):
        return ChannelIdentity(
            ActorVirtualIdentity("COORDINATOR"),
            ActorVirtualIdentity("dummy_worker_id"),
            True,
        )

    @pytest.fixture
    def mock_control_output_channel(self):
        return ChannelIdentity(
            ActorVirtualIdentity("dummy_worker_id"),
            ActorVirtualIdentity("COORDINATOR"),
            True,
        )

    @pytest.fixture
    def mock_receiver_actor(self):
        return ActorVirtualIdentity("dummy_worker_id")

    @pytest.fixture
    def mock_data_element(self, mock_tuple, mock_data_input_channel):
        return DataElement(
            tag=mock_data_input_channel,
            payload=DataFrame(
                frame=pyarrow.Table.from_pandas(
                    pandas.DataFrame([mock_tuple.as_dict()])
                )
            ),
        )

    @pytest.fixture
    def mock_state_data_elements(self, mock_data_input_channel):
        elements = []
        for value in (1, 2, 3, 4):
            state = State({"value": value})
            elements.append(
                DataElement(
                    tag=mock_data_input_channel,
                    payload=StateFrame(frame=state),
                )
            )
        return elements

    @pytest.fixture
    def state_processing_executor(self):
        # In-process executor for the state-pipeline tests. Tags processed
        # states with `processed_marker` and emits a finish-marker state
        # from `produce_state_on_finish` so EndChannel handling can be
        # observed. An Operator, as every executor the worker loads is: the
        # runtime registers each state message on it before process_state,
        # and DataProcessor records the finishing port's declared schema in
        # its input_schemas.
        class StateProcessingExecutor(UDFOperatorV2):
            @staticmethod
            def process_tuple(tuple_, port):
                yield tuple_

            @staticmethod
            def process_state(state: State, port: int) -> State:
                new_state = State(
                    {key: value for key, value in state.items() if key != "schema"}
                )
                new_state["processed_marker"] = "executed"
                new_state["port"] = port
                return new_state

            @staticmethod
            def produce_state_on_finish(port: int) -> State:
                return State({"finish_marker": "produce_state_on_finish_ran"})

            @staticmethod
            def on_finish(port):
                yield

            @staticmethod
            def close():
                pass

        return StateProcessingExecutor()

    @pytest.fixture
    def mock_binary_data_element(self, mock_binary_tuple, mock_data_input_channel):
        return DataElement(
            tag=mock_data_input_channel,
            payload=DataFrame(
                frame=pyarrow.Table.from_pandas(
                    pandas.DataFrame([mock_binary_tuple.as_dict()])
                )
            ),
        )

    @pytest.fixture
    def mock_batch_data_elements(self, mock_batch, mock_data_input_channel):
        data_elements = []
        for i in range(57):
            mock_tuple = Tuple({"test-1": "hello", "test-2": i})
            data_elements.append(
                DataElement(
                    tag=mock_data_input_channel,
                    payload=DataFrame(
                        frame=pyarrow.Table.from_pandas(
                            pandas.DataFrame([mock_tuple.as_dict()])
                        )
                    ),
                )
            )

        return data_elements

    @pytest.fixture
    def mock_end_of_upstream(self, mock_tuple, mock_data_input_channel):
        return ECMElement(
            tag=mock_data_input_channel,
            payload=EmbeddedControlMessage(
                EmbeddedControlMessageIdentity("EndChannel"),
                EmbeddedControlMessageType.PORT_ALIGNMENT,
                [],
                {
                    mock_data_input_channel.to_worker_id.name: ControlInvocation(
                        "EndChannel",
                        ControlRequest(empty_request=EmptyRequest()),
                        AsyncRpcContext(ActorVirtualIdentity(), ActorVirtualIdentity()),
                        -1,
                    )
                },
            ),
        )

    @pytest.fixture
    def mock_start_channel(self, mock_data_input_channel):
        # Mirror of mock_end_of_upstream but a StartChannel ECM with
        # NO_ALIGNMENT (the alignment a real StartChannel bracket uses).
        return ECMElement(
            tag=mock_data_input_channel,
            payload=EmbeddedControlMessage(
                EmbeddedControlMessageIdentity("StartChannel"),
                EmbeddedControlMessageType.NO_ALIGNMENT,
                [],
                {
                    mock_data_input_channel.to_worker_id.name: ControlInvocation(
                        "StartChannel",
                        ControlRequest(empty_request=EmptyRequest()),
                        AsyncRpcContext(ActorVirtualIdentity(), ActorVirtualIdentity()),
                        -1,
                    )
                },
            ),
        )

    @pytest.fixture
    def mock_initialize_empty_on_finish_executor(
        self,
        mock_control_input_channel,
        mock_sender_actor,
        mock_link,
        command_sequence,
        mock_raw_schema,
    ):
        operator_code = "from pytexera import *\n" + inspect.getsource(
            EmptyOnFinishOperator
        )
        command = set_one_of(
            ControlRequest,
            InitializeExecutorRequest(
                op_exec_init_info=set_one_of(
                    OpExecInitInfo, OpExecWithCode(operator_code, "python")
                ),
                is_source=False,
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="InitializeExecutor",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    # A second input port, and a channel of its own feeding it. Everything
    # below mirrors the port-0 fixtures; only the port id and the sender differ.
    @pytest.fixture
    def mock_second_port_id(self):
        return PortIdentity(1, internal=False)

    @pytest.fixture
    def mock_second_data_input_channel(self, mock_receiver_actor):
        return ChannelIdentity(
            ActorVirtualIdentity("second-sender"),
            mock_receiver_actor,
            False,
        )

    @pytest.fixture
    def mock_assign_second_input_port(
        self,
        mock_raw_schema,
        mock_control_input_channel,
        mock_second_port_id,
        command_sequence,
    ):
        command = set_one_of(
            ControlRequest,
            AssignPortRequest(
                port_id=mock_second_port_id, input=True, schema=mock_raw_schema
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AssignPort", command_id=command_sequence, command=command
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_add_second_input_channel(
        self,
        mock_control_input_channel,
        mock_second_data_input_channel,
        mock_second_port_id,
        command_sequence,
    ):
        command = set_one_of(
            ControlRequest,
            AddInputChannelRequest(
                mock_second_data_input_channel, port_id=mock_second_port_id
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AddInputChannel",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_second_start_channel(self, mock_second_data_input_channel):
        return self._channel_ecm(
            mock_second_data_input_channel,
            "StartChannel",
            EmbeddedControlMessageType.NO_ALIGNMENT,
        )

    @pytest.fixture
    def mock_second_end_of_upstream(self, mock_second_data_input_channel):
        return self._channel_ecm(
            mock_second_data_input_channel,
            "EndChannel",
            EmbeddedControlMessageType.PORT_ALIGNMENT,
        )

    @pytest.fixture
    def mock_initialize_port_columns_executor(
        self, mock_control_input_channel, command_sequence
    ):
        operator_code = "from pytexera import *\n" + inspect.getsource(
            PortColumnsTableOperator
        )
        command = set_one_of(
            ControlRequest,
            InitializeExecutorRequest(
                op_exec_init_info=set_one_of(
                    OpExecInitInfo, OpExecWithCode(operator_code, "python")
                ),
                is_source=False,
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="InitializeExecutor",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @staticmethod
    def _channel_ecm(channel_id, method_name, alignment):
        return ECMElement(
            tag=channel_id,
            payload=EmbeddedControlMessage(
                EmbeddedControlMessageIdentity(method_name),
                alignment,
                [],
                {
                    channel_id.to_worker_id.name: ControlInvocation(
                        method_name,
                        ControlRequest(empty_request=EmptyRequest()),
                        AsyncRpcContext(ActorVirtualIdentity(), ActorVirtualIdentity()),
                        -1,
                    )
                },
            ),
        )

    @pytest.fixture
    def input_queue(self):
        return InternalQueue()

    @pytest.fixture
    def output_queue(self):
        return InternalQueue()

    @pytest.fixture
    def mock_assign_input_port(
        self, mock_raw_schema, mock_control_input_channel, mock_link, command_sequence
    ):
        command = set_one_of(
            ControlRequest,
            AssignPortRequest(
                port_id=mock_link.to_port_id, input=True, schema=mock_raw_schema
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AssignPort", command_id=command_sequence, command=command
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_assign_output_port(
        self, mock_raw_schema, mock_control_input_channel, command_sequence
    ):
        command = set_one_of(
            ControlRequest,
            AssignPortRequest(
                port_id=PortIdentity(id=0), input=False, schema=mock_raw_schema
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AssignPort", command_id=command_sequence, command=command
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_assign_input_port_binary(
        self,
        mock_binary_raw_schema,
        mock_control_input_channel,
        mock_link,
        command_sequence,
    ):
        command = set_one_of(
            ControlRequest,
            AssignPortRequest(
                port_id=mock_link.to_port_id, input=True, schema=mock_binary_raw_schema
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AssignPort", command_id=command_sequence, command=command
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_assign_output_port_binary(
        self, mock_binary_raw_schema, mock_control_input_channel, command_sequence
    ):
        command = set_one_of(
            ControlRequest,
            AssignPortRequest(
                port_id=PortIdentity(id=0), input=False, schema=mock_binary_raw_schema
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AssignPort", command_id=command_sequence, command=command
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_add_input_channel(
        self,
        mock_control_input_channel,
        mock_sender_actor,
        mock_receiver_actor,
        mock_link,
        command_sequence,
    ):
        command = set_one_of(
            ControlRequest,
            AddInputChannelRequest(
                ChannelIdentity(
                    from_worker_id=mock_sender_actor,
                    to_worker_id=mock_receiver_actor,
                    is_control=False,
                ),
                port_id=mock_link.to_port_id,
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AddInputChannel",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_raw_schema(self):
        return {"test-1": "STRING", "test-2": "INTEGER"}

    @pytest.fixture
    def mock_binary_raw_schema(self):
        return {"test-1": "BINARY", "test-2": "INTEGER"}

    @pytest.fixture
    def mock_initialize_executor(
        self,
        mock_control_input_channel,
        mock_sender_actor,
        mock_link,
        command_sequence,
        mock_raw_schema,
    ):
        operator_code = "from pytexera import *\n" + inspect.getsource(EchoOperator)
        command = set_one_of(
            ControlRequest,
            InitializeExecutorRequest(
                op_exec_init_info=set_one_of(
                    OpExecInitInfo, OpExecWithCode(operator_code, "python")
                ),
                is_source=False,
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="InitializeExecutor",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_initialize_batch_count_executor(
        self,
        mock_control_input_channel,
        mock_sender_actor,
        mock_link,
        command_sequence,
        mock_raw_schema,
    ):
        operator_code = "from pytexera import *\n" + inspect.getsource(
            CountBatchOperator
        )
        command = set_one_of(
            ControlRequest,
            InitializeExecutorRequest(
                op_exec_init_info=set_one_of(
                    OpExecInitInfo, OpExecWithCode(operator_code, "python")
                ),
                is_source=False,
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="InitializeExecutor",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_add_partitioning(
        self,
        mock_control_input_channel,
        mock_receiver_actor,
        command_sequence,
        mock_link,
    ):
        command = set_one_of(
            ControlRequest,
            AddPartitioningRequest(
                tag=mock_link,
                partitioning=set_one_of(
                    Partitioning,
                    OneToOnePartitioning(
                        batch_size=1,
                        channels=[
                            ChannelIdentity(
                                from_worker_id=ActorVirtualIdentity("dummy_worker_id"),
                                to_worker_id=mock_receiver_actor,
                                is_control=False,
                            )
                        ],
                    ),
                ),
            ),
        )
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="AddPartitioning",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_query_statistics(
        self, mock_control_input_channel, mock_sender_actor, command_sequence
    ):
        command = set_one_of(ControlRequest, EmptyRequest())
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="QueryStatistics",
                command_id=command_sequence,
                command=command,
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_pause(
        self, mock_control_input_channel, mock_sender_actor, command_sequence
    ):
        command = set_one_of(ControlRequest, EmptyRequest())
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="PauseWorker", command_id=command_sequence, command=command
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def mock_resume(
        self, mock_control_input_channel, mock_sender_actor, command_sequence
    ):
        command = set_one_of(ControlRequest, EmptyRequest())
        payload = set_one_of(
            DirectControlMessagePayloadV2,
            ControlInvocation(
                method_name="ResumeWorker", command_id=command_sequence, command=command
            ),
        )
        return DCMElement(tag=mock_control_input_channel, payload=payload)

    @pytest.fixture
    def main_loop(self, input_queue, output_queue, mock_link):
        main_loop = MainLoop("dummy_worker_id", input_queue, output_queue)
        yield main_loop
        main_loop.stop()

    @pytest.fixture
    def main_loop_thread(self, main_loop, reraise):
        def wrapper():
            with reraise:
                main_loop.run()

        main_loop_thread = Thread(target=wrapper, name="main_loop_thread")
        yield main_loop_thread

    @staticmethod
    def check_batch_rank_sum(
        executor,
        input_queue,
        mock_batch_data_elements,
        output_data_elements,
        output_queue,
        mock_batch,
        start,
        end,
        count,
    ):
        # Checking the rank sum of each batch to make sure the accuracy
        for i in range(start, end):
            input_queue.put(mock_batch_data_elements[i])
        rank_sum_real = 0
        rank_sum_suppose = 0
        for i in range(start, end):
            output_data_elements.append(output_queue.get())
            rank_sum_real += output_data_elements[i].payload.frame[0]["test-2"]
            rank_sum_suppose += mock_batch[i]["test-2"]
        assert executor.count == count
        assert rank_sum_real == rank_sum_suppose

    @pytest.mark.timeout(2)
    def test_main_loop_thread_can_start(self, main_loop_thread):
        main_loop_thread.start()
        assert main_loop_thread.is_alive()

    @pytest.mark.timeout(2)
    def test_main_loop_thread_can_process_messages(
        self,
        mock_link,
        mock_data_input_channel,
        mock_data_output_channel,
        mock_control_input_channel,
        mock_control_output_channel,
        input_queue,
        output_queue,
        mock_data_element,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_end_of_upstream,
        mock_query_statistics,
        mock_tuple,
        command_sequence,
        reraise,
    ):
        main_loop_thread.start()

        # can process AssignPort
        input_queue.put(mock_assign_input_port)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )
        input_queue.put(mock_assign_output_port)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddInputChannel
        input_queue.put(mock_add_input_channel)

        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddPartitioning
        input_queue.put(mock_add_partitioning)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process InitializeExecutor
        input_queue.put(mock_initialize_executor)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process a DataFrame
        input_queue.put(mock_data_element)

        output_data_element: DataElement = output_queue.get()
        assert output_data_element.tag == mock_data_output_channel
        assert isinstance(output_data_element.payload, DataFrame)
        data_frame: DataFrame = output_data_element.payload
        assert len(data_frame.frame) == 1
        assert Tuple(data_frame.frame.to_pylist()[0]) == mock_tuple

        # can process QueryStatistics
        input_queue.put(mock_query_statistics)
        elem = output_queue.get()
        stats_invocation = elem.payload.return_invocation
        worker_metrics_response = stats_invocation.return_value.worker_metrics_response
        stats = worker_metrics_response.metrics.worker_statistics
        # a missing/dropped version would echo through the read-back below; guard it
        assert worker_metrics_response.metrics.state_version > 0

        metrics = WorkerMetrics(
            worker_state=WorkerState.RUNNING,
            worker_statistics=WorkerStatistics(
                input_tuple_metrics=[
                    PortTupleMetricsMapping(
                        PortIdentity(0),
                        TupleMetrics(
                            1,
                            stats.input_tuple_metrics[0].tuple_metrics.size,
                        ),
                    )
                ],
                output_tuple_metrics=[
                    PortTupleMetricsMapping(
                        PortIdentity(0),
                        TupleMetrics(
                            1,
                            stats.output_tuple_metrics[0].tuple_metrics.size,
                        ),
                    )
                ],
                data_processing_time=stats.data_processing_time,
                control_processing_time=stats.control_processing_time,
                idle_time=stats.idle_time,
            ),
            # version is the worker's logical state clock; read it from the actual
            # report rather than pinning a brittle count (covered by StateManager tests).
            state_version=worker_metrics_response.metrics.state_version,
        )

        assert elem == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=1,
                    return_value=ControlReturn(
                        worker_metrics_response=WorkerMetricsResponse(metrics=metrics),
                    ),
                ),
            ),
        )

        input_queue.put(mock_end_of_upstream)
        output_queue.disable_data(InternalQueue.DisableType.DISABLE_BY_PAUSE)
        # the input port should complete
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                control_invocation=ControlInvocation(
                    method_name="PortCompleted",
                    command_id=0,
                    context=AsyncRpcContext(
                        sender=ActorVirtualIdentity(name="dummy_worker_id"),
                        receiver=ActorVirtualIdentity(name="COORDINATOR"),
                    ),
                    command=ControlRequest(
                        port_completed_request=PortCompletedRequest(
                            port_id=mock_link.to_port_id, input=True
                        )
                    ),
                )
            ),
        )

        # the output port should complete
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                control_invocation=ControlInvocation(
                    method_name="PortCompleted",
                    command_id=1,
                    context=AsyncRpcContext(
                        sender=ActorVirtualIdentity(name="dummy_worker_id"),
                        receiver=ActorVirtualIdentity(name="COORDINATOR"),
                    ),
                    command=ControlRequest(
                        port_completed_request=PortCompletedRequest(
                            port_id=PortIdentity(id=0), input=False
                        )
                    ),
                )
            ),
        )

        # WorkerExecutionCompletedV2 should be triggered when workflow finishes
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                control_invocation=ControlInvocation(
                    method_name="WorkerExecutionCompleted",
                    command_id=2,
                    context=AsyncRpcContext(
                        sender=ActorVirtualIdentity(name="dummy_worker_id"),
                        receiver=ActorVirtualIdentity(name="COORDINATOR"),
                    ),
                    command=ControlRequest(empty_request=EmptyRequest()),
                )
            ),
        )

        output_queue.enable_data(InternalQueue.DisableType.DISABLE_BY_PAUSE)
        assert output_queue.get() == ECMElement(
            tag=mock_data_output_channel,
            payload=EmbeddedControlMessage(
                EmbeddedControlMessageIdentity("EndChannel"),
                EmbeddedControlMessageType.PORT_ALIGNMENT,
                [],
                {
                    mock_data_output_channel.to_worker_id.name: ControlInvocation(
                        "EndChannel",
                        ControlRequest(empty_request=EmptyRequest()),
                        AsyncRpcContext(ActorVirtualIdentity(), ActorVirtualIdentity()),
                        -1,
                    )
                },
            ),
        )

        # can process ReturnInvocation
        input_queue.put(
            DCMElement(
                tag=mock_control_input_channel,
                payload=set_one_of(
                    DirectControlMessagePayloadV2,
                    ReturnInvocation(
                        command_id=0,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    ),
                ),
            )
        )

        reraise()

    @pytest.mark.timeout(5)
    def test_batch_dp_thread_can_process_batch(
        self,
        mock_control_input_channel,
        mock_control_output_channel,
        mock_data_input_channel,
        mock_data_output_channel,
        mock_link,
        input_queue,
        output_queue,
        mock_receiver_actor,
        main_loop,
        main_loop_thread,
        mock_query_statistics,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_pause,
        mock_resume,
        mock_initialize_batch_count_executor,
        mock_batch,
        mock_batch_data_elements,
        mock_end_of_upstream,
        command_sequence,
        reraise,
    ):
        main_loop_thread.start()

        # can process AssignPort
        input_queue.put(mock_assign_input_port)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )
        input_queue.put(mock_assign_output_port)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddInputChannel
        input_queue.put(mock_add_input_channel)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddPartitioning
        input_queue.put(mock_add_partitioning)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process InitializeExecutor
        input_queue.put(mock_initialize_batch_count_executor)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )
        executor = main_loop.context.executor_manager.executor
        output_data_elements = []

        # can process a DataFrame
        executor.BATCH_SIZE = 10
        for i in range(13):
            input_queue.put(mock_batch_data_elements[i])
        for i in range(10):
            output_data_elements.append(output_queue.get())

        self.send_pause(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_pause,
            output_queue,
        )
        # input queue 13, output queue 10, batch_buffer 3
        assert executor.count == 1
        executor.BATCH_SIZE = 20
        self.send_resume(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_resume,
            output_queue,
        )

        for i in range(13, 41):
            input_queue.put(mock_batch_data_elements[i])
        for i in range(20):
            output_data_elements.append(output_queue.get())

        self.send_pause(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_pause,
            output_queue,
        )
        # input queue 41, output queue 30, batch_buffer 11
        assert executor.count == 2
        executor.BATCH_SIZE = 5
        self.send_resume(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_resume,
            output_queue,
        )

        input_queue.put(mock_batch_data_elements[41])
        input_queue.put(mock_batch_data_elements[42])
        for i in range(10):
            output_data_elements.append(output_queue.get())

        self.send_pause(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_pause,
            output_queue,
        )
        # input queue 43, output queue 40, batch_buffer 3
        assert executor.count == 4
        self.send_resume(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_resume,
            output_queue,
        )

        for i in range(43, 57):
            input_queue.put(mock_batch_data_elements[i])
        for i in range(15):
            output_data_elements.append(output_queue.get())

        self.send_pause(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_pause,
            output_queue,
        )
        # input queue 57, output queue 55, batch_buffer 2
        assert executor.count == 7
        self.send_resume(
            command_sequence,
            input_queue,
            mock_control_output_channel,
            mock_resume,
            output_queue,
        )

        input_queue.put(mock_end_of_upstream)
        for i in range(2):
            output_data_elements.append(output_queue.get())

        # check the batch count
        assert main_loop.context.executor_manager.executor.count == 8

        assert output_data_elements[0].tag == mock_data_output_channel
        assert isinstance(output_data_elements[0].payload, DataFrame)
        data_frame: DataFrame = output_data_elements[0].payload
        assert len(data_frame.frame) == 1
        assert Tuple(data_frame.frame.to_pylist()[0]) == Tuple(mock_batch[0])

        reraise()

    @pytest.mark.timeout(5)
    def test_main_loop_thread_can_process_single_tuple_with_binary(
        self,
        mock_link,
        mock_data_input_channel,
        mock_data_output_channel,
        mock_control_output_channel,
        mock_control_input_channel,
        input_queue,
        output_queue,
        mock_binary_tuple,
        mock_binary_data_element,
        main_loop_thread,
        mock_assign_input_port_binary,
        mock_assign_output_port_binary,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_end_of_upstream,
        mock_query_statistics,
        command_sequence,
        reraise,
    ):
        main_loop_thread.start()

        # can process AssignPort
        input_queue.put(mock_assign_input_port_binary)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )
        input_queue.put(mock_assign_output_port_binary)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddInputChannel
        input_queue.put(mock_add_input_channel)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddPartitioning
        input_queue.put(mock_add_partitioning)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process InitializeExecutor
        input_queue.put(mock_initialize_executor)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        input_queue.put(mock_binary_data_element)
        output_data_element: DataElement = output_queue.get()
        assert output_data_element.tag == mock_data_output_channel
        assert isinstance(output_data_element.payload, DataFrame)
        data_frame: DataFrame = output_data_element.payload

        assert len(data_frame.frame) == 1
        assert data_frame.frame.to_pylist()[0][
            "test-1"
        ] == b"pickle    " + pickle.dumps(mock_binary_tuple["test-1"])

        reraise()

    @staticmethod
    def send_pause(
        command_sequence,
        input_queue,
        mock_control_output_channel,
        mock_pause,
        output_queue,
    ):
        input_queue.put(mock_pause)
        elem = output_queue.get()
        # version is the worker's logical state clock; read it from the actual
        # report rather than pinning a brittle count (covered by StateManager tests).
        state_version = elem.payload.return_invocation.return_value.worker_state_response.state_version
        # a missing/dropped version would echo through the read-back; guard it
        assert state_version > 0
        assert elem == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(
                        worker_state_response=WorkerStateResponse(
                            WorkerState.PAUSED, state_version=state_version
                        )
                    ),
                )
            ),
        )

    @staticmethod
    def send_resume(
        command_sequence,
        input_queue,
        mock_control_output_channel,
        mock_resume,
        output_queue,
    ):
        input_queue.put(mock_resume)
        elem = output_queue.get()
        # version is the worker's logical state clock; read it from the actual
        # report rather than pinning a brittle count (covered by StateManager tests).
        state_version = elem.payload.return_invocation.return_value.worker_state_response.state_version
        # a missing/dropped version would echo through the read-back; guard it
        assert state_version > 0
        assert elem == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(
                        worker_state_response=WorkerStateResponse(
                            WorkerState.RUNNING, state_version=state_version
                        )
                    ),
                )
            ),
        )

    @pytest.mark.timeout(2)
    def test_process_state_can_emit_consecutive_states(
        self,
        main_loop,
        output_queue,
        mock_data_output_channel,
        monkeypatch,
    ):
        class DummyExecutor:
            @staticmethod
            def process_state(state, port: int):
                return State({"value": state["value"] + 1, "port": port})

        main_loop.context.executor_manager.executor = DummyExecutor()
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "emit_state",
            lambda state, loop_counter, *_: [
                (mock_data_output_channel.to_worker_id, StateFrame(state))
            ],
        )

        def fake_switch_context():
            current_input_state = (
                main_loop.context.state_processing_manager.current_input_state
            )
            if current_input_state is not None:
                main_loop.context.state_processing_manager.current_output_state = (
                    DummyExecutor.process_state(current_input_state, 0)
                )

        monkeypatch.setattr(main_loop, "_switch_context", fake_switch_context)

        first_state = State({"value": 1})
        second_state = State({"value": 41})

        main_loop._process_state_frame(StateFrame(first_state))
        main_loop._process_state_frame(StateFrame(second_state))

        first_output: DataElement = output_queue.get()
        second_output: DataElement = output_queue.get()

        assert first_output.tag == mock_data_output_channel
        assert isinstance(first_output.payload, StateFrame)
        assert first_output.payload.frame["value"] == 2
        assert first_output.payload.frame["port"] == 0

        assert second_output.tag == mock_data_output_channel
        assert isinstance(second_output.payload, StateFrame)
        assert second_output.payload.frame["value"] == 42
        assert second_output.payload.frame["port"] == 0

    @pytest.mark.timeout(5)
    def test_main_loop_thread_can_align_ecm(
        self,
        mock_link,
        mock_data_input_channel,
        mock_data_output_channel,
        mock_control_output_channel,
        mock_control_input_channel,
        input_queue,
        output_queue,
        mock_binary_tuple,
        mock_binary_data_element,
        main_loop_thread,
        mock_assign_input_port_binary,
        mock_assign_output_port_binary,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_end_of_upstream,
        mock_query_statistics,
        command_sequence,
        reraise,
    ):
        main_loop_thread.start()

        # can process AssignPort
        input_queue.put(mock_assign_input_port_binary)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )
        input_queue.put(mock_assign_output_port_binary)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddInputChannel
        input_queue.put(mock_add_input_channel)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process AddPartitioning
        input_queue.put(mock_add_partitioning)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        # can process InitializeExecutor
        input_queue.put(mock_initialize_executor)
        assert output_queue.get() == DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                return_invocation=ReturnInvocation(
                    command_id=command_sequence,
                    return_value=ControlReturn(empty_return=EmptyReturn()),
                )
            ),
        )

        scope = [mock_control_input_channel, mock_data_input_channel]
        command_mapping = {
            mock_control_input_channel.to_worker_id.name: ControlInvocation(
                "NoOperation", EmptyRequest(), AsyncRpcContext(), 98
            )
        }
        test_ecm = EmbeddedControlMessage(
            "test_ecm", EmbeddedControlMessageType.ALL_ALIGNMENT, scope, command_mapping
        )
        input_queue.put(ECMElement(tag=mock_control_input_channel, payload=test_ecm))
        input_queue.put(mock_binary_data_element)
        input_queue.put(ECMElement(tag=mock_data_input_channel, payload=test_ecm))

        # The two outputs land on different channel sub-queues:
        #   - DataElement on the data channel to the downstream worker
        #   - DCMElement (NoOperation reply) on the control channel back to "sender"
        # output_queue is a priority multi-queue. With both items present,
        # the control sub-queue (priority 1) outranks the data sub-queue
        # (priority 2), so the control reply must come out first. Wait for
        # both channels to have their item before popping, so the priority
        # guarantee is what we're actually testing — see #4524.
        control_reply_channel = ChannelIdentity(
            ActorVirtualIdentity("dummy_worker_id"),
            ActorVirtualIdentity("sender"),
            is_control=True,
        )

        def channel_size(channel: ChannelIdentity) -> int:
            # Sub-queues are added lazily on first put, so the channel may not
            # exist in the LBMQ yet. Treat that as size zero.
            if channel not in output_queue._queue.sub_queues:
                return 0
            return output_queue._queue.size(channel)

        deadline = time.time() + 5.0
        while channel_size(mock_data_output_channel) == 0 or (
            channel_size(control_reply_channel) == 0
        ):
            if time.time() > deadline:
                raise AssertionError(
                    f"timed out waiting for outputs on both channels; "
                    f"data={channel_size(mock_data_output_channel)}, "
                    f"control={channel_size(control_reply_channel)}"
                )
            time.sleep(0.001)

        # Priority pulls control before data when both are queued.
        output_control_element = output_queue.get()
        assert isinstance(output_control_element, DCMElement), (
            f"expected control reply first (priority), got {type(output_control_element).__name__}"
        )
        assert output_control_element.tag == control_reply_channel
        assert output_control_element.payload.return_invocation.command_id == 98
        assert (
            output_control_element.payload.return_invocation.return_value
            == ControlReturn(empty_return=EmptyReturn())
        )

        output_data_element = output_queue.get()
        assert isinstance(output_data_element, DataElement), (
            f"expected data element second, got {type(output_data_element).__name__}"
        )
        assert output_data_element.tag == mock_data_output_channel
        assert isinstance(output_data_element.payload, DataFrame)
        data_frame: DataFrame = output_data_element.payload
        assert len(data_frame.frame) == 1
        assert data_frame.frame.to_pylist()[0][
            "test-1"
        ] == b"pickle    " + pickle.dumps(mock_binary_tuple["test-1"])
        reraise()

    @pytest.mark.timeout(2)
    def test_process_input_state_persists_output_state_to_storage(
        self,
        main_loop,
        mock_data_output_channel,
        monkeypatch,
    ):
        # process_input_state must invoke save_state_to_storage_if_needed
        # with the freshly emitted output state, so every state that flows
        # downstream is also durable on the upstream output port.
        class DummyExecutor:
            @staticmethod
            def process_state(state: State, port: int) -> State:
                return State({"value": state["value"] + 1, "port": port})

        saved_states: list[State] = []
        main_loop.context.executor_manager.executor = DummyExecutor()
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "emit_state",
            lambda state, loop_counter, *_: [
                (mock_data_output_channel.to_worker_id, StateFrame(state))
            ],
        )
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "save_state_to_storage_if_needed",
            lambda state, loop_counter, *_: saved_states.append(state),
        )

        def fake_switch_context():
            current_input_state = (
                main_loop.context.state_processing_manager.current_input_state
            )
            if current_input_state is not None:
                main_loop.context.state_processing_manager.current_output_state = (
                    DummyExecutor.process_state(current_input_state, 0)
                )

        monkeypatch.setattr(main_loop, "_switch_context", fake_switch_context)

        main_loop._process_state_frame(StateFrame(State({"value": 1})))
        main_loop._process_state_frame(StateFrame(State({"value": 41})))

        # Each input state produced one output state, so both must have
        # been persisted in order.
        assert [s["value"] for s in saved_states] == [2, 42]
        assert all(s["port"] == 0 for s in saved_states)

    @pytest.mark.timeout(2)
    def test_process_start_channel_persists_produce_state_on_start_output(
        self,
        main_loop,
        mock_data_output_channel,
        monkeypatch,
    ):
        # The state emitted by an executor's `produce_state_on_start` must
        # also be persisted via `save_state_to_storage_if_needed`, so a
        # downstream worker in a different region can replay it from the
        # iceberg state table.
        #
        # This is the integration path exercised in real workflows when
        # users override `produce_state_on_start`. `_process_start_channel`
        # → `process_input_state` → DataProcessor.process_internal_marker
        # (StartChannel) → executor.produce_state_on_start → _set_output_state
        # → MainLoop reads output state → emit + save.
        on_start_state = State({"flag": True})

        class DummyExecutor:
            @staticmethod
            def produce_state_on_start(port: int) -> State:
                # Tag with port so we can also assert the right port id
                # was forwarded.
                return State({**on_start_state, "port": port})

        saved_states: list[State] = []
        main_loop.context.executor_manager.executor = DummyExecutor()
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "emit_state",
            lambda state, loop_counter, *_: [
                (mock_data_output_channel.to_worker_id, StateFrame(state))
            ],
        )
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "save_state_to_storage_if_needed",
            lambda state, loop_counter, *_: saved_states.append(state),
        )
        # _send_ecm_to_data_channels touches output_manager state we don't
        # set up here; for this test the ECM forwarding is irrelevant -- the
        # SAVE path is what we're pinning. Stub it.
        monkeypatch.setattr(main_loop, "_send_ecm_to_data_channels", lambda *_: None)

        # Simulate the DP-thread side: when MainLoop yields, the DataProcessor
        # consumes the StartChannel marker and runs produce_state_on_start.
        def fake_switch_context():
            from core.models.internal_marker import StartChannel as _StartChannel

            tpm = main_loop.context.tuple_processing_manager
            if isinstance(tpm.current_internal_marker, _StartChannel):
                # mimic DataProcessor.process_internal_marker(StartChannel)
                produced = DummyExecutor.produce_state_on_start(port=0)
                main_loop.context.state_processing_manager.current_output_state = (
                    produced
                )
                tpm.current_internal_marker = None  # consumed

        monkeypatch.setattr(main_loop, "_switch_context", fake_switch_context)

        # Drive the path: this is exactly what `_process_ecm` calls when a
        # StartChannel ECM arrives and the start_channel handler has set
        # the marker.
        from core.models.internal_marker import StartChannel

        main_loop.context.tuple_processing_manager.current_internal_marker = (
            StartChannel(0)
        )
        main_loop._process_start_channel()

        # The state produced by produce_state_on_start must be persisted to
        # iceberg via save_state_to_storage_if_needed. Without this, a
        # downstream worker in a different region cannot observe the state.
        assert len(saved_states) == 1, (
            f"produce_state_on_start emitted a state but it was not persisted "
            f"to storage. saved_states={saved_states}"
        )
        assert saved_states[0]["flag"] is True
        # loop_counter is no longer part of the user State; it rides on the
        # StateFrame envelope / its own materialized column.
        assert "loop_counter" not in saved_states[0]
        assert saved_states[0]["port"] == 0

    @pytest.mark.timeout(2)
    def test_process_input_state_does_not_save_when_no_output(
        self,
        main_loop,
        monkeypatch,
    ):
        # When the executor returns no output state (process_state returned
        # None), save_state_to_storage_if_needed must not be called -- no
        # state means nothing to materialize.
        save_calls: list[State] = []
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "emit_state",
            lambda state, loop_counter, *_: [],
        )
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "save_state_to_storage_if_needed",
            lambda state, loop_counter, *_: save_calls.append(state),
        )
        # Pretend DataProc consumed the input but produced no output.
        monkeypatch.setattr(main_loop, "_switch_context", lambda: None)

        main_loop._process_state_frame(StateFrame(State({"value": 1})))

        assert save_calls == []

    @pytest.mark.timeout(2)
    def test_main_loop_thread_can_process_state(
        self,
        mock_data_output_channel,
        mock_control_output_channel,
        input_queue,
        output_queue,
        main_loop,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_state_data_elements,
        mock_end_of_upstream,
        state_processing_executor,
        command_sequence,
        reraise,
    ):
        # End-to-end coverage of the state-processing path through the real
        # MainLoop + DataProcessor threads. The single-switch state handshake
        # in MainLoop.process_input_state means each state is emitted in its
        # own cycle (no lag), and an EndChannel ECM after the last state
        # produces an additional output via produce_state_on_finish.
        main_loop_thread.start()

        for setup_msg in [
            mock_assign_input_port,
            mock_assign_output_port,
            mock_add_input_channel,
            mock_add_partitioning,
            mock_initialize_executor,
        ]:
            input_queue.put(setup_msg)
            assert output_queue.get() == DCMElement(
                tag=mock_control_output_channel,
                payload=DirectControlMessagePayloadV2(
                    return_invocation=ReturnInvocation(
                        command_id=command_sequence,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    )
                ),
            )

        # Going through the InitializeExecutor RPC above sets up the rest of
        # the worker state (output schema, partitioning bookkeeping). Swap
        # the executor instance with the test helper here so the test can
        # assert the executor's process_state and produce_state_on_finish
        # actually ran, without depending on Python's cross-test module
        # caching for operator classes loaded via OpExecWithCode.
        main_loop.context.executor_manager.executor = state_processing_executor

        # Send four states. With the lag-free state pipeline we expect each
        # state to produce its own output in order.
        for state_element in mock_state_data_elements:
            input_queue.put(state_element)

        for expected_value in (1, 2, 3, 4):
            output_data_element: DataElement = output_queue.get()
            assert output_data_element.tag == mock_data_output_channel
            assert isinstance(output_data_element.payload, StateFrame), (
                f"expected StateFrame for value={expected_value}, got "
                f"{type(output_data_element.payload).__name__}"
            )
            output_state = output_data_element.payload.frame
            assert output_state["value"] == expected_value, (
                f"state outputs arrived out of order: expected value="
                f"{expected_value}, got value={output_state['value']}"
            )
            assert output_state["processed_marker"] == "executed"
            assert output_state["port"] == 0

        # Send EndChannel to drive _process_end_channel. The executor's
        # produce_state_on_finish writes a finish-marker state into
        # current_output_state inside DataProc's process_internal_marker;
        # MainLoop's process_input_state then emits it.
        input_queue.put(mock_end_of_upstream)

        # Drain the control reply messages so the next data
        # output_queue.get() returns the post-EndChannel data emission.
        output_queue.disable_data(InternalQueue.DisableType.DISABLE_BY_PAUSE)
        for _ in range(3):
            control_reply = output_queue.get()
            assert isinstance(control_reply, DCMElement), (
                f"expected DCMElement during EndChannel teardown, got "
                f"{type(control_reply).__name__}"
            )
        output_queue.enable_data(InternalQueue.DisableType.DISABLE_BY_PAUSE)

        end_channel_state_output: DataElement = output_queue.get()
        assert end_channel_state_output.tag == mock_data_output_channel
        assert isinstance(end_channel_state_output.payload, StateFrame), (
            f"expected StateFrame for the EndChannel-driven emission, got "
            f"{type(end_channel_state_output.payload).__name__}"
        )
        end_channel_state = end_channel_state_output.payload.frame
        assert "finish_marker" in end_channel_state, (
            f"EndChannel emission should be the finish-marker state from "
            f"produce_state_on_finish, got {end_channel_state!r}"
        )
        assert end_channel_state["finish_marker"] == "produce_state_on_finish_ran"

        reraise()

    @pytest.mark.timeout(2)
    def test_main_loop_thread_can_process_state_after_tuple(
        self,
        mock_data_output_channel,
        mock_control_output_channel,
        input_queue,
        output_queue,
        main_loop,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_data_element,
        mock_state_data_elements,
        state_processing_executor,
        command_sequence,
        reraise,
    ):
        # Coverage for the mixed (tuple, then state) input sequence: a
        # tuple followed by several state DataElements should still emit
        # every state's processed output in order.
        main_loop_thread.start()

        for setup_msg in [
            mock_assign_input_port,
            mock_assign_output_port,
            mock_add_input_channel,
            mock_add_partitioning,
            mock_initialize_executor,
        ]:
            input_queue.put(setup_msg)
            assert output_queue.get() == DCMElement(
                tag=mock_control_output_channel,
                payload=DirectControlMessagePayloadV2(
                    return_invocation=ReturnInvocation(
                        command_id=command_sequence,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    )
                ),
            )

        main_loop.context.executor_manager.executor = state_processing_executor

        # Tuple first, then four states.
        input_queue.put(mock_data_element)
        warmup_output: DataElement = output_queue.get()
        assert warmup_output.tag == mock_data_output_channel
        assert isinstance(warmup_output.payload, DataFrame)

        for state_element in mock_state_data_elements:
            input_queue.put(state_element)

        for expected_value in (1, 2, 3, 4):
            output_data_element: DataElement = output_queue.get()
            assert output_data_element.tag == mock_data_output_channel
            assert isinstance(output_data_element.payload, StateFrame), (
                f"expected StateFrame for value={expected_value}, got "
                f"{type(output_data_element.payload).__name__}"
            )
            output_state = output_data_element.payload.frame
            assert output_state["value"] == expected_value, (
                f"state outputs after a tuple arrived out of order: "
                f"expected value={expected_value}, "
                f"got value={output_state['value']}"
            )
            assert output_state["processed_marker"] == "executed"

        reraise()

    @pytest.mark.timeout(2)
    def test_main_loop_thread_keeps_the_loop_variables_when_another_state_arrives(
        self,
        mock_data_input_channel,
        mock_data_output_channel,
        mock_control_output_channel,
        input_queue,
        output_queue,
        main_loop,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_data_element,
        command_sequence,
        reraise,
    ):
        # Xiaozhen's scenario on #8642, through the real MainLoop and
        # DataProcessor threads: inside a loop, the loop's state, then the
        # state a body operator upstream returns from produce_state_on_finish
        # (the "no loop" envelope, also depth 0), then a tuple. The operator
        # must still read the loop's i; reading only the latest state message
        # fails with KeyError 'i'. Its process_state returns None for both
        # states: the loop's state still goes on unchanged, ahead of the
        # tuple, and the body operator's own state does not.
        class LoopVariableReader(UDFOperatorV2):
            def process_state(self, state, port):
                return None

            def process_tuple(self, tuple_, port):
                yield Tuple(
                    {"test-1": tuple_["test-1"], "test-2": self.loop_variables["i"]}
                )

        main_loop_thread.start()

        for setup_msg in [
            mock_assign_input_port,
            mock_assign_output_port,
            mock_add_input_channel,
            mock_add_partitioning,
            mock_initialize_executor,
        ]:
            input_queue.put(setup_msg)
            assert output_queue.get() == DCMElement(
                tag=mock_control_output_channel,
                payload=DirectControlMessagePayloadV2(
                    return_invocation=ReturnInvocation(
                        command_id=command_sequence,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    )
                ),
            )

        main_loop.context.executor_manager.executor = LoopVariableReader()

        for frame in (
            StateFrame(State({"i": 2}), loop_counter=0, loop_start_id="loop-1"),
            StateFrame(State({"note": "from-body-op"})),
        ):
            input_queue.put(DataElement(tag=mock_data_input_channel, payload=frame))
        input_queue.put(mock_data_element)

        forwarded: DataElement = output_queue.get()
        assert forwarded.tag == mock_data_output_channel
        assert forwarded.payload == StateFrame(
            State({"i": 2}), loop_counter=0, loop_start_id="loop-1"
        )
        output: DataElement = output_queue.get()
        assert output.tag == mock_data_output_channel
        assert isinstance(output.payload, DataFrame), output
        assert output.payload.frame.to_pylist() == [{"test-1": "hello", "test-2": 2}]

        reraise()

    @pytest.mark.timeout(2)
    def test_main_loop_thread_binds_the_loop_variables_at_the_first_tuple(
        self,
        mock_data_input_channel,
        mock_data_output_channel,
        mock_control_output_channel,
        input_queue,
        output_queue,
        main_loop,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_data_element,
        command_sequence,
        reraise,
    ):
        # Through the real MainLoop and DataProcessor threads: the outer
        # loop's i, a tuple, then a deeper i (a body UDF's
        # produce_state_on_finish), then another tuple. The operator's
        # generated code reads the i bound at its first tuple, as a JVM
        # operator does; UDF code reads the later one. Its process_state
        # returns None for both states: the outer loop's state still goes on,
        # ahead of the first tuple, and the body UDF's own state does not.
        class BoundTextReader(UDFOperatorV2):
            def process_state(self, state, port):
                return None

            def process_tuple(self, tuple_, port):
                yield Tuple(
                    {
                        "test-1": self.loop_variable_text("i"),
                        "test-2": self.loop_variables["i"],
                    }
                )

        main_loop_thread.start()

        for setup_msg in [
            mock_assign_input_port,
            mock_assign_output_port,
            mock_add_input_channel,
            mock_add_partitioning,
            mock_initialize_executor,
        ]:
            input_queue.put(setup_msg)
            assert output_queue.get() == DCMElement(
                tag=mock_control_output_channel,
                payload=DirectControlMessagePayloadV2(
                    return_invocation=ReturnInvocation(
                        command_id=command_sequence,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    )
                ),
            )

        main_loop.context.executor_manager.executor = BoundTextReader()

        for payload in (
            StateFrame(State({"i": 1}), loop_counter=1, loop_start_id="outer"),
            mock_data_element.payload,
            StateFrame(State({"i": 5})),
            mock_data_element.payload,
        ):
            input_queue.put(DataElement(tag=mock_data_input_channel, payload=payload))

        forwarded: DataElement = output_queue.get()
        assert forwarded.tag == mock_data_output_channel
        assert forwarded.payload == StateFrame(
            State({"i": 1}), loop_counter=1, loop_start_id="outer"
        )
        rows = []
        for _ in range(2):
            output: DataElement = output_queue.get()
            assert output.tag == mock_data_output_channel
            assert isinstance(output.payload, DataFrame), output
            rows += output.payload.frame.to_pylist()
        assert rows == [{"test-1": "1", "test-2": 1}, {"test-1": "1", "test-2": 5}]

        reraise()

    @staticmethod
    def _expected_port_completed_dcm(
        mock_control_output_channel, command_id, port_id, is_input
    ):
        return DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                control_invocation=ControlInvocation(
                    method_name="PortCompleted",
                    command_id=command_id,
                    context=AsyncRpcContext(
                        sender=ActorVirtualIdentity(name="dummy_worker_id"),
                        receiver=ActorVirtualIdentity(name="COORDINATOR"),
                    ),
                    command=ControlRequest(
                        port_completed_request=PortCompletedRequest(
                            port_id=port_id, input=is_input
                        )
                    ),
                )
            ),
        )

    @staticmethod
    def _expected_worker_completed_dcm(mock_control_output_channel):
        return DCMElement(
            tag=mock_control_output_channel,
            payload=DirectControlMessagePayloadV2(
                control_invocation=ControlInvocation(
                    method_name="WorkerExecutionCompleted",
                    command_id=2,
                    context=AsyncRpcContext(
                        sender=ActorVirtualIdentity(name="dummy_worker_id"),
                        receiver=ActorVirtualIdentity(name="COORDINATOR"),
                    ),
                    command=ControlRequest(empty_request=EmptyRequest()),
                )
            ),
        )

    @staticmethod
    def _forwarded_ecm(mock_data_output_channel, method_name, alignment):
        return ECMElement(
            tag=mock_data_output_channel,
            payload=EmbeddedControlMessage(
                EmbeddedControlMessageIdentity(method_name),
                alignment,
                [],
                {
                    mock_data_output_channel.to_worker_id.name: ControlInvocation(
                        method_name,
                        ControlRequest(empty_request=EmptyRequest()),
                        AsyncRpcContext(ActorVirtualIdentity(), ActorVirtualIdentity()),
                        -1,
                    )
                },
            ),
        )

    @staticmethod
    def _drain_until(output_queue, done, timeout=15.0):
        # Non-blocking drain of the output queue against a deadline. A
        # regression that deadlocks the MainLoop/DataProcessor handshake never
        # satisfies `done`, so we return the partial batch at the deadline and
        # let the caller pytest.fail() -- the whole pytest process is never
        # hung because the worker runs on a daemon thread.
        deadline = time.time() + timeout
        collected = []
        while time.time() < deadline:
            while output_queue.size() > 0:
                collected.append(output_queue.get())
            if done(collected):
                return collected
            time.sleep(0.005)
        return collected

    @pytest.mark.timeout(30)
    def test_zero_tuple_channel_completes_worker(
        self,
        mock_link,
        mock_data_output_channel,
        mock_control_output_channel,
        input_queue,
        output_queue,
        main_loop,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_executor,
        mock_start_channel,
        mock_end_of_upstream,
        command_sequence,
        reraise,
    ):
        # A worker whose input port receives a StartChannel->EndChannel bracket
        # with ZERO DataElements (the untaken branch of an If read through an
        # InputPortMaterializationReaderRunnable, or a filter that drops
        # everything on a materialized edge) must still process both ECMs and
        # reach COMPLETED. Two sub-bugs made this hang/crash on the old
        # loop-feb branch:
        #   (1) DEADLOCK: MainLoop._process_ecm re-read current_internal_marker
        #       AFTER a _switch_context(), so the DataProcessor could pop the
        #       marker mid-switch and MainLoop skipped _process_end_channel ->
        #       both threads park forever.
        #   (2) STATE GRAPH: a zero-tuple worker never enters RUNNING (only
        #       _process_data_element does that), so completion is a direct
        #       READY -> COMPLETED transition, which the transition graph must
        #       permit.
        # Run on a daemon thread and detect completion by deadline-polling the
        # state manager so a regression deadlock fails cleanly instead of
        # hanging the whole pytest process.
        main_loop_thread.daemon = True
        main_loop_thread.start()

        for setup_msg in [
            mock_assign_input_port,
            mock_assign_output_port,
            mock_add_input_channel,
            mock_add_partitioning,
            mock_initialize_executor,
        ]:
            input_queue.put(setup_msg)
            assert output_queue.get() == DCMElement(
                tag=mock_control_output_channel,
                payload=DirectControlMessagePayloadV2(
                    return_invocation=ReturnInvocation(
                        command_id=command_sequence,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    )
                ),
            )

        # The worker is READY here and never enters RUNNING (no data element).
        assert main_loop.context.state_manager.confirm_state(WorkerState.READY)

        # Zero tuples between StartChannel and EndChannel.
        input_queue.put(mock_start_channel)
        input_queue.put(mock_end_of_upstream)

        expected_worker_completed = self._expected_worker_completed_dcm(
            mock_control_output_channel
        )
        collected = self._drain_until(
            output_queue,
            lambda items: expected_worker_completed in items,
        )

        if not main_loop.context.state_manager.confirm_state(WorkerState.COMPLETED):
            pytest.fail(
                "zero-tuple worker did not reach COMPLETED within the deadline "
                "-- likely the _process_ecm marker-after-switch deadlock or a "
                "missing READY->COMPLETED transition. "
                f"state={main_loop.context.state_manager.get_current_state()}, "
                f"collected={collected}"
            )

        # Both the input and output ports complete, and the worker signals
        # WorkerExecutionCompleted -- all on the coordinator control channel.
        expected_input_port_completed = self._expected_port_completed_dcm(
            mock_control_output_channel, 0, mock_link.to_port_id, True
        )
        expected_output_port_completed = self._expected_port_completed_dcm(
            mock_control_output_channel, 1, PortIdentity(id=0), False
        )
        assert expected_input_port_completed in collected
        assert expected_output_port_completed in collected
        assert expected_worker_completed in collected

        # Both ECMs are forwarded downstream on the data output channel.
        assert (
            self._forwarded_ecm(
                mock_data_output_channel,
                "StartChannel",
                EmbeddedControlMessageType.NO_ALIGNMENT,
            )
            in collected
        )
        assert (
            self._forwarded_ecm(
                mock_data_output_channel,
                "EndChannel",
                EmbeddedControlMessageType.PORT_ALIGNMENT,
            )
            in collected
        )

        reraise()

    @staticmethod
    def _columns_reported_per_port(items):
        # {port -> the columns the table handed to that port carried}, read off
        # the tuples PortColumnsTableOperator emits from process_table.
        reported = {}
        for item in items:
            if not isinstance(item, DataElement) or not isinstance(
                item.payload, DataFrame
            ):
                continue
            for _, row in item.payload.frame.to_pandas().iterrows():
                reported[int(row["test-2"])] = row["test-1"]
        return reported

    @pytest.mark.timeout(30)
    def test_second_input_port_with_no_rows_finishes_as_itself(
        self,
        mock_control_output_channel,
        mock_data_element,
        input_queue,
        output_queue,
        main_loop,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_second_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_second_input_channel,
        mock_add_partitioning,
        mock_initialize_port_columns_executor,
        mock_start_channel,
        mock_second_start_channel,
        mock_end_of_upstream,
        mock_second_end_of_upstream,
        command_sequence,
        reraise,
    ):
        # Port 0 carries a row, port 1 carries nothing at all. A marker belongs
        # to the port whose channel delivered it, not to whichever port last
        # had a tuple, so port 1 has to finish as port 1 and arrive with the
        # columns it was declared to carry. Read the port off the tuple rather
        # than off the order the two arrive in.
        main_loop_thread.daemon = True
        main_loop_thread.start()

        for setup_msg in [
            mock_assign_input_port,
            mock_assign_second_input_port,
            mock_assign_output_port,
            mock_add_input_channel,
            mock_add_second_input_channel,
            mock_add_partitioning,
            mock_initialize_port_columns_executor,
        ]:
            input_queue.put(setup_msg)
            assert output_queue.get() == DCMElement(
                tag=mock_control_output_channel,
                payload=DirectControlMessagePayloadV2(
                    return_invocation=ReturnInvocation(
                        command_id=command_sequence,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    )
                ),
            )

        input_queue.put(mock_start_channel)
        input_queue.put(mock_data_element)
        input_queue.put(mock_end_of_upstream)
        input_queue.put(mock_second_start_channel)
        input_queue.put(mock_second_end_of_upstream)

        collected = self._drain_until(
            output_queue,
            lambda items: len(self._columns_reported_per_port(items)) == 2,
        )
        reported = self._columns_reported_per_port(collected)

        # Port 1 reporting nothing at all means its marker was read as port 0's,
        # which finishes port 0 twice and leaves the empty port unfinished.
        assert reported == {
            0: "test-1,test-2",
            1: "test-1,test-2",
        }, f"collected={collected}"

        reraise()

    @pytest.mark.timeout(30)
    def test_empty_on_finish_after_tuples_completes_worker(
        self,
        mock_link,
        mock_tuple,
        mock_data_output_channel,
        mock_control_output_channel,
        input_queue,
        output_queue,
        main_loop,
        main_loop_thread,
        mock_assign_input_port,
        mock_assign_output_port,
        mock_add_input_channel,
        mock_add_partitioning,
        mock_initialize_empty_on_finish_executor,
        mock_data_element,
        mock_end_of_upstream,
        command_sequence,
        monkeypatch,
        reraise,
    ):
        # Sibling case: after processing real tuples, an EndChannel whose
        # on_finish yields NOTHING must also complete cleanly. The empty
        # on_finish is exhausted inside a single hand-off (DataProcessor
        # ._set_output_tuple runs no per-output switch dance, it just sets
        # finished_current), and MainLoop must not lose the completion signal.

        # Guard the udf-v1 executor-module-contamination landmine: force a
        # unique module name so cross-test importlib caching can't hand us a
        # stale operator class. (main's ExecutorManager already uses a
        # process-wide unique counter, so this is belt-and-suspenders.)
        unique_name = f"udf_empty_on_finish_{uuid.uuid4().hex}"
        monkeypatch.setattr(
            main_loop.context.executor_manager,
            "gen_module_file_name",
            lambda: (unique_name, f"{unique_name}.py"),
        )

        main_loop_thread.daemon = True
        main_loop_thread.start()

        for setup_msg in [
            mock_assign_input_port,
            mock_assign_output_port,
            mock_add_input_channel,
            mock_add_partitioning,
            mock_initialize_empty_on_finish_executor,
        ]:
            input_queue.put(setup_msg)
            assert output_queue.get() == DCMElement(
                tag=mock_control_output_channel,
                payload=DirectControlMessagePayloadV2(
                    return_invocation=ReturnInvocation(
                        command_id=command_sequence,
                        return_value=ControlReturn(empty_return=EmptyReturn()),
                    )
                ),
            )

        # The loaded executor must be our zero-yield-on_finish operator, not a
        # stale cached class from another test.
        assert (
            type(main_loop.context.executor_manager.executor).__name__
            == "EmptyOnFinishOperator"
        )

        # One real tuple: the operator echoes it and the worker enters RUNNING.
        input_queue.put(mock_data_element)
        echoed: DataElement = output_queue.get()
        assert echoed.tag == mock_data_output_channel
        assert isinstance(echoed.payload, DataFrame)
        assert Tuple(echoed.payload.frame.to_pylist()[0]) == mock_tuple

        # EndChannel with an empty on_finish must still complete the worker.
        input_queue.put(mock_end_of_upstream)

        expected_worker_completed = self._expected_worker_completed_dcm(
            mock_control_output_channel
        )
        collected = self._drain_until(
            output_queue,
            lambda items: expected_worker_completed in items,
        )

        if not main_loop.context.state_manager.confirm_state(WorkerState.COMPLETED):
            pytest.fail(
                "worker with an empty on_finish did not reach COMPLETED within "
                "the deadline -- the single-hand-off completion signal was lost. "
                f"state={main_loop.context.state_manager.get_current_state()}, "
                f"collected={collected}"
            )

        expected_input_port_completed = self._expected_port_completed_dcm(
            mock_control_output_channel, 0, mock_link.to_port_id, True
        )
        expected_output_port_completed = self._expected_port_completed_dcm(
            mock_control_output_channel, 1, PortIdentity(id=0), False
        )
        assert expected_input_port_completed in collected
        assert expected_output_port_completed in collected
        assert expected_worker_completed in collected

        # The EndChannel ECM is forwarded downstream on the data output channel.
        assert (
            self._forwarded_ecm(
                mock_data_output_channel,
                "EndChannel",
                EmbeddedControlMessageType.PORT_ALIGNMENT,
            )
            in collected
        )

        reraise()

    @pytest.mark.timeout(2)
    def test_console_message_rpc_fires_before_exception_pause(
        self, main_loop, monkeypatch
    ):
        # Pin the coordinator-facing contract: when DataProcessor raises
        # during an executor call, the stack-trace ConsoleMessage must
        # reach the coordinator *before* the worker enters EXCEPTION_PAUSE
        # — otherwise the UI sees a paused worker with no error to show
        # until the user resumes. The DataProcessor side queues the
        # message before the switch (covered by
        # test_data_processor.TestExecutorSession); this test pins the
        # MainLoop side: post-switch hook flushes RPCs first, pauses last.
        events = []

        monkeypatch.setattr(
            main_loop,
            "_send_console_message",
            lambda msg: events.append(("rpc", msg)),
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: events.append(("pause", pause_type)),
        )

        try:
            raise RuntimeError("boom-from-executor")
        except RuntimeError:
            exc_info = sys.exc_info()
        main_loop.context.exception_manager.set_exception_info(exc_info)
        main_loop.context.console_message_manager.put_message(
            ConsoleMessage(
                worker_id="dummy_worker_id",
                timestamp=current_time_in_local_timezone(),
                msg_type=ConsoleMessageType.ERROR,
                source="test:_capture_exc_info:0",
                title="RuntimeError: boom-from-executor",
                message="RuntimeError: boom-from-executor",
            )
        )

        main_loop._post_switch_context_checks()

        kinds = [e[0] for e in events]
        assert kinds == ["rpc", "pause"], (
            "console message must reach coordinator before pause; "
            f"observed order: {kinds}"
        )
        assert events[0][1].msg_type == ConsoleMessageType.ERROR
        assert "boom-from-executor" in events[0][1].title
        assert events[1][1] is PauseType.EXCEPTION_PAUSE

    @pytest.mark.timeout(2)
    def test_complete_reports_loopend_condition_error_instead_of_crashing(
        self, main_loop, monkeypatch
    ):
        # A user condition error must hold the region before any port completes.
        class _BoomLoopEnd(LoopEndOperator):
            def __init__(self):
                super().__init__()
                self.closed = False

            def condition(self):
                raise ValueError("name 'i' is not defined")

            def close(self):
                self.closed = True

        executor = _BoomLoopEnd()
        main_loop.context.executor_manager.executor = executor

        console_msgs = []
        pauses = []
        jumped = []
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: pauses.append(pause_type),
        )
        monkeypatch.setattr(
            main_loop, "_jump_to_loop_start", lambda *args: jumped.append(True)
        )

        # Must not raise: a bad condition is reported, not propagated.
        ports, _, completed = self._capture_end_channel_effects(main_loop, monkeypatch)
        monkeypatch.setattr(
            main_loop.context.input_manager, "all_ports_completed", lambda: True
        )
        monkeypatch.setattr(
            main_loop.context.output_manager, "is_missing_output_ports", lambda: False
        )
        main_loop._process_end_channel()
        assert ports == []
        assert completed == []

        assert jumped == [], "must not take the loop-back edge on a failed condition"
        assert not executor.closed, "must return before completing the worker"
        assert main_loop.context.exception_manager.has_exception()
        assert pauses == [PauseType.EXCEPTION_PAUSE]
        error_msgs = [m for m in console_msgs if m.msg_type == ConsoleMessageType.ERROR]
        assert len(error_msgs) == 1
        assert "ValueError" in error_msgs[0].title
        assert "name 'i' is not defined" in error_msgs[0].title

    @pytest.mark.timeout(2)
    def test_complete_reports_loopback_write_error_instead_of_crashing(
        self, main_loop, monkeypatch
    ):
        # A failed checkpoint leaves the worker paused before it can request a jump.
        class _JumpingLoopEnd(LoopEndOperator):
            def __init__(self):
                super().__init__()
                self.closed = False

            def condition(self):
                return True

            def close(self):
                self.closed = True

        executor = _JumpingLoopEnd()
        executor.state = State({"i": 1})
        main_loop.context.executor_manager.executor = executor
        main_loop._loop_start_id = "loop-start-1"
        main_loop.context.loop_start_port_uris = {"loop-start-1": "vfs:///x"}

        console_msgs = []
        pauses = []
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: pauses.append(pause_type),
        )

        class _Doc:
            def replace_one(self, item):
                raise OSError("iceberg commit failed")

        monkeypatch.setattr(
            "core.runnables.main_loop.DocumentFactory.create_document",
            lambda uri, schema: _Doc(),
        )

        # Must not raise: a failed back-edge write is reported, not propagated.
        ports, _, completed = self._capture_end_channel_effects(main_loop, monkeypatch)
        monkeypatch.setattr(
            main_loop.context.input_manager, "all_ports_completed", lambda: True
        )
        monkeypatch.setattr(
            main_loop.context.output_manager, "is_missing_output_ports", lambda: False
        )
        main_loop._process_end_channel()
        assert ports == []
        assert completed == []

        assert not executor.closed, "must return before completing the worker"
        assert main_loop.context.exception_manager.has_exception()
        assert pauses == [PauseType.EXCEPTION_PAUSE]
        error_msgs = [m for m in console_msgs if m.msg_type == ConsoleMessageType.ERROR]
        assert len(error_msgs) == 1
        assert "iceberg commit failed" in error_msgs[0].title

    @pytest.mark.timeout(2)
    def test_emit_and_save_state_reports_error_instead_of_killing_thread(
        self, main_loop, monkeypatch
    ):
        # State serialization (state.to_tuple -> to_json) runs on the main loop
        # thread inside _emit_and_save_state, outside DataProcessor's guarded
        # executor session. A non-JSON-serializable loop variable (e.g. a numpy
        # array) makes save_state_to_storage_if_needed raise; without a guard it
        # propagates through run()'s @logger.catch(reraise=True) and kills the
        # thread, hanging the workflow with no operator-facing error. It must be
        # reported like a UDF error (exception manager + ERROR console message +
        # EXCEPTION_PAUSE) instead.
        console_msgs = []
        pauses = []
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: pauses.append(pause_type),
        )
        monkeypatch.setattr(
            main_loop.context.output_manager, "emit_state", lambda *a, **k: []
        )

        def _boom(*args, **kwargs):
            raise TypeError("State value of type ndarray is not JSON serializable")

        monkeypatch.setattr(
            main_loop.context.output_manager,
            "save_state_to_storage_if_needed",
            _boom,
        )

        # Must not raise: the serialization error is reported, not propagated.
        main_loop._emit_and_save_state(State({"weights": 1}), 0, "")

        assert main_loop.context.exception_manager.has_exception()
        assert pauses == [PauseType.EXCEPTION_PAUSE]
        error_msgs = [m for m in console_msgs if m.msg_type == ConsoleMessageType.ERROR]
        assert len(error_msgs) == 1
        assert "not JSON serializable" in error_msgs[0].title

    @pytest.mark.timeout(2)
    def test_end_channel_holds_region_when_state_emit_fails(
        self, main_loop, monkeypatch
    ):
        # When a state-emission error is reported during _process_end_channel,
        # the worker must NOT go on to send port_completed / complete(): those
        # RPCs would let the coordinator mark the region complete despite the
        # reported error (port-based region completion). The guard holds the
        # region so the reported error is not a false success.
        completed = []
        port_completed_calls = []

        def _boom_process_input_state(*args, **kwargs):
            # Simulate a reported state-emit failure on the main loop thread.
            try:
                raise TypeError("not JSON serializable")
            except TypeError as err:
                main_loop.context.report_exception(err)
                main_loop._check_exception()

        monkeypatch.setattr(main_loop, "process_input_state", _boom_process_input_state)
        monkeypatch.setattr(main_loop, "process_input_tuple", lambda: None)
        monkeypatch.setattr(main_loop, "complete", lambda: completed.append(True))

        class _Coordinator:
            def port_completed(self, request):
                port_completed_calls.append(request)

        monkeypatch.setattr(
            main_loop._async_rpc_client, "coordinator_stub", lambda: _Coordinator()
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: None,
        )
        monkeypatch.setattr(main_loop, "_send_console_message", lambda msg: None)

        main_loop._process_end_channel()

        assert port_completed_calls == [], (
            "must not complete ports after a reported error"
        )
        assert completed == [], "must not complete the worker after a reported error"

    # -- Loop counter is runtime-owned (relocated from test_loop_operators) ---
    #
    # loop_counter is not part of State; it rides on the StateFrame envelope and
    # the runtime (_process_state_frame) owns the +1/-1. On the nested
    # pass-through branches the operator must be skipped entirely.

    def _capture_state_emit(self, main_loop, monkeypatch):
        """Stub emit/save/switch/reset; return (emitted, switched, reset_calls).

        Each `emitted` entry is (state, loop_counter, loop_start_id) so tests
        can assert the loop metadata the runtime attaches to the StateFrame
        envelope. The emit stub mirrors the real 3-arg
        `OutputManager.emit_state` signature, so a signature drift between the
        runtime and the manager fails here instead of being masked.
        `reset_calls` records each `output_manager.reset_output_storage()` call
        (stubbed so the real iceberg-truncation never runs in the unit test);
        the inner-LoopEnd pass-through is expected to fire it once, the consume
        path never.
        """
        emitted = []
        switched = []
        reset_calls = []
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(main_loop, "_switch_context", lambda: switched.append(True))
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "reset_output_storage",
            lambda: reset_calls.append(True),
        )
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "emit_state",
            lambda state, loop_counter, loop_start_id="": (
                emitted.append((state, loop_counter, loop_start_id)) or []
            ),
        )
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "save_state_to_storage_if_needed",
            lambda state, loop_counter, loop_start_id="": None,
        )
        return emitted, switched, reset_calls

    def test_loopstart_reentry_increments_counter_and_skips_operator(
        self, main_loop, monkeypatch
    ):
        # A state arriving with a loop_start_id stamped on its envelope is an
        # outer loop's state passing through this inner LoopStart. The runtime
        # forwards it with loop_counter + 1 (keeping the outer id) and must
        # NOT invoke the operator.
        class StubLoopStart(LoopStartOperator):
            def process_table(self, table, port):
                yield

        main_loop.context.executor_manager.executor = StubLoopStart()
        emitted, switched, reset_calls = self._capture_state_emit(
            main_loop, monkeypatch
        )

        main_loop._process_state_frame(
            StateFrame(
                State({"i": 5}),
                loop_counter=1,
                loop_start_id="outer-loop",
            )
        )

        assert switched == [], "nested pass-through must not invoke the operator"
        assert len(emitted) == 1
        emitted_state, emitted_counter, emitted_id = emitted[0]
        assert emitted_counter == 2  # 1 + 1
        assert emitted_state["i"] == 5
        assert "loop_counter" not in emitted_state  # never leaks into State
        # the outer loop's id rides through unchanged
        assert emitted_id == "outer-loop"
        assert reset_calls == [], "a LoopStart never resets output storage"

    def test_loopstart_merges_unstamped_state_instead_of_forwarding_it(
        self, main_loop, monkeypatch
    ):
        # Unstamped upstream values seed the first iteration.
        class StubLoopStart(LoopStartOperator):
            def process_table(self, table, port):
                yield

        executor = StubLoopStart()
        main_loop.context.executor_manager.executor = executor
        emitted, switched, reset_calls = self._capture_state_emit(
            main_loop, monkeypatch
        )
        monkeypatch.setattr(
            main_loop.context.state_processing_manager,
            "get_output_state",
            lambda: None,
        )

        main_loop._process_state_frame(
            StateFrame(State({"seed": 7}), loop_counter=0, loop_start_id="")
        )

        assert emitted == [], "an unstamped state at a LoopStart is not forwarded"
        assert switched == [True], "it reaches the operator, which merges it"
        assert reset_calls == []
        # It is handed to the operator as the current input state, so
        # LoopStartOperator.process_state merges it into self.state.
        passed = main_loop.context.state_processing_manager.current_input_state
        assert passed == State({"seed": 7})

        main_loop.context.is_loop_continuation = True
        switched.clear()
        main_loop._process_state_frame(
            StateFrame(State({"seed": 7}), loop_counter=0, loop_start_id="")
        )
        assert switched == [], "a jump must not reintroduce an upstream-only seed"

    def test_loopend_passthrough_decrements_resets_output_and_skips_operator(
        self, main_loop, monkeypatch
    ):
        # loop_counter > 0 at a LoopEnd means the state belongs to an outer
        # loop: the runtime decrements and forwards, skipping the operator.
        # Reviewer feedback (#discussion_r3400851478): it also resets this
        # (inner) LoopEnd's output storage -- the outer loop advancing is the
        # signal to drop the previous outer iteration's rows; see the
        # reset_output_storage call site in _process_state_frame for the
        # full story.
        main_loop.context.executor_manager.executor = _FalseLoopEnd()
        emitted, switched, reset_calls = self._capture_state_emit(
            main_loop, monkeypatch
        )

        main_loop._process_state_frame(
            StateFrame(
                State({"outer_var": "v"}),
                loop_counter=2,
                loop_start_id="outer-loop",
            )
        )

        assert switched == [], "pass-through must not invoke the operator"
        assert reset_calls == [True], "pass-through resets the inner LoopEnd output"
        assert len(emitted) == 1
        emitted_state, emitted_counter, emitted_id = emitted[0]
        assert emitted_counter == 1  # 2 - 1
        assert emitted_state["outer_var"] == "v"
        # the outer loop's id rides through unchanged
        assert emitted_id == "outer-loop"

        following = StateFrame(State({"k": 3}), loop_counter=1, loop_start_id="parent")
        main_loop._process_state_frame(following)
        assert emitted[-1] == ({"k": 3}, 0, "parent")
        assert reset_calls == [True], (
            "a second enclosing frame must not clear the first"
        )

        main_loop.context.is_loop_continuation = True
        main_loop._forwarded_enclosing_state = False  # fresh worker on a back edge
        main_loop._process_state_frame(following)
        assert len(emitted) == 2
        assert reset_calls == [True]

    def test_loopend_consume_defers_operator_to_end_channel(
        self, main_loop, monkeypatch
    ):
        # loop_counter == 0 is the matching loop. The runtime STASHES the state
        # here and runs the operator at EndChannel instead
        # (_consume_pending_loop_state): the loop's input table is read from the
        # Loop Start's input-port materialization, and that read must not
        # overlap this worker's own materialization reader, which is still
        # streaming at consume time. Nothing observable moves: the matching
        # consume emits no state downstream either way.
        # Reviewer feedback (#discussion_r3285892237): the envelope's loop
        # metadata (loop_counter / loop_start_id) is internal runtime data --
        # the runtime captures it onto its own instance state, and the
        # user-facing State handed to the operator carries only the inner
        # State's keys, never the envelope names.
        executor = _FalseLoopEnd()
        main_loop.context.executor_manager.executor = executor
        emitted, switched, reset_calls = self._capture_state_emit(
            main_loop, monkeypatch
        )
        # No output from the operator -> no emit work after consume.
        monkeypatch.setattr(
            main_loop.context.state_processing_manager,
            "get_output_state",
            lambda: None,
        )
        # Stub the runtime's table read (the real one opens the Loop Start's
        # input-port materialization; pinned by the jump/read URI tests).
        loop_table = Table([Tuple({"v": 1})])
        reads = []

        def _read():
            reads.append(True)
            return loop_table

        monkeypatch.setattr(main_loop, "_read_loop_input_table", _read)
        consumed = []
        monkeypatch.setattr(
            executor, "process_state", lambda st, port: consumed.append((st, port))
        )

        incoming = State({"i": 42, "acc": [1, 2, 3]})
        main_loop._process_state_frame(
            StateFrame(incoming, loop_counter=0, loop_start_id="outer-loop")
        )

        # At consume: state collected, operator NOT invoked, table NOT read yet
        # (no storage I/O while this worker's reader is still streaming).
        assert switched == [], "consume must not invoke the operator yet"
        assert consumed == [], "the update must not run before EndChannel"
        assert reads == [], "the table must not be read at consume time"
        assert executor._attached_table is None
        assert emitted == [], "the matching consume emits no state downstream"
        assert reset_calls == [], "consume / single loop must not reset output"
        # The runtime captured the envelope metadata onto its own instance
        # state...
        assert main_loop._loop_start_id == "outer-loop"

        # Then at EndChannel the deferred consume runs: the table is read once
        # (the reader has finished by now) and handed to the operator.
        main_loop._consume_pending_loop_state(executor)

        assert reads == [True], "the table is read exactly once, at EndChannel"
        assert executor._attached_table is loop_table
        assert consumed == [(incoming, 0)]
        # ...but never wrote it into the user-facing State the operator sees:
        # the state handed over carries only the inner State's keys, never the
        # envelope names.
        assert set(consumed[0][0].keys()) == {"i", "acc"}

    def test_loopend_deferred_consume_registers_state_first(
        self, main_loop, monkeypatch
    ):
        # The deferred consume calls process_state directly, bypassing
        # DataProcessor.process_state (which registers the state message), so
        # it must register the stashed state itself before the user's update.
        executor = _FalseLoopEnd()
        main_loop.context.executor_manager.executor = executor
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(
            main_loop, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
        )
        pending = State({"i": 7})
        main_loop._process_state_frame(StateFrame(pending, loop_start_id="loop"))
        seen = []
        monkeypatch.setattr(
            executor,
            "process_state",
            lambda st, port: seen.append((dict(executor.loop_variables), st)),
        )

        main_loop._consume_pending_loop_state(executor)

        assert seen == [({"i": 7}, pending)]
        assert executor.loop_variables == {"i": 7}
        assert executor.loop_variable_text("i") == "7"

    def test_state_frame_reaches_the_operator_with_its_loop_counter(
        self, main_loop, monkeypatch
    ):
        # The operator registers each state message with the nesting depth its
        # envelope carries, so the frame's loop_counter must reach the
        # DataProcessor alongside the state.
        self._capture_state_emit(main_loop, monkeypatch)
        spm = main_loop.context.state_processing_manager
        handed = []
        monkeypatch.setattr(
            main_loop,
            "_switch_context",
            lambda: handed.append(
                (spm.current_input_state, spm.current_input_loop_counter)
            ),
        )

        main_loop._process_state_frame(
            StateFrame(State({"i": 1}), loop_counter=1, loop_start_id="outer-loop")
        )

        assert handed == [(State({"i": 1}), 1)]

    def test_loopend_back_edge_writes_its_own_state_not_the_loop_variables(
        self, main_loop, monkeypatch
    ):
        # The deferred consume registers the stashed message on
        # `loop_variables`; the user's update writes the next iteration's loop
        # variables to the LoopEnd's own `state`. The back-edge must carry the
        # latter.
        class _IncrementingLoopEnd(LoopEndOperator):
            def process_state(self, state, port):
                self.run_update("i += 1", state)
                return None

            def condition(self):
                return True

        executor = _IncrementingLoopEnd()
        main_loop.context.executor_manager.executor = executor
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(
            main_loop, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
        )
        pending = State({"i": 7})
        main_loop._process_state_frame(StateFrame(pending, loop_start_id="outer-loop"))

        main_loop._consume_pending_loop_state(executor)

        assert executor.loop_variables == {"i": 7}
        assert pending == State({"i": 7}), "the registered message is unchanged"
        assert executor.state == State({"i": 8})

        main_loop.context.loop_start_port_uris = {"outer-loop": "vfs:///wf/port/outer"}
        events = []
        self._patch_create_document(monkeypatch, events)

        main_loop._jump_to_loop_start(executor, self._stub_coordinator([]))

        puts = [event for event in events if event[0] == "replace_one"]
        assert puts == [("replace_one", State({"i": 8}).to_tuple(0))]

    def test_loopend_collects_unstamped_publication_without_changing_jump_target(
        self, main_loop, monkeypatch
    ):
        # A loop-body operator that emits its own boundary state
        # (produce_state_on_start/finish -- a public API on both engine sides)
        # sends it with the "no loop" envelope (counter 0, id ""). It is a
        # value the body computed for this loop, so the LoopEnd collects it for
        # the user's update and condition instead of sending it out of the
        # block. It must not clobber the captured back-jump id with "", which
        # would fail the deferred consume's bookkeeping-URI lookup for
        # LoopStart ''.
        executor = _FalseLoopEnd()
        main_loop.context.executor_manager.executor = executor
        emitted, switched, reset_calls = self._capture_state_emit(
            main_loop, monkeypatch
        )
        # The loop's own state was already collected and its id captured.
        main_loop._loop_start_id = "loop-start-1"

        main_loop._process_state_frame(
            StateFrame(
                State({"note": "from-body-op"}),
                loop_counter=0,
                loop_start_id="",
            )
        )

        assert switched == [], "unstamped state must not invoke the operator"
        assert reset_calls == [], "unstamped state must not reset output"
        assert emitted == [], "own-block publications must not escape the LoopEnd"
        assert main_loop._loop_start_id == "loop-start-1", (
            "an unstamped state must not clobber the captured back-jump id"
        )
        # It was collected for the user's update.
        monkeypatch.setattr(
            main_loop, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
        )
        consumed = []
        monkeypatch.setattr(
            executor, "process_state", lambda st, port: consumed.append(st)
        )
        main_loop._consume_pending_loop_state(executor)
        assert consumed == [{"note": "from-body-op"}]

    @pytest.mark.timeout(2)
    def test_end_channel_holds_the_region_when_only_unstamped_states_arrived(
        self, main_loop, monkeypatch
    ):
        # Collecting unstamped states is right for a body operator's own
        # boundary state, but it must not hide the symptom of a LOST stamp:
        # a hop that blanks the envelope (the bug class #6660/#6661 fixed)
        # makes the loop's OWN state arrive unstamped, with no LoopStart to
        # jump back to. A Loop End that received an unstamped state and never
        # a stamped one must fail loudly -- and it must do so from
        # _process_end_channel, BEFORE port_completed goes out, because region
        # completion is port-based: reported from complete() the error would
        # arrive after the coordinator already considers the region done.
        executor = _FalseLoopEnd()
        main_loop.context.executor_manager.executor = executor
        self._capture_state_emit(main_loop, monkeypatch)

        completed = []
        port_completed_calls = []
        console_msgs = []
        monkeypatch.setattr(main_loop, "process_input_tuple", lambda: None)
        monkeypatch.setattr(main_loop, "complete", lambda: completed.append(True))
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: None,
        )

        class _Coordinator:
            def port_completed(self, request):
                port_completed_calls.append(request)

        monkeypatch.setattr(
            main_loop._async_rpc_client, "coordinator_stub", lambda: _Coordinator()
        )

        # The loop's own state arrives with its stamp lost upstream.
        main_loop._process_state_frame(
            StateFrame(State({"i": 0}), loop_counter=0, loop_start_id="")
        )
        assert main_loop._took_unstamped_state is True

        monkeypatch.setattr(main_loop, "process_input_state", lambda *a, **k: None)
        main_loop._process_end_channel()

        assert main_loop.context.exception_manager.has_exception()
        error_msgs = [m for m in console_msgs if m.msg_type == ConsoleMessageType.ERROR]
        assert len(error_msgs) == 1
        assert "loop envelope was lost upstream" in error_msgs[0].title
        assert port_completed_calls == [], "no port may be reported complete"
        assert completed == [], "the worker must not complete"

    def test_complete_accepts_unstamped_state_alongside_the_loop_state(
        self, main_loop, monkeypatch
    ):
        # The legitimate shape: a body operator's boundary state and the
        # loop's own stamped state are both collected. The completion guard
        # must stay silent, in either arrival order.
        for body_state_first in (True, False):
            executor = _FalseLoopEnd()
            main_loop.context.executor_manager.executor = executor
            main_loop._took_unstamped_state = False
            main_loop._loop_start_id = ""
            self._capture_state_emit(main_loop, monkeypatch)
            monkeypatch.setattr(
                main_loop.context.state_processing_manager,
                "get_output_state",
                lambda: None,
            )

            body = StateFrame(
                State({"note": "from-body-op"}), loop_counter=0, loop_start_id=""
            )
            loop = StateFrame(
                State({"i": 0}), loop_counter=0, loop_start_id="outer-loop"
            )
            for frame in (body, loop) if body_state_first else (loop, body):
                main_loop._process_state_frame(frame)

            # Must not raise, in either order.
            main_loop._check_loop_state_arrived()
            assert main_loop._took_unstamped_state is True
            assert main_loop._loop_start_id == "outer-loop"

    def test_loopend_consumes_its_loop_state_once_per_iteration(
        self, main_loop, monkeypatch
    ):
        # A loop body may branch and converge on the Loop End, so its input
        # port takes fan-in. Every reader on that port replays its own
        # branch's states, so Loop Start's state arrives once per branch, and
        # here one branch's operator also added a name to it. The copies merge
        # as no-ops, whichever arrives last, and the update runs once, on
        # every name. Assert through the whole deferred path, not just the
        # collection.
        executor = _FalseLoopEnd()
        main_loop.context.executor_manager.executor = executor
        emitted, switched, reset_calls = self._capture_state_emit(
            main_loop, monkeypatch
        )
        monkeypatch.setattr(
            main_loop, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
        )
        consumed = []
        monkeypatch.setattr(
            executor, "process_state", lambda st, port: consumed.append((st, port))
        )

        def deliver(values):
            main_loop._process_state_frame(
                StateFrame(State(values), loop_counter=0, loop_start_id="outer-loop")
            )

        deliver({"i": 42})  # the fast branch's copy
        deliver({"i": 42, "half": 21})  # a body operator added half
        deliver({"i": 42})  # the slow branch's copy

        assert emitted == [], "a consume emits nothing downstream, copy or not"
        assert reset_calls == []
        assert main_loop._loop_start_id == "outer-loop"

        main_loop._consume_pending_loop_state(executor)

        assert switched == [], "the deferred consume does not switch context"
        assert consumed == [(State({"i": 42, "half": 21}), 0)], (
            "the operator must update exactly once, on every name"
        )

    # ------------------------------------------------------------------ #
    # Loop variables, set once per iteration
    #
    # A worker keeps, per loop depth, the value of each name the loop's
    # states (the ones stamped with their Loop Start) carried in the
    # iteration it runs: a name it does not hold yet is added, an equal
    # value changes nothing, and another value fails where it arrives. A
    # loop's state that brings no name new to its input port is a copy and
    # is dropped. A body operator sends its loop's state on, with the names
    # its process_state adds, and fails when process_state changes one. A
    # Loop End merges every state of its loop the same way, stamped or
    # not, and saves Loop Start's names, which Loop Start's state lists
    # under __loop_variables__, and the names its update binds.
    # ------------------------------------------------------------------ #

    @staticmethod
    def _conflict(name, earlier, later):
        return (
            f"loop variable {name} got two different values in one iteration, "
            f"{earlier} and {later}: a loop's variables must not change inside "
            "its body"
        )

    @staticmethod
    def _change(name, earlier, later):
        return (
            f"process_state changed loop variable {name} from {earlier} to "
            f"{later}: a loop's variables must not change inside its body; send "
            "the new value under a new name"
        )

    @staticmethod
    def _reported(runtime, errors):
        """The messages of the errors ``runtime`` reported go to ``errors``;
        without that list, the worker must have reported none."""
        reported = [
            str(info[1]) for info in runtime.context.exception_manager.exc_info_history
        ]
        if errors is None:
            assert reported == [], reported
        else:
            errors.extend(reported)

    @staticmethod
    def _run_operator_on(runtime, executor, monkeypatch):
        """Stand in for the DataProcessor thread of ``runtime``: register each
        state with its depth and run ``executor``'s process_state on it, on the
        input port it arrived on, reporting what it raises."""
        manager = runtime.context.state_processing_manager

        def run_operator():
            state = manager.get_input_state()
            try:
                executor.register_state(state, manager.current_input_loop_counter)
                manager.current_output_state = executor.process_state(
                    state, runtime.context.tuple_processing_manager.get_input_port_id()
                )
            except Exception as err:
                runtime.context.report_exception(err)

        monkeypatch.setattr(runtime, "_switch_context", run_operator)

    @staticmethod
    def _off_the_wire(frame):
        """A copy of ``frame``, as a worker gets one off the wire."""
        return StateFrame(
            State.from_json(frame.frame.to_json()),
            frame.loop_counter,
            frame.loop_start_id,
        )

    def _run_body_worker(self, monkeypatch, executor, frames, errors=None):
        """Hand ``frames`` to a fresh worker running ``executor``, with an
        output port, on its input port 0, each as a copy off the wire, and
        return the state frames the worker sends. The messages of the errors
        the worker reports go to ``errors``; without that list, it must report
        none."""
        runtime = MainLoop("Worker:WF7-body-main-0", InternalQueue(), InternalQueue())
        try:
            runtime.context.executor_manager.executor = executor
            runtime.context.output_manager.add_output_port(
                PortIdentity(0, internal=False), Schema()
            )
            sent = []
            monkeypatch.setattr(runtime, "_check_and_process_control", lambda: None)
            monkeypatch.setattr(runtime, "_send_console_message", lambda msg: None)
            monkeypatch.setattr(
                runtime.context.output_manager,
                "emit_state",
                lambda state, depth, owner: sent.append(
                    self._off_the_wire(StateFrame(state, depth, owner))
                )
                or [],
            )
            monkeypatch.setattr(
                runtime.context.output_manager,
                "save_state_to_storage_if_needed",
                lambda state, depth, owner: None,
            )
            self._run_operator_on(runtime, executor, monkeypatch)
            channel = self._register_input_port(
                runtime, Schema(), PortIdentity(0, internal=False), "upstream"
            )
            for frame in frames:
                runtime.receive(
                    DataElement(tag=channel, payload=self._off_the_wire(frame))
                )
            self._reported(runtime, errors)
            return sent
        finally:
            runtime.stop()

    def test_a_copy_of_a_loops_state_is_dropped_before_the_callback(self, monkeypatch):
        # Two body branches meet at this operator, or two workers upstream
        # send it the same state: Loop Start's state arrives twice on one
        # input port, then a state with a name an operator upstream added. A
        # copy brings no name new to the port, so it is neither registered,
        # handed to process_state nor sent again; the state with the new name
        # is processed.
        executor = RecordingOperator()
        loop_start = StateFrame(State({"K": 2}), 0, "loop")
        added = StateFrame(State({"K": 2, "half": 1}), 0, "loop")

        sent = self._run_body_worker(
            monkeypatch, executor, [loop_start, loop_start, added, loop_start, added]
        )

        assert executor.calls == [(0, {"K": 2}), (0, {"K": 2, "half": 1})]
        assert [
            (frame.frame, frame.loop_counter, frame.loop_start_id) for frame in sent
        ] == [({"K": 2}, 0, "loop"), ({"K": 2, "half": 1}, 0, "loop")]

    @pytest.mark.parametrize(
        "first, second",
        [pytest.param(1, 2, id="1-and-2"), pytest.param(False, 0, id="false-and-0")],
    )
    def test_a_loops_state_that_gives_a_name_another_value_fails_on_arrival(
        self, main_loop, monkeypatch, first, second
    ):
        # Two states of one loop give x two values at one depth, also False
        # and 0, which Python's == takes for one value but JSON and a JVM
        # operator keep apart: the second fails where it arrives, naming x,
        # before anything of it is registered, processed or sent, and the
        # worker pauses with the error. Reading x still gives the first value.
        executor = RecordingOperator()
        main_loop.context.executor_manager.executor = executor
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(main_loop, "_send_console_message", lambda msg: None)
        pauses, sent = [], []
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: pauses.append(pause_type),
        )
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "emit_state",
            lambda state, depth, owner: sent.append(dict(state)) or [],
        )
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "save_state_to_storage_if_needed",
            lambda state, depth, owner: None,
        )
        self._run_operator_on(main_loop, executor, monkeypatch)
        channel = self._register_input_port(
            main_loop, Schema(), PortIdentity(0, internal=False), "upstream"
        )

        for values in ({"i": 0, "x": first}, {"i": 0, "x": second, "y": 3}):
            main_loop.receive(
                DataElement(tag=channel, payload=StateFrame(State(values), 0, "loop"))
            )

        errors = []
        self._reported(main_loop, errors)
        assert errors == [self._conflict("x", first, second)]
        assert pauses == [PauseType.EXCEPTION_PAUSE]
        assert executor.calls == [(0, {"i": 0, "x": first})]
        assert sent == [{"i": 0, "x": first}]
        assert dict(executor.loop_variables) == {"i": 0, "x": first}
        assert type(executor.loop_variables["x"]) is type(first)

    def test_one_name_at_two_depths_is_two_variables(self, monkeypatch):
        # An inner loop's n and an enclosing loop's n are different variables:
        # neither fails, each state goes on at its own depth, and the operator
        # reads the inner one.
        executor = RecordingOperator()

        sent = self._run_body_worker(
            monkeypatch,
            executor,
            [
                StateFrame(State({"n": 1}), 1, "outer"),
                StateFrame(State({"n": 2}), 0, "inner"),
            ],
        )

        assert [
            (frame.frame, frame.loop_counter, frame.loop_start_id) for frame in sent
        ] == [({"n": 1}, 1, "outer"), ({"n": 2}, 0, "inner")]
        assert executor.loop_variables["n"] == 2

    @pytest.mark.parametrize("how", ["in-place", "in-place-returning-none", "new"])
    def test_a_process_state_that_changes_a_loop_variable_fails_naming_it(
        self, monkeypatch, how
    ):
        # A loop's variables do not change inside its body: a process_state
        # that changes K, on the state it got or in a State of its own, fails,
        # naming K and both values, and the worker sends nothing.
        def process_state(state, port):
            if how == "new":
                return State({**state, "K": 3})
            state["K"] = 3
            return None if how == "in-place-returning-none" else state

        executor = EmptyOnFinishOperator()
        executor.process_state = process_state
        errors = []

        sent = self._run_body_worker(
            monkeypatch,
            executor,
            [StateFrame(State({"i": 0, "K": 2}), 0, "loop")],
            errors,
        )

        assert errors == [self._change("K", 2, 3)]
        assert sent == []

    @pytest.mark.parametrize(
        "change, name, earlier, later",
        [
            pytest.param(
                lambda state: state["hist"].append(2), "hist", [1], [1, 2], id="a-list"
            ),
            pytest.param(
                lambda state: state["cfg"].update(lr=0.1),
                "cfg",
                {"lr": 1.0},
                {"lr": 0.1},
                id="a-dict",
            ),
        ],
    )
    def test_a_process_state_that_changes_a_list_or_dict_in_place_fails_naming_it(
        self, monkeypatch, change, name, earlier, later
    ):
        # A loop variable can hold a list or a dict, which process_state can
        # change in place through the state it got. That changes the loop
        # variable, so the operator fails, naming it and both values, and
        # sends nothing. A copy of the state that arrives next is dropped, as
        # a copy, with no error of its own.
        errors = []

        sent = self._run_body_worker(
            monkeypatch,
            StateChangingOperator(change),
            [StateFrame(State({"i": 0, "hist": [1], "cfg": {"lr": 1.0}}), 0, "loop")]
            * 2,
            errors,
        )

        assert errors == [self._change(name, earlier, later)]
        assert sent == []

    @pytest.mark.parametrize(
        "earlier, later",
        [
            pytest.param(False, 0, id="false-to-0"),
            pytest.param(True, 1, id="true-to-1"),
            pytest.param(True, 1.0, id="true-to-1.0"),
            pytest.param([False], [0], id="inside-a-list"),
            pytest.param(False, np.array([0]), id="false-to-a-numpy-array-of-0"),
        ],
    )
    def test_a_process_state_that_turns_a_boolean_into_a_number_fails_naming_it(
        self, monkeypatch, earlier, later
    ):
        # Xiaozhen's case on #9366: Python's == takes False for 0, but JSON
        # and a JVM operator keep a boolean apart from a number. A UDF that
        # sets flag from False to 0 changes it, so the operator fails, naming
        # flag, and sends nothing.
        errors = []

        sent = self._run_body_worker(
            monkeypatch,
            AddingOperator(lambda state: {"flag": later}),
            [StateFrame(State({"i": 0, "flag": earlier}), 0, "loop")],
            errors,
        )

        assert errors == [self._change("flag", earlier, later)]
        assert sent == []

    @pytest.mark.parametrize(
        "held, computed",
        [
            pytest.param(True, lambda: np.float64(0.7) > 0.5, id="a-numpy-boolean"),
            pytest.param(
                True, lambda: np.array([0.7]) > 0.5, id="a-numpy-array-of-a-boolean"
            ),
            pytest.param(float("nan"), lambda: np.float32("nan"), id="a-numpy-nan"),
            pytest.param([3, 4], lambda: (3, 4), id="a-tuple-for-a-list"),
        ],
    )
    def test_a_value_computed_again_in_another_type_keeps_its_value(
        self, monkeypatch, held, computed
    ):
        # A UDF that computes a loop variable again can get it in another type
        # that stands for the same value: a numpy boolean, as
        # numpy.float64(0.7) > 0.5 gives, a numpy array of one boolean, a
        # numpy NaN, or a tuple for a list, which JSON writes as the same
        # array. The variable keeps its value and goes on as the value the
        # worker holds, which State's JSON can write; it could not write the
        # numpy values.
        sent = self._run_body_worker(
            monkeypatch,
            AddingOperator(lambda state: {"v": computed()}),
            [StateFrame(State({"i": 0, "v": held}), 0, "loop")],
        )

        assert [frame.frame.to_json() for frame in sent] == [
            State({"i": 0, "v": held}).to_json()
        ]

    @pytest.mark.parametrize(
        "how", ["del-returning-none", "pop-returning-the-state", "clear-returning-none"]
    )
    def test_a_name_process_state_deletes_from_a_loops_state_still_goes_on(
        self, monkeypatch, how
    ):
        # A body operator cannot drop its loop's names: a name process_state
        # deletes from the state it got still goes on, with the value it
        # arrived with.
        def process_state(state, port):
            if how == "clear-returning-none":
                state.clear()
                return None
            if how == "del-returning-none":
                del state["K"]
                return None
            state.pop("K")
            return state

        executor = EmptyOnFinishOperator()
        executor.process_state = process_state

        sent = self._run_body_worker(
            monkeypatch, executor, [StateFrame(State({"i": 0, "K": 2}), 0, "loop")]
        )

        assert [
            (frame.frame, frame.loop_counter, frame.loop_start_id) for frame in sent
        ] == [({"i": 0, "K": 2}, 0, "loop")]

    @pytest.mark.parametrize(
        "returns, sends",
        [
            pytest.param(lambda state: None, {"i": 0, "K": 2}, id="none"),
            pytest.param(lambda state: state, {"i": 0, "K": 2}, id="the-state"),
            pytest.param(
                lambda state: State({"K": 2.0, "half": 1}),
                {"i": 0, "K": 2, "half": 1},
                id="equal-values-and-a-new-name",
            ),
        ],
    )
    def test_a_body_operator_sends_its_loops_state_on(
        self, monkeypatch, returns, sends
    ):
        # Body operators send their loop's state on, at the depth it arrived
        # at, whatever process_state returns: as it arrived when it returns
        # None or hands the state back, and with the names a State it returns
        # adds. That State may repeat a loop variable's value, also as another
        # type (2.0 == 2), but not change it, and the variable goes on with
        # the value it holds: K stays the int 2.
        executor = EmptyOnFinishOperator()
        executor.process_state = lambda state, port: returns(state)

        sent = self._run_body_worker(
            monkeypatch, executor, [StateFrame(State({"i": 0, "K": 2}), 3, "loop")]
        )

        assert [
            (frame.frame.to_json(), frame.loop_counter, frame.loop_start_id)
            for frame in sent
        ] == [(State(sends).to_json(), 3, "loop")]

    @pytest.mark.parametrize("loop_start_first", [True, False])
    def test_loop_end_reads_a_loop_variable_as_it_was_set_whatever_the_order(
        self, main_loop, monkeypatch, loop_start_first
    ):
        # A body branch's process_state returns K as 2.0, which equals Loop
        # Start's 2, and adds half; the other branch sends Loop Start's state
        # on. Loop End reads K as Loop Start set it, an int, whichever state
        # arrives first, and saves it as one.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0, "K": 2})
        branch = self._run_body_worker(
            monkeypatch,
            AddingOperator(lambda state: {"K": 2.0, "half": 1}),
            [loop_start],
        )
        frames = [loop_start, *branch] if loop_start_first else [*branch, loop_start]

        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "kind = type(K).__name__\ni += 1", frames
        )

        assert (executor.state["kind"], executor.state["half"]) == ("int", 1)
        assert saved.to_json() == State({"i": 1, "K": 2, "kind": "int"}).to_json()

    def test_a_name_a_body_operator_adds_is_a_loop_variable_from_then_on(
        self, monkeypatch
    ):
        # A body operator's process_state that returns only a new name sends
        # it on with the loop's state, which it cannot drop. From then on the
        # name is held: a later state of the loop that gives it another value
        # fails on arrival, naming it.
        executor = AddingOperator(lambda state: {"half": state["lr"] // 2})
        errors = []

        sent = self._run_body_worker(
            monkeypatch,
            executor,
            [
                StateFrame(State({"i": 0, "lr": 8}), 0, "loop"),
                StateFrame(State({"half": 3}), 0, "loop"),
            ],
            errors,
        )

        assert [frame.frame for frame in sent] == [{"i": 0, "lr": 8, "half": 4}]
        assert errors == [self._conflict("half", 4, 3)]

    @pytest.mark.parametrize(
        "loss",
        [
            pytest.param(float("nan"), id="nan"),
            pytest.param([0.5, float("nan")], id="nan-in-a-list"),
            pytest.param({"train": float("nan")}, id="nan-in-a-dict"),
        ],
    )
    def test_a_loop_variable_that_holds_nan_keeps_its_value(
        self, main_loop, monkeypatch, loss
    ):
        # A State carries NaN (Python's json writes it), such as a loss once
        # training diverges, and NaN never equals itself under ==. Loop Start
        # sets best to NaN, and a body operator with two workers adds loss,
        # which holds a NaN too. The operator after it gets the two workers'
        # copies, hands the state back, and sends it on once; Loop End takes
        # that state and a copy from another branch as one, with no error,
        # and saves best.
        loop_start = self._issued_by_loop_start(
            monkeypatch, {"i": 0, "best": float("nan")}
        )
        adding = self._run_body_worker(
            monkeypatch, AddingOperator(lambda state: {"loss": loss}), [loop_start]
        )
        after = RecordingOperator()

        sent = self._run_body_worker(monkeypatch, after, [*adding, *adding])

        assert len(after.calls) == 1
        assert [repr(frame.frame) for frame in sent] == [repr(adding[0].frame)]
        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "i += 1", [*sent, *adding]
        )
        assert repr(executor.state["loss"]) == repr(loss)
        assert repr(saved) == repr(State({"i": 1, "best": float("nan")}))

    @pytest.mark.parametrize(
        "loss",
        [
            pytest.param(lambda: float("nan"), id="nan"),
            pytest.param(lambda: [0.5, float("nan")], id="nan-in-a-list"),
            pytest.param(lambda: {"train": float("nan")}, id="nan-in-a-dict"),
        ],
    )
    def test_a_process_state_that_returns_a_nan_of_its_own_keeps_the_value(
        self, monkeypatch, loss
    ):
        # A loop variable holds a NaN, and a body operator's process_state
        # computes it again, as a NaN of its own: that is the value the loop
        # variable holds, not another one, so the operator sends the loop's
        # state on with no error.
        executor = AddingOperator(lambda state: {"loss": loss()})

        sent = self._run_body_worker(
            monkeypatch,
            executor,
            [StateFrame(State({"i": 0, "loss": loss()}), 0, "loop")],
        )

        assert [repr(frame.frame) for frame in sent] == [
            repr(State({"i": 0, "loss": loss()}))
        ]

    @pytest.mark.parametrize("loop_start_id", ["loop", ""])
    def test_a_state_goes_on_when_process_state_returns_none_only_inside_a_loop(
        self, monkeypatch, loop_start_id
    ):
        # A process_state that returns None for a loop's state still has it
        # sent on, unchanged and at the depth it arrived at, so the operators
        # after it and the Loop End get the loop's variables. A state without
        # a Loop Start stamp is not sent on, as before.
        class ReturnsNone(UDFOperatorV2):
            def process_state(self, state, port):
                return None

            def process_tuple(self, tuple_, port):
                yield tuple_

        sent = self._run_body_worker(
            monkeypatch, ReturnsNone(), [StateFrame(State({"K": 2}), 2, loop_start_id)]
        )

        assert [
            (frame.frame, frame.loop_counter, frame.loop_start_id) for frame in sent
        ] == ([({"K": 2}, 2, "loop")] if loop_start_id else [])

    def test_a_process_state_that_raises_sends_the_loops_state_nowhere(
        self, monkeypatch
    ):
        # A process_state that raises returns nothing: the error is reported
        # and the loop's state it got is not sent on.
        class Raises(UDFOperatorV2):
            def process_state(self, state, port):
                raise ValueError("bad state")

            def process_tuple(self, tuple_, port):
                yield tuple_

        errors = []

        sent = self._run_body_worker(
            monkeypatch, Raises(), [StateFrame(State({"K": 2}), 0, "loop")], errors
        )

        assert errors == ["bad state"]
        assert sent == []

    def test_states_without_a_loop_start_stamp_are_processed_as_they_come(
        self, monkeypatch
    ):
        # Only a loop's states are taken write-once. Every other state is
        # processed and sent as before: two equal ones twice, and a second
        # value of a name too, which reading the name then reports.
        executor = RecordingOperator()

        sent = self._run_body_worker(
            monkeypatch,
            executor,
            [
                StateFrame(State({"m": 1})),
                StateFrame(State({"m": 1})),
                StateFrame(State({"m": 2})),
            ],
        )

        assert executor.calls == [(0, {"m": 1}), (0, {"m": 1}), (0, {"m": 2})]
        assert [frame.frame for frame in sent] == [{"m": 1}, {"m": 1}, {"m": 2}]
        assert {frame.loop_start_id for frame in sent} == {""}
        with pytest.raises(RuntimeError, match="got two different values"):
            executor.loop_variables["m"]

    @pytest.mark.parametrize("loop_start_first", [True, False])
    def test_a_name_one_branch_adds_is_read_where_the_branches_meet(
        self, main_loop, monkeypatch, loop_start_first
    ):
        # The loop body splits after Loop Start (x = 1): one branch's UDF adds
        # x2 = 2, the other sends Loop Start's state on, and the branches meet
        # at a body operator before Loop End. Wherever the other branch's
        # state falls, the meeting operator reads x2 = 2 and x = 1, and so
        # does Loop End. Arriving after the state with x2, Loop Start's state
        # brings nothing new and is dropped.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0, "x": 1})
        adding_branch = self._run_body_worker(
            monkeypatch, AddingOperator(lambda state: {"x2": 2}), [loop_start]
        )
        meeting = RecordingOperator()
        frames = (
            [loop_start, *adding_branch]
            if loop_start_first
            else [*adding_branch, loop_start]
        )

        sent = self._run_body_worker(monkeypatch, meeting, frames)

        assert (meeting.loop_variables["x"], meeting.loop_variables["x2"]) == (1, 2)
        assert len(meeting.calls) == (2 if loop_start_first else 1)
        assert sent[-1].frame == adding_branch[-1].frame
        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "seen = x2\ni += 1", sent
        )
        assert executor.state["seen"] == 2
        assert saved == State({"i": 1, "x": 1, "seen": 2})

    def _run_dependee_worker(
        self, monkeypatch, executor, port_zero, port_one, errors=None
    ):
        """Run ``executor`` as the engine runs an operator whose input port 1
        depends on its port 0, on one worker with its real OutputManager: the
        frames ``port_zero`` arrive on port 0 while the worker has no output
        port; then the worker gets its output port and the partitioning to one
        downstream worker, and the frames ``port_one`` arrive on port 1. The
        worker registers each state and runs process_state on it, as the
        DataProcessor does. Return the state frames it sends in each phase.
        The messages of the errors the worker reports go to ``errors``;
        without that list, it must report none."""
        output_queue = InternalQueue()
        runtime = MainLoop("Worker:WF7-join-main-0", InternalQueue(), output_queue)

        def sent():
            frames = []
            while not output_queue.is_empty():
                payload = output_queue.get().payload
                if isinstance(payload, StateFrame):
                    frames.append(payload)
            return frames

        def deliver(channel, frames):
            for frame in frames:
                runtime.receive(
                    DataElement(tag=channel, payload=self._off_the_wire(frame))
                )

        try:
            runtime.context.executor_manager.executor = executor
            monkeypatch.setattr(runtime, "_check_and_process_control", lambda: None)
            monkeypatch.setattr(runtime, "_send_console_message", lambda msg: None)
            self._run_operator_on(runtime, executor, monkeypatch)
            port_ids = [PortIdentity(port, internal=False) for port in (0, 1)]
            channels = [
                self._register_input_port(runtime, Schema(), port_id, f"upstream-{i}")
                for i, port_id in enumerate(port_ids)
            ]
            deliver(channels[0], port_zero)
            first_phase = sent()
            runtime.context.output_manager.add_output_port(port_ids[0], Schema())
            runtime.context.output_manager.add_partitioning(
                PhysicalLink(
                    from_op_id=PhysicalOpIdentity(OperatorIdentity("join"), "main"),
                    from_port_id=port_ids[0],
                    to_op_id=PhysicalOpIdentity(OperatorIdentity("end"), "main"),
                    to_port_id=port_ids[0],
                ),
                set_one_of(
                    Partitioning,
                    OneToOnePartitioning(
                        batch_size=1,
                        channels=[
                            ChannelIdentity(
                                ActorVirtualIdentity("Worker:WF7-join-main-0"),
                                ActorVirtualIdentity("Worker:WF7-end-main-0"),
                                False,
                            )
                        ],
                    ),
                ),
            )
            deliver(channels[1], port_one)
            second_phase = sent()
            self._reported(runtime, errors)
            return first_phase, second_phase
        finally:
            runtime.stop()

    def test_a_loops_state_read_before_the_output_ports_is_processed_on_each_port(
        self, monkeypatch
    ):
        # The engine runs the ports another port depends on first, before the
        # worker has any output port, so what the worker sends then reaches
        # no one. Loop Start's state reaches both ports, twice each: copies
        # are told per port, so the worker processes it once on each port,
        # sends it on from port 1, and drops the further copies.
        executor = RecordingOperator()
        loop_start = StateFrame(State({"i": 0, "lr": 8}), 0, "loop")

        first_phase, second_phase = self._run_dependee_worker(
            monkeypatch, executor, [loop_start, loop_start], [loop_start, loop_start]
        )

        assert executor.calls == [(0, {"i": 0, "lr": 8}), (1, {"i": 0, "lr": 8})]
        assert first_phase == []
        assert [
            (frame.frame, frame.loop_counter, frame.loop_start_id)
            for frame in second_phase
        ] == [({"i": 0, "lr": 8}, 0, "loop")]

    def test_a_loop_variable_that_holds_nan_reads_on_an_operator_with_two_inputs(
        self, monkeypatch
    ):
        # Xiaozhen's case on #9366: Loop Start's Initialization sets score to
        # NaN and feeds both inputs of a two-input UDF, its model and its
        # tuples. The worker processes the loop's state once on each port and
        # registers it each time. Copies off the wire hold json's one NaN,
        # which never equals itself under ==, but the second copy repeats the
        # value, so the UDF reads score as NaN with no error, and the worker
        # sends the state on from port 1. (test_operator.py pins the rule for
        # NaNs of their own.)
        executor = RecordingOperator()
        loop_start = StateFrame(State({"i": 0, "score": float("nan")}), 0, "loop")

        _, second_phase = self._run_dependee_worker(
            monkeypatch, executor, [loop_start], [loop_start]
        )

        assert repr(executor.loop_variables["score"]) == "nan"
        assert [repr(frame.frame) for frame in second_phase] == [
            repr(State({"i": 0, "score": float("nan")}))
        ]

    def test_a_name_added_only_on_the_port_read_first_is_read_but_not_sent_on(
        self, monkeypatch
    ):
        # An operator on the branch into port 0 added half to the loop's
        # state; port 1 gets Loop Start's state only. The worker reads half,
        # which it registered on port 0, but what it sends on is the state
        # that arrived on port 1, without half.
        executor = RecordingOperator()
        loop_start = StateFrame(State({"i": 0, "lr": 8}), 0, "loop")
        added = StateFrame(State({"i": 0, "lr": 8, "half": 4}), 0, "loop")

        _, second_phase = self._run_dependee_worker(
            monkeypatch, executor, [loop_start, added], [loop_start]
        )

        assert executor.loop_variables["half"] == 4
        assert [frame.frame for frame in second_phase] == [{"i": 0, "lr": 8}]

    def test_what_process_state_adds_before_the_output_ports_is_not_held(
        self, monkeypatch
    ):
        # What the worker sends while it has no output port reaches no one,
        # so the names process_state adds to a loop's state then are not
        # held: on the next port, process_state may give them another value,
        # which goes on. Here process_state reports how often it ran, as one
        # that reports what the worker has seen so far would.
        class Counting(UDFOperatorV2):
            def __init__(self):
                super().__init__()
                self.runs = 0

            def process_state(self, state, port):
                self.runs += 1
                return State({"runs": self.runs})

            def process_tuple(self, tuple_, port):
                yield tuple_

        loop_start = StateFrame(State({"i": 0, "lr": 8}), 0, "loop")

        first_phase, second_phase = self._run_dependee_worker(
            monkeypatch, Counting(), [loop_start], [loop_start]
        )

        assert first_phase == []
        assert [frame.frame for frame in second_phase] == [{"i": 0, "lr": 8, "runs": 2}]

    def test_two_values_of_a_name_on_a_two_input_workers_two_ports_fail(
        self, monkeypatch
    ):
        # The branch into port 0 and the branch into port 1 give x two values:
        # they fail where they meet, naming x, and nothing goes on.
        executor = RecordingOperator()
        errors = []

        first_phase, second_phase = self._run_dependee_worker(
            monkeypatch,
            executor,
            [StateFrame(State({"i": 0, "x": 2}), 0, "loop")],
            [StateFrame(State({"i": 0, "x": 1}), 0, "loop")],
            errors,
        )

        assert errors == [self._conflict("x", 2, 1)]
        assert executor.calls == [(0, {"i": 0, "x": 2})]
        assert first_phase == [] and second_phase == []

    def test_loop_end_gets_loop_starts_state_past_a_two_input_operator(
        self, main_loop, monkeypatch
    ):
        # A two-input Python UDF whose port 1 depends on its port 0 sits in
        # the loop body, and Loop Start's state reaches both ports. The state
        # on port 1 goes on to Loop End, whose update reads Loop Start's lr
        # and which saves Loop Start's names for the next iteration, lr too.
        class TwoInputs(UDFOperatorV2):
            def process_tuple(self, tuple_, port):
                yield tuple_

        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0, "lr": 8})

        _, sent = self._run_dependee_worker(
            monkeypatch, TwoInputs(), [loop_start], [loop_start]
        )
        assert [frame.frame for frame in sent] == [loop_start.frame]
        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "i += 1", sent
        )

        assert executor.state["lr"] == 8
        assert saved == State({"i": 1, "lr": 8})

    def test_inner_loop_end_resets_its_output_once_for_the_enclosing_loops_states(
        self, main_loop, monkeypatch
    ):
        # A UDF in the outer body adds half = lr // 2 before the inner loop, so
        # two states of the outer loop reach the inner Loop End in one outer
        # iteration, the second also twice: the outer Loop Start's state and
        # the one with half. The inner Loop End resets its output on the first
        # only, so the rows of all of them stay in its output and reach the
        # outer Loop End, whose update moves half into lr: it saves lr = 4. A
        # reset on a later one would drop Loop Start's row, and with it the
        # list of the outer loop's names.
        main_loop.context.executor_manager.executor = _FalseLoopEnd()
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        output_manager = main_loop.context.output_manager
        stored, resets = [], []

        def reset():
            resets.append(True)
            stored.clear()

        monkeypatch.setattr(output_manager, "reset_output_storage", reset)
        monkeypatch.setattr(
            output_manager,
            "save_state_to_storage_if_needed",
            lambda state, depth, owner: stored.append(
                self._off_the_wire(StateFrame(state, depth, owner))
            ),
        )
        monkeypatch.setattr(output_manager, "emit_state", lambda *args: [])
        variables = {"i": 0, "lr": 8, "__loop_variables__": ["i", "lr"]}
        loop_start = StateFrame(State(variables), 1, "loop")
        added = StateFrame(State({**variables, "half": 4}), 1, "loop")

        for frame in (loop_start, added, added):
            main_loop._process_state_frame(frame)

        assert resets == [True]
        assert [
            (frame.frame, frame.loop_counter, frame.loop_start_id) for frame in stored
        ] == [
            (loop_start.frame, 0, "loop"),
            (added.frame, 0, "loop"),
            (added.frame, 0, "loop"),
        ]
        outer_end = MainLoop(
            "Worker:WF7-outer-end-main-0", InternalQueue(), InternalQueue()
        )
        try:
            executor, saved = self._loop_end_iteration(
                outer_end, monkeypatch, "lr = half\ni += 1", stored
            )
        finally:
            outer_end.stop()
        assert executor.state["lr"] == 4
        assert saved == State({"i": 1, "lr": 4})

    def test_stopping_example_reads_the_score_the_body_sends_for_two_iterations(
        self, monkeypatch
    ):
        # #9365's stopping loop, written with a name the body sends: Loop
        # Start sets K and prev, a body operator sends score when its input
        # ends, and Loop End's update reads it to stop once the score stops
        # improving. A delayed copy of Loop Start's state changes nothing.
        # Each iteration runs on a fresh worker and starts from what the one
        # before saved on the back-edge: the loop's variables, not the score.
        class StoppingLoopEnd(LoopEndOperator):
            def process_state(self, state, port):
                self.run_update(
                    "again = prev is None or score > prev\nprev = score\nK += 1",
                    state,
                )

            def condition(self):
                return self.eval_condition("again")

        variables = {"K": 2, "prev": None}
        for iteration, score in enumerate((0.5, 0.4)):
            runtime = MainLoop("dummy_worker_id", InternalQueue(), InternalQueue())
            try:
                executor = StoppingLoopEnd()
                runtime.context.executor_manager.executor = executor
                emitted, _, _ = self._capture_state_emit(runtime, monkeypatch)
                monkeypatch.setattr(
                    runtime, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
                )
                loop_start = self._issued_by_loop_start(monkeypatch, variables)
                runtime._process_state_frame(loop_start)
                # The body sends the score when its input ends, after its rows.
                runtime._process_state_frame(StateFrame(State({"score": score})))
                runtime._process_state_frame(loop_start)  # a delayed copy
                assert executor._loop_table is None
                runtime._consume_pending_loop_state(executor)

                assert executor.state["prev"] == score
                assert executor.state["K"] == iteration + 3
                assert executor.condition() is (iteration == 0)
                assert emitted == []  # own-block variables stop at LoopEnd
                if executor.condition():
                    runtime.context.loop_start_port_uris = {"loop": "vfs:///loop"}
                    events = []
                    self._patch_create_document(monkeypatch, events)
                    runtime._jump_to_loop_start(executor, self._stub_coordinator([]))
                    (saved,) = [
                        State.from_tuple(event[1])
                        for event in events
                        if event[0] == "replace_one"
                    ]
                    assert saved == {"K": 3, "prev": score, "again": True}
                    variables = saved
            finally:
                runtime.stop()

    def _loop_end_receives(self, main_loop, monkeypatch, executor, frames):
        """Hand ``frames`` to ``main_loop``, a Loop End running ``executor``,
        on its input port, as off the wire, and then end that port. Return
        the messages of the errors it reported, the pauses it entered, and
        what its EndChannel did: the loop table reads, the input port
        completions and whether it completed."""
        main_loop.context.executor_manager.executor = executor
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        monkeypatch.setattr(main_loop, "_send_console_message", lambda msg: None)
        pauses, reads = [], []
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: pauses.append(pause_type),
        )
        monkeypatch.setattr(
            main_loop,
            "_read_loop_input_table",
            lambda: reads.append(True) or Table([Tuple({"v": 1})]),
        )
        channel = self._register_input_port(
            main_loop, Schema(), PortIdentity(0, internal=False), "body"
        )
        for frame in frames:
            main_loop.receive(
                DataElement(tag=channel, payload=self._off_the_wire(frame))
            )
        port_completed_calls, _, completed = self._capture_end_channel_effects(
            main_loop, monkeypatch
        )
        main_loop._process_end_channel()
        errors = []
        self._reported(main_loop, errors)
        return SimpleNamespace(
            errors=errors,
            pauses=pauses,
            reads=reads,
            port_completed_calls=port_completed_calls,
            completed=completed,
        )

    @pytest.mark.parametrize("score_first", [False, True])
    def test_a_score_loop_start_also_sets_fails_at_loop_end_naming_it(
        self, main_loop, monkeypatch, score_first
    ):
        # #9365's loop as written: Loop Start sets score = 0, and a body
        # operator sends score = 3 when its input ends. Inside one iteration a
        # loop variable has one value, so Loop End fails on whichever of the
        # two states arrives second, naming score, and holds the region: no
        # loop table read, no update, no back-edge write, no port completion.
        loop_start = self._issued_by_loop_start(
            monkeypatch, {"i": 0, "prev": None, "score": 0}
        )
        score = StateFrame(State({"score": 3}))
        frames = [score, loop_start] if score_first else [loop_start, score]

        result = self._loop_end_receives(
            main_loop, monkeypatch, _FalseLoopEnd(), frames
        )

        assert result.errors == [
            self._conflict("score", 3, 0)
            if score_first
            else self._conflict("score", 0, 3)
        ]
        assert result.pauses == [PauseType.EXCEPTION_PAUSE]
        assert result.reads == []
        assert result.port_completed_calls == []
        assert result.completed == []

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param((1, 2), id="1-and-2"),
            pytest.param((False, 0), id="false-and-0"),
            pytest.param(([], {}), id="a-list-and-a-dict"),
        ],
    )
    @pytest.mark.parametrize("order", list(itertools.permutations(range(3))))
    def test_two_branches_that_add_one_name_with_two_values_fail_at_loop_end(
        self, main_loop, monkeypatch, order, values
    ):
        # The body splits after Loop Start, and each branch's UDF adds z, one
        # as 1 and one as 2; or one as False and one as 0, which Python's ==
        # takes for one value but JSON and a JVM operator keep apart; or one
        # as an empty list and one as an empty dict. The branches never meet
        # before Loop End, which fails, naming z, in every order, and holds
        # the region.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0})
        one, two = (
            self._run_body_worker(
                monkeypatch, AddingOperator(lambda state, z=z: {"z": z}), [loop_start]
            )[-1]
            for z in values
        )
        frames = [(loop_start, one, two)[n] for n in order]
        earlier, later = values if order.index(1) < order.index(2) else values[::-1]

        result = self._loop_end_receives(
            main_loop, monkeypatch, _FalseLoopEnd(), frames
        )

        assert result.errors == [self._conflict("z", earlier, later)]
        assert result.pauses == [PauseType.EXCEPTION_PAUSE]
        assert result.reads == []
        assert result.port_completed_calls == []
        assert result.completed == []

    @pytest.mark.parametrize("order", list(itertools.permutations(range(3))))
    def test_loopend_reads_the_names_two_branches_add_in_every_order(
        self, main_loop, monkeypatch, order
    ):
        # The body splits after Loop Start (x = 1): one branch's UDF adds
        # x2 = 2 and the other's y2 = 5. Loop End reads both, in every order,
        # and saves Loop Start's names and what the update binds, not the
        # names the branches added.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0, "x": 1})
        x_branch = self._run_body_worker(
            monkeypatch, AddingOperator(lambda state: {"x2": 2}), [loop_start]
        )
        y_branch = self._run_body_worker(
            monkeypatch, AddingOperator(lambda state: {"y2": 5}), [loop_start]
        )
        frames = [(loop_start, x_branch[-1], y_branch[-1])[n] for n in order]

        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "total = x + x2 + y2\ni += 1", frames
        )

        assert executor.state["total"] == 8
        assert saved == State({"i": 1, "x": 1, "total": 8})

    def test_a_chain_of_body_operators_adds_names_the_next_one_reads(
        self, main_loop, monkeypatch
    ):
        # A chain of two UDFs: the first adds a = x + 1, and the second reads
        # a in the state it gets and adds b = a * 2. Loop End gets one state
        # with every name, and its update is where a loop variable changes:
        # x = b.
        frames = [self._issued_by_loop_start(monkeypatch, {"i": 0, "x": 1})]
        for operator in (
            AddingOperator(lambda state: {"a": state["x"] + 1}),
            AddingOperator(lambda state: {"b": state["a"] * 2}),
        ):
            frames = self._run_body_worker(monkeypatch, operator, frames)

        assert [frame.frame for frame in frames] == [
            {"i": 0, "x": 1, "__loop_variables__": ["i", "x"], "a": 2, "b": 4}
        ]
        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "x = b\ni += 1", frames
        )
        assert saved == State({"i": 1, "x": 4})

    @pytest.mark.parametrize("first_udf", [True, False])
    def test_a_body_operator_that_changes_a_stopping_variable_fails_naming_it(
        self, monkeypatch, first_udf
    ):
        # Review of #9366, as written: Loop Start (err = 1.0, diverged =
        # False) -> a UDF that divides err by 10 -> a UDF with two workers that
        # sets diverged = err > 0.5 -> Loop End. The first UDF fails, naming
        # err, and sends nothing. Without it, each worker of the second fails,
        # naming diverged.
        loop_start = self._issued_by_loop_start(
            monkeypatch, {"err": 1.0, "diverged": False}
        )
        if first_udf:
            errors = []
            sent = self._run_body_worker(
                monkeypatch,
                StateChangingOperator(lambda s: s.update(err=s["err"] / 10)),
                [loop_start],
                errors,
            )
            assert errors == [self._change("err", 1.0, 0.1)]
            assert sent == []
        else:
            for _worker in range(2):
                errors = []
                sent = self._run_body_worker(
                    monkeypatch,
                    StateChangingOperator(lambda s: s.update(diverged=s["err"] > 0.5)),
                    [loop_start],
                    errors,
                )
                assert errors == [self._change("diverged", False, True)]
                assert sent == []

    def test_a_stopping_rule_reads_one_value_from_two_workers_every_iteration(
        self, monkeypatch
    ):
        # The same loop written with new names: a UDF adds next_err =
        # err / 10, a UDF with two workers adds diverged = next_err > 0.5, and
        # Loop End's update moves next_err into err (err = next_err; i += 1)
        # under the condition not diverged and i < 3. Both workers send the
        # same state: an operator after them processes it once, Loop End reads
        # diverged once, in either order, and the loop runs its 3 iterations.
        # The back-edge saves err, not next_err or diverged. Each iteration
        # runs on fresh workers, from what the one before saved.
        class StoppingLoopEnd(LoopEndOperator):
            def process_state(self, state, port):
                self.run_update("err = next_err\ni += 1", state)

            def condition(self):
                return self.eval_condition("not diverged and i < 3")

        variables, read, saves = {"i": 0, "err": 1.0}, [], []
        while len(read) < 5:
            frames = [self._issued_by_loop_start(monkeypatch, variables)]
            frames = self._run_body_worker(
                monkeypatch,
                AddingOperator(lambda state: {"next_err": state["err"] / 10}),
                frames,
            )
            workers = [
                self._run_body_worker(
                    monkeypatch,
                    AddingOperator(lambda state: {"diverged": state["next_err"] > 0.5}),
                    frames,
                )
                for _ in range(2)
            ]
            assert workers[0] == workers[1]
            after = RecordingOperator()
            self._run_body_worker(monkeypatch, after, [*workers[0], *workers[1]])
            assert len(after.calls) == 1
            runtime = MainLoop(
                "Worker:WF7-end-main-0", InternalQueue(), InternalQueue()
            )
            try:
                executor = StoppingLoopEnd()
                runtime.context.executor_manager.executor = executor
                self._capture_state_emit(runtime, monkeypatch)
                monkeypatch.setattr(
                    runtime, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
                )
                for frame in (*workers[len(read) % 2], *workers[1 - len(read) % 2]):
                    runtime._process_state_frame(frame)
                runtime._consume_pending_loop_state(executor)
                read.append((executor.state["err"], executor.state["diverged"]))
                if not executor.condition():
                    break
                runtime.context.loop_start_port_uris = {"loop": "vfs:///loop"}
                events = []
                self._patch_create_document(monkeypatch, events)
                runtime._jump_to_loop_start(executor, self._stub_coordinator([]))
                (variables,) = [
                    State.from_tuple(event[1])
                    for event in events
                    if event[0] == "replace_one"
                ]
                saves.append(variables)
            finally:
                runtime.stop()

        assert [diverged for _, diverged in read] == [False, False, False]
        assert [err for err, _ in read] == pytest.approx([0.1, 0.01, 0.001])
        assert saves[0] == pytest.approx({"i": 1, "err": 0.1})

    # ------------------------------------------------------------------ #
    # Loop End: what it saves for the next iteration
    #
    # A Loop Start's state lists its names under __loop_variables__. The
    # back-edge saves those names, with the values they ended with, and the
    # names the update binds when it runs; a name only the body sent lasts
    # its iteration.
    # ------------------------------------------------------------------ #

    @staticmethod
    def _issued_by_loop_start(monkeypatch, variables):
        """The state a Loop Start whose variables are ``variables`` sends, as
        its runtime sends it: what its produce_state_on_finish returns, which
        lists the names under __loop_variables__, stamped with its logical op
        id, "loop", at depth 0."""

        class StubLoopStart(LoopStartOperator):
            def process_table(self, table, port):
                yield

        runtime = MainLoop("Worker:WF7-loop-main-0", InternalQueue(), InternalQueue())
        try:
            executor = StubLoopStart()
            executor.state = State(variables)
            runtime.context.executor_manager.executor = executor
            sent = []
            monkeypatch.setattr(
                runtime.context.output_manager,
                "emit_state",
                lambda state, depth, owner: sent.append(
                    TestMainLoop._off_the_wire(StateFrame(state, depth, owner))
                )
                or [],
            )
            monkeypatch.setattr(
                runtime.context.output_manager,
                "save_state_to_storage_if_needed",
                lambda state, depth, owner: None,
            )
            monkeypatch.setattr(runtime, "_switch_context", lambda: None)
            runtime.context.state_processing_manager.current_output_state = (
                executor.produce_state_on_finish(0)
            )
            runtime.process_input_state()  # produce_state_on_finish output
            (frame,) = sent
            return frame
        finally:
            runtime.stop()

    def _loop_end_iteration(self, main_loop, monkeypatch, update, frames):
        """Run one iteration of a Loop End whose update is ``update`` and
        whose condition is True on ``main_loop``: hand it ``frames``, run the
        deferred consume and the back-edge write. Return the executor and the
        state written for the next iteration."""

        class _UpdatingLoopEnd(LoopEndOperator):
            def process_state(self, state, port):
                self.run_update(update, state)

            def condition(self):
                return True

        executor = _UpdatingLoopEnd()
        main_loop.context.executor_manager.executor = executor
        self._capture_state_emit(main_loop, monkeypatch)
        monkeypatch.setattr(
            main_loop,
            "_read_loop_input_table",
            lambda: Table([Tuple({"v": 1}), Tuple({"v": 2})]),
        )
        for frame in frames:
            main_loop._process_state_frame(frame)
        main_loop._consume_pending_loop_state(executor)
        main_loop.context.loop_start_port_uris = {"loop": "vfs:///loop"}
        events = []
        self._patch_create_document(monkeypatch, events)
        main_loop._jump_to_loop_start(executor, self._stub_coordinator([]))
        (saved,) = [
            State.from_tuple(event[1]) for event in events if event[0] == "replace_one"
        ]
        return executor, saved

    def test_loop_start_lists_its_names_and_stamps_its_state(self, monkeypatch):
        # Loop Start's runtime sends what produce_state_on_finish returns: the
        # loop's variables and the list of their names, at depth 0, stamped
        # with the Loop Start's logical op id.
        issued = self._issued_by_loop_start(monkeypatch, {"lr": 8, "i": 0})

        assert (issued.frame, issued.loop_counter, issued.loop_start_id) == (
            {"lr": 8, "i": 0, "__loop_variables__": ["i", "lr"]},
            0,
            "loop",
        )

    def test_loopend_saves_only_the_loop_variables_for_the_next_iteration(
        self, main_loop, monkeypatch
    ):
        # A body operator's publication (a state it sends from
        # produce_state_on_start/finish, with no Loop Start stamp) is the
        # body's value for this iteration: the update and the condition read
        # it, but the back-edge saves only the loop's own variables. Those are
        # the names Loop Start's state listed, with the values they ended with
        # (`best`, which the update raised to the publication's `top`), and the
        # names the update assigns (`last_flag`). Saving `flag`, `top` or
        # `note`, which only publications carried, would hand the next
        # iteration a value for a name the body publishes again.
        class FlagCountingLoopEnd(LoopEndOperator):
            def process_state(self, state, port):
                self.run_update(
                    "hits += flag\ni += 1\nlast_flag = flag\nbest = max(best, top)",
                    state,
                )

            def condition(self):
                return self.eval_condition("flag == 1 and best == 5")

        executor = FlagCountingLoopEnd()
        main_loop.context.executor_manager.executor = executor
        self._capture_state_emit(main_loop, monkeypatch)
        monkeypatch.setattr(
            main_loop, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
        )
        main_loop._process_state_frame(
            self._issued_by_loop_start(monkeypatch, {"i": 0, "hits": 0, "best": 0})
        )
        main_loop._process_state_frame(StateFrame(State({"flag": 1, "top": 5})))
        # A second body operator publishes a value of its own.
        main_loop._process_state_frame(StateFrame(State({"note": "late"})))
        main_loop._consume_pending_loop_state(executor)

        assert executor.state["hits"] == 1, "the update must read the publication"
        assert executor.condition() is True, "so must the condition"

        main_loop.context.loop_start_port_uris = {"loop": "vfs:///loop"}
        events = []
        self._patch_create_document(monkeypatch, events)
        main_loop._jump_to_loop_start(executor, self._stub_coordinator([]))

        saved = [
            State.from_tuple(event[1]) for event in events if event[0] == "replace_one"
        ]
        assert saved == [State({"i": 1, "hits": 1, "best": 5, "last_flag": 1})]

    @pytest.mark.parametrize(
        "update, variables, publications, saves",
        [
            pytest.param(
                "best = max(best, score)\ni += 1",
                {"i": 0},
                [[{"score": 5, "best": 7}], [{"score": 9}]],
                [{"i": 1, "best": 7}, {"i": 2, "best": 9}],
                id="best",
            ),
            pytest.param(
                "flag = globals().get('flag', 0)\nhits += flag\ni += 1",
                {"i": 0, "hits": 0},
                [[{"flag": 1}], []],
                [{"i": 1, "hits": 1, "flag": 1}, {"i": 2, "hits": 2, "flag": 1}],
                id="flag",
            ),
        ],
    )
    def test_loopend_saves_every_name_the_update_assigns(
        self, monkeypatch, update, variables, publications, saves
    ):
        # A name the update assigns is one of the loop's own variables, also
        # when only a body operator's publication carried it. The body
        # publishes `best` in the first iteration only, and the second
        # iteration's update reads the best score so far; `score`, which the
        # update only reads, lasts for its iteration. `flag` is saved in both
        # iterations, whether or not a publication carried it. Each iteration
        # runs on a fresh worker from what the one before saved.
        class UpdatingLoopEnd(LoopEndOperator):
            def process_state(self, state, port):
                self.run_update(update, state)

            def condition(self):
                return self.eval_condition("True")

        state = State(variables)
        for iteration, published in enumerate(publications):
            runtime = MainLoop("dummy_worker_id", InternalQueue(), InternalQueue())
            try:
                executor = UpdatingLoopEnd()
                runtime.context.executor_manager.executor = executor
                self._capture_state_emit(runtime, monkeypatch)
                monkeypatch.setattr(
                    runtime, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
                )
                runtime._process_state_frame(
                    self._issued_by_loop_start(monkeypatch, state)
                )
                for values in published:
                    runtime._process_state_frame(StateFrame(State(values)))
                runtime._consume_pending_loop_state(executor)
                runtime.context.loop_start_port_uris = {"loop": "vfs:///loop"}
                events = []
                self._patch_create_document(monkeypatch, events)
                runtime._jump_to_loop_start(executor, self._stub_coordinator([]))

                (state,) = [
                    State.from_tuple(event[1])
                    for event in events
                    if event[0] == "replace_one"
                ]
                assert state == saves[iteration]
            finally:
                runtime.stop()

    def test_loopend_does_not_save_a_name_the_body_added_to_loop_starts_state(
        self, main_loop, monkeypatch
    ):
        # A body operator's process_state adds tmp to Loop Start's state. The
        # update reads it, but tmp is not one of Loop Start's names, so it
        # lasts for its iteration.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0})
        added = StateFrame(State({**loop_start.frame, "tmp": 5}), 0, "loop")

        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "i += 1", [loop_start, added]
        )

        assert executor.state["tmp"] == 5
        assert saved == State({"i": 1})

    def test_loopend_saves_only_what_the_update_binds_without_loop_starts_list(
        self, main_loop, monkeypatch
    ):
        # Every body operator sends Loop Start's state on, so its list of
        # names reaches Loop End unless the state reaches only a port an
        # operator reads before it has output ports. Without the list, Loop
        # End reads the states it got and saves only the names the update
        # binds.
        frames = [StateFrame(State({"i": 0, "x": 2, "y": 1}), 0, "loop")]

        executor, saved = self._loop_end_iteration(
            main_loop, monkeypatch, "i += 1", frames
        )

        assert (executor.state["x"], executor.state["y"]) == (2, 1)
        assert saved == State({"i": 1})

    @pytest.mark.parametrize(
        "upstream", [{}, {"threshold": 10}], ids=["initialized", "sent-from-upstream"]
    )
    def test_a_loop_keeps_loop_starts_variables_when_a_body_operator_returns_none(
        self, monkeypatch, upstream
    ):
        # One body operator adds next_best = best + step, and the next one's
        # process_state returns None. The loop's state still goes on to Loop
        # End, whose update moves next_best into best, and which saves Loop
        # Start's names: best grows by step in every iteration, and a value an
        # operator outside the loop sent into Loop Start in the first
        # iteration (threshold) stays. Each iteration runs on fresh workers,
        # and Loop Start's state holds its initialization and what the
        # iteration before saved; Loop End's condition is i < 3.
        class ReturnsNone(UDFOperatorV2):
            def process_state(self, state, port):
                return None

            def process_tuple(self, tuple_, port):
                yield tuple_

        initialization = {"i": 0, "best": 0, "step": 5}
        saved, iterations = State(upstream), []
        for _ in range(5):
            loop_start = self._issued_by_loop_start(
                monkeypatch, {**initialization, **saved}
            )
            raised = self._run_body_worker(
                monkeypatch,
                AddingOperator(
                    lambda state: {"next_best": state["best"] + state["step"]}
                ),
                [loop_start],
            )
            passed = self._run_body_worker(monkeypatch, ReturnsNone(), raised)
            loop_end = MainLoop(
                "Worker:WF7-end-main-0", InternalQueue(), InternalQueue()
            )
            try:
                executor, saved = self._loop_end_iteration(
                    loop_end, monkeypatch, "best = next_best\ni += 1", passed
                )
            finally:
                loop_end.stop()
            iterations.append((executor.state["best"], executor.state.get("threshold")))
            if not executor.state["i"] < 3:
                break

        threshold = upstream.get("threshold")
        assert iterations == [(5, threshold), (10, threshold), (15, threshold)]
        assert "next_best" not in saved

    @pytest.mark.parametrize(
        "update, saves",
        [
            pytest.param(
                'total = sum(score for score in table["v"])\ni += 1',
                {"i": 1, "total": 3},
                id="generator",
            ),
            pytest.param(
                "score = score * 2\ni += 1", {"i": 1, "score": 10}, id="top-level"
            ),
        ],
    )
    def test_loopend_saves_a_body_value_only_when_the_update_binds_it(
        self, main_loop, monkeypatch, update, saves
    ):
        # Reviewer feedback on #9366 (#discussion_r4520689430): the body
        # publishes score. An update that reads it in a generator expression
        # binds the generator's own score, not the loop's, so score lasts for
        # its iteration; an update that binds score at top level makes it a
        # loop variable.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0})
        published = StateFrame(State({"score": 5}))

        _, saved = self._loop_end_iteration(
            main_loop, monkeypatch, update, [loop_start, published]
        )

        assert saved == State(saves)

    def test_an_update_that_binds_a_name_the_body_sends_fails_the_next_iteration(
        self, main_loop, monkeypatch
    ):
        # The body sends score, and the update binds it at top level
        # (score = score * 2), which makes score a loop variable: the
        # back-edge saves it, and the next iteration's Loop Start state
        # carries it. The body's score in that iteration is then a second
        # value, so Loop End fails, naming score, and holds the region. An
        # update keeps a body value under a name the body does not send
        # instead (prev = score).
        _, saved = self._loop_end_iteration(
            main_loop,
            monkeypatch,
            "score = score * 2\ni += 1",
            [
                self._issued_by_loop_start(monkeypatch, {"i": 0}),
                StateFrame(State({"score": 5})),
            ],
        )
        assert saved == State({"i": 1, "score": 10})

        next_end = MainLoop("Worker:WF7-end-main-0", InternalQueue(), InternalQueue())
        try:
            result = self._loop_end_receives(
                next_end,
                monkeypatch,
                _FalseLoopEnd(),
                [
                    self._issued_by_loop_start(monkeypatch, saved),
                    StateFrame(State({"score": 6})),
                ],
            )
        finally:
            next_end.stop()

        assert result.errors == [self._conflict("score", 10, 6)]
        assert result.pauses == [PauseType.EXCEPTION_PAUSE]
        assert result.reads == []
        assert result.completed == []

    def test_loopend_back_edge_leaves_out_what_the_update_imports_and_defines(
        self, main_loop, monkeypatch
    ):
        # Reviewer feedback on #9366 (#discussion_r4520689432): an update that
        # imports a module and defines a function and a class uses them, but
        # none is a loop variable, so the next iteration's state carries the
        # values only and writes as usual.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0})
        update = (
            "import math\n"
            "from math import floor\n"
            "def double(v):\n"
            "    return 2 * v\n"
            "class Box:\n"
            "    pass\n"
            "i = double(i) + 1\n"
            "root = floor(math.sqrt(4))"
        )

        _, saved = self._loop_end_iteration(
            main_loop, monkeypatch, update, [loop_start]
        )

        assert saved == State({"i": 1, "root": 2})

    @pytest.mark.parametrize(
        "update",
        [
            pytest.param("best: int = 3\ni += 1", id="annotation"),
            pytest.param('"""Keep the best."""\nbest = 3\ni += 1', id="docstring"),
        ],
    )
    def test_loopend_back_edge_leaves_out_the_names_python_binds_itself(
        self, main_loop, monkeypatch, update
    ):
        # An annotated assignment in the update makes Python bind
        # __annotations__, a dict of classes, and a docstring binds __doc__.
        # Neither is a loop variable, so the next iteration's state carries the
        # values only and writes as usual.
        loop_start = self._issued_by_loop_start(monkeypatch, {"i": 0})

        _, saved = self._loop_end_iteration(
            main_loop, monkeypatch, update, [loop_start]
        )

        assert saved == State({"i": 1, "best": 3})

    def test_loopend_forgets_an_iteration_once_its_back_edge_is_written(
        self, main_loop, monkeypatch
    ):
        # Reviewer feedback on #9366 (#discussion_r4520689439): a Loop End
        # worker that runs another iteration starts it from nothing. In the
        # first iteration a body operator publishes score and tmp. In the
        # second it publishes another score, which does not conflict with the
        # first iteration's, and the update no longer sees tmp. Once that
        # iteration's back-edge is written, its unstamped publication no
        # longer counts either. A third whose own state arrives with its stamp
        # lost fails, instead of passing on a stamp an earlier iteration left.
        update = "i += 1\nseen = globals().get('tmp')"
        first = self._issued_by_loop_start(monkeypatch, {"i": 0})
        _, saved = self._loop_end_iteration(
            main_loop,
            monkeypatch,
            update,
            [first, StateFrame(State({"score": 4, "tmp": 5}))],
        )
        assert saved == State({"i": 1, "seen": 5})

        second = self._issued_by_loop_start(monkeypatch, {"i": 1})
        _, saved = self._loop_end_iteration(
            main_loop,
            monkeypatch,
            update,
            [second, StateFrame(State({"score": 7}))],
        )
        assert saved == State({"i": 2, "seen": None})
        main_loop._check_loop_state_arrived()  # must not raise

        main_loop._process_state_frame(StateFrame(State({"i": 2})))
        with pytest.raises(RuntimeError, match="loop envelope was lost upstream"):
            main_loop._check_loop_state_arrived()

    # ------------------------------------------------------------------ #
    # _jump_to_loop_start
    #
    # Reviewer feedback (#discussion_r3285892249) flagged the loop-back
    # path as the most fragile loop-runtime code. The id a LoopStart
    # stamps is now computed inline in process_input_state via the
    # canonical `get_logical_op_id` (pinned by that helper's own suite),
    # and the loop-back write address is not computed worker-side at all:
    # it is setup config (InitializeExecutorRequest.loopStartPortUris --
    # see the proto comment for the full story).
    # ------------------------------------------------------------------ #

    @staticmethod
    def _stub_coordinator(record):
        """A coordinator_interface stand-in that records every
        jump_to_operator_region call into ``record``."""

        class _Coordinator:
            def jump_to_operator_region(self, request):
                record.append(request)

        return _Coordinator()

    @staticmethod
    def _patch_create_document(monkeypatch, write_log):
        class _Doc:
            def replace_one(self, item):
                write_log.append(("replace_one", item))

        def _create(uri, schema):
            write_log.append(("create_document", uri, schema))
            return _Doc()

        monkeypatch.setattr(
            "core.runnables.main_loop.DocumentFactory.create_document",
            _create,
        )

    @pytest.mark.timeout(2)
    def test_complete_flushes_prints_from_the_user_condition(
        self, main_loop, monkeypatch
    ):
        # The worker must flush prints captured during the condition before shutting down.
        # Mirrors LoopEndOpDesc.generatePythonCode: the user's text goes
        # through eval_condition, i.e. eval() against a bare namespace dict --
        # NOT a method of a module-level class -- so the print executes in a
        # frame whose globals have no __name__. The capture must survive that
        # (replace_print looks the module name up with .get); a plain method
        # here would pass even with a capture that crashes on the generated
        # path.
        class _PrintingLoopEnd(LoopEndOperator):
            def condition(self):
                return self.eval_condition("print('hello from condition') or False")

        executor = _PrintingLoopEnd()
        # eval_condition short-circuits to False before a consume; run a
        # minimal successful update first so the user expression actually
        # evaluates (this is the state a real matching consume leaves behind).
        executor.attach_loop_table(Table([Tuple({"v": 1})]))
        executor.run_update("pass", State())
        main_loop.context.executor_manager.executor = executor

        console_msgs = []
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(main_loop.data_processor, "stop", lambda: None)
        monkeypatch.setattr(
            main_loop.context.state_manager, "transit_to", lambda state: None
        )
        monkeypatch.setattr(main_loop.context, "close", lambda: None)

        class _Coordinator:
            def worker_execution_completed(self, request):
                pass

        monkeypatch.setattr(
            main_loop._async_rpc_client, "coordinator_stub", lambda: _Coordinator()
        )

        main_loop._finish_loop_iteration(executor)
        main_loop.complete()

        printed = [m for m in console_msgs if "hello from condition" in m.title]
        assert printed, (
            "a print() in the user's condition must reach the console before "
            f"the worker completes; sent: {[m.title for m in console_msgs]}"
        )

    def test_deferred_consume_captures_user_prints(self, main_loop, monkeypatch):
        # The `update` runs on the main loop thread, outside
        # DataProcessor._executor_session, so its print capture has to be
        # applied explicitly here -- otherwise a print() in the user's update
        # goes to the worker's stdout and never reaches the console.
        #
        # Mirrors LoopEndOpDesc.generatePythonCode: the user's text goes
        # through run_update, i.e. exec() against a bare namespace dict, so
        # the print executes in a frame whose globals have no __name__ and the
        # capture must survive that (replace_print looks the module name up
        # with .get). A plain print() in an overridden method here would pass
        # even with a capture that crashes on the generated path.
        class _PrintingLoopEnd(LoopEndOperator):
            def condition(self):
                return self.eval_condition("False")

            def process_state(self, state, port):
                self.run_update("print('hello from update')\ni += 1", state)
                return None

        executor = _PrintingLoopEnd()
        main_loop.context.executor_manager.executor = executor
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        main_loop._process_state_frame(
            StateFrame(State({"i": 1}), loop_start_id="loop")
        )
        monkeypatch.setattr(
            main_loop, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
        )

        main_loop._consume_pending_loop_state(executor)

        printed = [
            msg
            for msg in main_loop.context.console_message_manager.get_messages(
                force_flush=True
            )
            if "hello from update" in msg.title
        ]
        assert printed, "the user's print must be captured as a console message"
        assert printed[0].msg_type == ConsoleMessageType.PRINT

    def test_read_loop_input_table_opens_the_result_uri_of_the_configured_base(
        self, main_loop, monkeypatch
    ):
        # The other half of the base-URI split (the jump test pins the state
        # URI): the loop's input table is read from result_uri(base) of the
        # SAME configured base, through DocumentFactory.open_document.
        main_loop._loop_start_id = "outer-loop"
        main_loop.context.loop_start_port_uris = {"outer-loop": "vfs:///wf/port/outer"}

        opened = []
        rows = [Tuple({"v": 1}), Tuple({"v": 2})]
        schema = Schema(raw_schema={"v": "LONG"})
        casts = []
        for tup in rows:
            monkeypatch.setattr(
                tup,
                "cast_to_schema",
                lambda s, _t=tup: casts.append((_t, s)),
                raising=True,
            )

        class _Doc:
            def get(self):
                return iter(rows)

        monkeypatch.setattr(
            "core.runnables.main_loop.DocumentFactory.open_document",
            lambda uri: (opened.append(uri) or (_Doc(), schema)),
        )

        table = main_loop._read_loop_input_table()

        assert opened == [VFSURIFactory.result_uri("vfs:///wf/port/outer")]
        assert isinstance(table, Table)
        assert list(table.as_tuples()) == rows
        # Every tuple is normalized to the doc's schema, exactly like the
        # input-port reader that streams this same doc.
        assert casts == [(tup, schema) for tup in rows]

    def test_read_loop_input_table_raises_when_uri_not_configured(
        self, main_loop, monkeypatch
    ):
        # Same fail-loud contract as the back-edge write: a LoopEnd whose
        # captured id has no setup-config entry must raise rather than read
        # from a guessed location.
        main_loop._loop_start_id = "outer-loop"
        main_loop.context.loop_start_port_uris = {}
        opened = []
        monkeypatch.setattr(
            "core.runnables.main_loop.DocumentFactory.open_document",
            lambda uri: (opened.append(uri) or (None, None)),
        )

        with pytest.raises(RuntimeError, match="no loop bookkeeping URI"):
            main_loop._read_loop_input_table()

        assert opened == [], "must fail before touching storage"

    @pytest.mark.timeout(2)
    def test_end_channel_holds_the_region_when_the_deferred_consume_fails(
        self, main_loop, monkeypatch
    ):
        # The deferred consume runs the table read and the user's `update`.
        # Both can fail, and the failure must hold the region: complete() is
        # the tail of _process_end_channel, so reporting the error there would
        # arrive after port_completed had already been sent for every port and
        # would read as a false success (region completion is port-based).
        class _BoomLoopEnd(LoopEndOperator):
            def condition(self):
                return False

            def process_state(self, state, port):
                raise ValueError("name 'i' is not defined")

        executor = _BoomLoopEnd()
        main_loop.context.executor_manager.executor = executor
        monkeypatch.setattr(main_loop, "_check_and_process_control", lambda: None)
        main_loop._process_state_frame(
            StateFrame(State({"i": 1}), loop_start_id="loop")
        )
        monkeypatch.setattr(
            main_loop, "_read_loop_input_table", lambda: Table([Tuple({"v": 1})])
        )

        completed = []
        port_completed_calls = []
        console_msgs = []
        monkeypatch.setattr(main_loop, "process_input_state", lambda *a, **k: None)
        monkeypatch.setattr(main_loop, "process_input_tuple", lambda: None)
        monkeypatch.setattr(main_loop, "complete", lambda: completed.append(True))
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: None,
        )

        class _Coordinator:
            def port_completed(self, request):
                port_completed_calls.append(request)

        monkeypatch.setattr(
            main_loop._async_rpc_client, "coordinator_stub", lambda: _Coordinator()
        )

        main_loop._process_end_channel()

        assert main_loop.context.exception_manager.has_exception()
        error_msgs = [m for m in console_msgs if m.msg_type == ConsoleMessageType.ERROR]
        assert len(error_msgs) == 1
        assert "name 'i' is not defined" in error_msgs[0].title
        assert port_completed_calls == [], "no port may be reported complete"
        assert completed == [], "the worker must not complete"

    def test_jump_to_loop_start_persists_checkpoint_before_requesting_jump(
        self, main_loop, monkeypatch
    ):
        # One shared event log for the jump RPC and the storage calls, so
        # the cross-channel ordering is pinned along with each contract.
        main_loop._loop_start_id = "outer-loop"
        # The bookkeeping BASE URI is setup-injected config keyed by the
        # captured id; the write address is derived from it (state_uri).
        main_loop.context.loop_start_port_uris = {"outer-loop": "vfs:///wf/port/outer"}

        events = []
        self._patch_create_document(monkeypatch, events)

        class _Coordinator:
            def jump_to_operator_region(self, request):
                events.append(("jump", request))

        class _Executor(LoopEndOperator):
            def condition(self):
                return True

        # A Loop End whose update set i = 7.
        executor = _Executor()
        executor.attach_loop_table(Table([Tuple({"v": 1})]))
        executor.run_update("i = 7", State())

        main_loop._jump_to_loop_start(executor, _Coordinator())

        uri = VFSURIFactory.loop_checkpoint_uri("vfs:///wf/port/outer", "outer-loop")
        assert events[:2] == [
            ("create_document", uri, State.SCHEMA),
            ("replace_one", State({"i": 7}).to_tuple(0)),
        ]
        assert len(events) == 3
        assert events[2][0] == "jump"
        assert events[2][1].target_operator_id.id == "outer-loop"

    def test_jump_to_loop_start_raises_when_uri_not_configured(
        self, main_loop, monkeypatch
    ):
        # A LoopEnd whose captured id has no entry in the setup-injected
        # config (misconfigured plan, or the scheduler failed to resolve
        # the LoopStart's input port) must fail loudly BEFORE the jump
        # RPC and before any storage write -- rewinding the schedule
        # without a back-edge write would hang the loop.
        main_loop._loop_start_id = "outer"
        main_loop.context.loop_start_port_uris = {}

        rpc_calls = []
        write_log = []
        self._patch_create_document(monkeypatch, write_log)

        class _Executor:
            state = State({"i": 7})

        with pytest.raises(RuntimeError, match="no loop bookkeeping URI"):
            main_loop._jump_to_loop_start(
                _Executor(), self._stub_coordinator(rpc_calls)
            )

        assert rpc_calls == [], "must fail before the jump RPC"
        assert write_log == [], "must fail before touching storage"

    @pytest.mark.timeout(10)
    def test_two_main_loops_load_distinct_operator_classes(self):
        """
        Two worker Contexts created in the same process with DIFFERENT operator
        classes must each load exactly the class they were given.

        Regression test for executor-module contamination (#4705): executor
        modules were once named ``udf-v<per-instance-counter>``, so every
        loop's first executor was ``udf-v1`` in the process-wide
        ``sys.modules``. A loop whose worker never completes never closes its
        temp fs, so its ``udf-v1.py`` lingered on ``sys.path`` and the next
        loop re-resolved ``udf-v1`` to that older file, silently running the
        wrong operator. This test uses NO monkeypatch of
        ``gen_module_file_name`` -- module names must be process-globally
        unique on their own.

        The module-naming collision lives entirely in ``ExecutorManager``, which
        each ``MainLoop`` owns via its ``Context``. We construct ``Context``
        directly (rather than ``MainLoop``) so the regression is exercised
        without spawning the per-loop ``DataProcessor`` daemon thread that a
        full ``MainLoop`` would leave running for the rest of the test session.
        """
        echo_code = "from pytexera import *\n" + inspect.getsource(EchoOperator)
        count_code = "from pytexera import *\n" + inspect.getsource(CountBatchOperator)

        first = Context("worker-first", InternalQueue())
        second = Context("worker-second", InternalQueue())
        try:
            # The first loop loads EchoOperator and is intentionally left "unfinished"
            # until after the second loop is initialized: its temp fs is not closed yet,
            # so its udf module and sys.path entry linger exactly as a crashed /
            # never-completed worker's would.
            first.executor_manager.initialize_executor(
                echo_code, is_source=False, language="python"
            )
            first_cls = type(first.executor_manager.executor).__name__
            first_module = first.executor_manager.operator_module_name
            assert first_cls == "EchoOperator"

            # The second loop asks for a DIFFERENT class. It must get that
            # class, not the first loop's EchoOperator via a udf module-name
            # collision in the shared sys.modules / sys.path.
            second.executor_manager.initialize_executor(
                count_code, is_source=False, language="python"
            )
            second_cls = type(second.executor_manager.executor).__name__
            second_module = second.executor_manager.operator_module_name
            assert second_cls == "CountBatchOperator"

            # The module names themselves must be process-globally unique -- a
            # per-instance counter would name both loops' first executor
            # "udf-v1" and reintroduce the sys.modules collision. Asserting the
            # names differ ties the guard directly to the root cause, not just
            # the (downstream) loaded class.
            assert first_module != second_module, (
                "executor module names must be process-globally unique; "
                f"both loops used {first_module!r}"
            )
        finally:
            first.executor_manager.close()
            second.executor_manager.close()

    # ------------------------------------------------------------------ #
    # Loop checkpoint on a continuation
    #
    # After a Loop End requests a jump, the coordinator initializes the
    # matching Loop Start and Loop End as a loop continuation
    # (InitializeExecutorRequest.isLoopContinuation). The Loop Start then
    # takes its variables from the checkpoint the Loop End wrote before the
    # jump, and the Loop End clears that checkpoint when its condition ends
    # the loop.
    # ------------------------------------------------------------------ #

    @staticmethod
    def _patch_open_document(monkeypatch, checkpoint, log):
        """Patch DocumentFactory.open_document at the symbol imported into
        main_loop. Each call appends ``("open", uri)`` to ``log``, then raises
        ``checkpoint`` if it is an exception, or returns a document whose
        get() yields the rows in ``checkpoint`` and whose clear() appends
        ``("clear",)``."""

        class _Doc:
            def get(self):
                return iter(checkpoint)

            def clear(self):
                log.append(("clear",))

        def _open(uri):
            log.append(("open", uri))
            if isinstance(checkpoint, Exception):
                raise checkpoint
            return _Doc(), State.SCHEMA

        monkeypatch.setattr(
            "core.runnables.main_loop.DocumentFactory.open_document", _open
        )

    def _give_one_finished_port(self, main_loop, mock_raw_schema):
        """One input port whose channel has finished, and one output port, so
        that _process_end_channel goes on to port completion and complete()."""
        schema = Schema(raw_schema=mock_raw_schema)
        port = PortIdentity(0, internal=False)
        channel = self._register_input_port(main_loop, schema, port, "sender-0")
        main_loop.context.input_manager.complete_current_port(channel)
        main_loop.context.current_input_channel_id = channel
        main_loop.context.output_manager.add_output_port(port, schema)
        return port

    @staticmethod
    def _continued_loop_start(main_loop, initialization):
        """Make the worker the Loop Start "loop-start" on a continuation, after
        its open() ran ``initialization``, and return the executor."""

        class _LoopStart(LoopStartOperator):
            def process_table(self, table, port):
                yield

        executor = _LoopStart()
        executor.run_initialization(initialization)
        main_loop.context.executor_manager.executor = executor
        main_loop.context.is_loop_continuation = True
        # get_logical_op_id parses the canonical worker actor name.
        main_loop.context.worker_id = "Worker:WF7-loop-start-main-0"
        main_loop.context.loop_start_port_uris = {"loop-start": "vfs:///wf/port/start"}
        return executor

    @pytest.mark.timeout(2)
    def test_loopstart_continuation_restores_its_checkpoint_before_emitting(
        self, main_loop, monkeypatch, mock_raw_schema
    ):
        # A Loop Start captures no jump target, so it finds the checkpoint by
        # its own logical id. The checkpoint's variables must be in place when
        # process_input_state hands them to the loop body, and the worker then
        # completes as usual.
        executor = self._continued_loop_start(main_loop, "i = 0")
        port = self._give_one_finished_port(main_loop, mock_raw_schema)
        checkpoint = State({"i": 1, "total": 5})
        storage = []
        self._patch_open_document(monkeypatch, [checkpoint.to_tuple(0)], storage)
        ports, _, completed = self._capture_end_channel_effects(main_loop, monkeypatch)
        emitted = []
        monkeypatch.setattr(
            main_loop,
            "process_input_state",
            lambda *args, **kwargs: emitted.append(State(executor.state)),
        )

        main_loop._process_end_channel()

        uri = VFSURIFactory.loop_checkpoint_uri("vfs:///wf/port/start", "loop-start")
        assert storage == [("open", uri)]
        assert emitted == [checkpoint]
        assert ports == [
            PortCompletedRequest(port_id=port, input=True),
            PortCompletedRequest(port_id=port, input=False),
        ]
        assert completed == [True]

    @pytest.mark.timeout(2)
    def test_loopstart_continuation_does_not_bring_back_a_deleted_name(
        self, main_loop, monkeypatch, mock_raw_schema
    ):
        # Opening this worker re-ran Initialization `x = 1; i = 0`, but the
        # previous Update ran `i += 1; del x`, so the checkpoint holds only i.
        # The checkpoint replaces the variables; merging it into them would
        # bring x back.
        executor = self._continued_loop_start(main_loop, "x = 1\ni = 0")
        self._give_one_finished_port(main_loop, mock_raw_schema)
        self._patch_open_document(monkeypatch, [State({"i": 1}).to_tuple(0)], [])
        self._capture_end_channel_effects(main_loop, monkeypatch)
        emitted = []
        monkeypatch.setattr(
            main_loop,
            "process_input_state",
            lambda *args, **kwargs: emitted.append(State(executor.state)),
        )

        main_loop._process_end_channel()

        assert emitted == [State({"i": 1})]

    @pytest.mark.timeout(2)
    def test_loopstart_continuation_keeps_what_initialization_defines(
        self, main_loop, monkeypatch, mock_raw_schema
    ):
        # Opening this worker re-ran Initialization, which imports a module and
        # defines a function and a class for the output expression. None of
        # them is a loop variable, so the checkpoint never holds them: they
        # stay while the checkpoint replaces the variables, and the name the
        # previous Update deleted stays deleted.
        executor = self._continued_loop_start(
            main_loop,
            "import math\n"
            "def pick(at):\n"
            "    return at\n"
            "class Box:\n"
            "    pass\n"
            "x = 1\n"
            "i = 0",
        )
        self._give_one_finished_port(main_loop, mock_raw_schema)
        self._patch_open_document(monkeypatch, [State({"i": 1}).to_tuple(0)], [])
        self._capture_end_channel_effects(main_loop, monkeypatch)
        emitted = []
        monkeypatch.setattr(
            main_loop,
            "process_input_state",
            lambda *args, **kwargs: emitted.append(State(executor.state)),
        )

        main_loop._process_end_channel()

        (state,) = emitted
        assert sorted(state) == ["Box", "i", "math", "pick"]
        assert state["i"] == 1
        assert executor.eval_output("pick(i) + math.floor(2.5)", None) == 3
        assert executor.produce_state_on_finish(0) == State(
            {"i": 1, "__loop_variables__": ["i"]}
        )

    @pytest.mark.timeout(2)
    @pytest.mark.parametrize(
        "checkpoint, error",
        [
            (OSError("no checkpoint table"), "OSError"),
            (0, "ValueError"),
            (2, "ValueError"),
        ],
        ids=["read-raises", "no-row", "two-rows"],
    )
    def test_loopstart_continuation_pauses_when_its_checkpoint_cannot_be_read(
        self, main_loop, monkeypatch, mock_raw_schema, checkpoint, error
    ):
        # A continuation takes its variables only from a checkpoint of exactly
        # one row. Otherwise the Loop Start reports the error and pauses before
        # it emits any variables or reports a port complete, so the region is
        # held instead of finishing (region completion is port-based).
        executor = self._continued_loop_start(main_loop, "i = 0")
        self._give_one_finished_port(main_loop, mock_raw_schema)
        if not isinstance(checkpoint, Exception):
            checkpoint = [State({"i": 1}).to_tuple(0)] * checkpoint
        self._patch_open_document(monkeypatch, checkpoint, [])
        ports, closed, completed = self._capture_end_channel_effects(
            main_loop, monkeypatch
        )
        emitted = []
        monkeypatch.setattr(
            main_loop, "process_input_state", lambda *a, **k: emitted.append(True)
        )
        console_msgs = []
        pauses = []
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: pauses.append(pause_type),
        )

        main_loop._process_end_channel()

        assert pauses == [PauseType.EXCEPTION_PAUSE]
        error_msgs = [m for m in console_msgs if m.msg_type == ConsoleMessageType.ERROR]
        assert len(error_msgs) == 1
        assert error in error_msgs[0].title
        assert emitted == [], "the Loop Start must not emit its variables"
        assert (ports, closed, completed) == ([], [], [])
        assert executor.state == State({"i": 0})

    def _end_the_loop_at_end_channel(self, main_loop, monkeypatch, mock_raw_schema):
        """Finish the only input port of the Loop End of loop "loop-start",
        whose condition is false, and return its storage and coordinator calls
        in order."""
        main_loop.context.executor_manager.executor = _FalseLoopEnd()
        main_loop._loop_start_id = "loop-start"
        main_loop.context.loop_start_port_uris = {"loop-start": "vfs:///wf/port/start"}
        self._give_one_finished_port(main_loop, mock_raw_schema)
        calls = []
        self._patch_create_document(monkeypatch, calls)
        self._patch_open_document(monkeypatch, [], calls)
        _, _, completed = self._capture_end_channel_effects(main_loop, monkeypatch)

        class _Coordinator:
            def port_completed(self, request):
                calls.append(("port_completed", request.input))

            def jump_to_operator_region(self, request):
                calls.append(("jump", request.target_operator_id.id))

        monkeypatch.setattr(
            main_loop._async_rpc_client, "coordinator_stub", lambda: _Coordinator()
        )

        main_loop._process_end_channel()

        assert completed == [True]
        return calls

    @pytest.mark.timeout(2)
    def test_loopend_clears_its_checkpoint_when_a_continuation_ends_the_loop(
        self, main_loop, monkeypatch, mock_raw_schema
    ):
        # An earlier jump wrote the checkpoint. When the condition is false on
        # a continuation, the Loop End drops it before any port completes,
        # since a completion can start another region.
        main_loop.context.is_loop_continuation = True

        calls = self._end_the_loop_at_end_channel(
            main_loop, monkeypatch, mock_raw_schema
        )

        uri = VFSURIFactory.loop_checkpoint_uri("vfs:///wf/port/start", "loop-start")
        assert calls == [
            ("open", uri),
            ("clear",),
            ("port_completed", True),
            ("port_completed", False),
        ]

    @pytest.mark.timeout(2)
    def test_loopend_leaves_the_checkpoint_alone_when_its_first_iteration_ends(
        self, main_loop, monkeypatch, mock_raw_schema
    ):
        # A loop whose condition is false on its first iteration never jumped,
        # so no checkpoint exists: the Loop End neither writes, opens nor
        # clears one.
        calls = self._end_the_loop_at_end_channel(
            main_loop, monkeypatch, mock_raw_schema
        )

        assert calls == [("port_completed", True), ("port_completed", False)]

    # ------------------------------------------------------------------ #
    # Deferred loop consume: the "nothing was stashed" shape
    # ------------------------------------------------------------------ #

    @pytest.mark.timeout(5)
    def test_deferred_consume_is_a_noop_when_no_state_was_stashed(
        self, main_loop, monkeypatch
    ):
        # A Loop End may legally reach EndChannel having never taken a matching
        # loop state -- LoopEndOperator.eval_condition's `_loop_table is None`
        # guard makes that a supported shape (the loop simply does not iterate),
        # and _check_loop_state_arrived deliberately does not treat it as an
        # error. The deferred consume must therefore return without doing any
        # loop work: reading the Loop Start's input-port materialization for a
        # loop that never ran would touch storage for no reason.
        executor = _FalseLoopEnd()
        main_loop.context.executor_manager.executor = executor

        reads = []
        loop_table = Table([Tuple({"v": 1})])

        def _read():
            reads.append(True)
            return loop_table

        monkeypatch.setattr(main_loop, "_read_loop_input_table", _read)
        consumed = []
        monkeypatch.setattr(
            executor, "process_state", lambda st, port: consumed.append((st, port))
        )

        main_loop._consume_pending_loop_state(executor)

        assert reads == [], "no stashed state means no storage read"
        assert consumed == [], "the operator's update must not run"
        assert executor._attached_table is None, "no table may be attached"

    @pytest.mark.timeout(5)
    def test_loopstart_stamps_its_own_logical_op_id_on_its_output_state(
        self, main_loop, monkeypatch
    ):
        # The stamp is what lets the matching Loop End find the loop to jump
        # back to (it rides the StateFrame envelope and is captured in
        # _process_state_frame). A LoopStart must therefore REPLACE whatever id
        # arrived with its own logical op id rather than forward the inbound
        # one -- forwarding "" is exactly the lost-envelope bug class
        # #6660/#6661 fixed, and _check_loop_state_arrived only notices that
        # once a whole input port has drained.
        class StubLoopStart(LoopStartOperator):
            def process_table(self, table, port):
                yield

        main_loop.context.executor_manager.executor = StubLoopStart()
        # get_logical_op_id parses the canonical worker actor name
        # "Worker:WF<wf>-<opId>-<layer>-<idx>" and raises on anything else, so
        # the fixture's "dummy_worker_id" has to be replaced here.
        main_loop.context.worker_id = "Worker:WF7-my-loop-start-main-0"
        emitted, _, _ = self._capture_state_emit(main_loop, monkeypatch)
        # Both stubs append to ONE list so the ORDER is asserted rather than
        # merely that each happened. _switch_context is what hands control to
        # the DataProcessor thread that PRODUCES the state, so reading the
        # output state first would emit the previous iteration's state (or
        # None). Recording the switch in its own separate list -- what the
        # shared _capture_state_emit helper does -- can only witness THAT the
        # switch occurred, never that it came first.
        order = []
        monkeypatch.setattr(
            main_loop, "_switch_context", lambda: order.append("switch")
        )
        monkeypatch.setattr(
            main_loop.context.state_processing_manager,
            "get_output_state",
            lambda: (order.append("read"), State({"i": 3}))[1],
        )

        # The inbound envelope carried no id -- the shape a first-entry state
        # and the back-edge write both have.
        main_loop.process_input_state(output_loop_counter=0, output_loop_start_id="")

        assert order == ["switch", "read"], (
            f"the operator must run before its output is read; got {order}"
        )
        assert len(emitted) == 1
        emitted_state, emitted_counter, emitted_id = emitted[0]
        assert emitted_state == State({"i": 3})
        # 0 is simultaneously the inbound value, process_input_state's own
        # parameter default and the expectation, so this pins the emitted
        # tuple's SHAPE only -- it cannot tell a pass-through from a hardcoded
        # 0. The pass-through itself is pinned by
        # test_body_operator_state_forwards_the_inbound_loop_counter_and_id,
        # which passes values no default can supply.
        assert emitted_counter == 0
        assert emitted_id == "my-loop-start", (
            "a LoopStart must stamp its own logical op id, not forward the "
            f"inbound one; emitted id: {emitted_id!r}"
        )
        # `reset_calls` is deliberately NOT asserted here: reset_output_storage
        # has exactly one call site, in _process_state_frame (main_loop.py:512),
        # so nothing process_input_state reaches could fire it and the
        # assertion could never fail. That reset is pinned where it happens, by
        # test_loopend_passthrough_decrements_resets_output_and_skips_operator.

    @pytest.mark.timeout(5)
    def test_body_operator_state_forwards_the_inbound_loop_counter_and_id(
        self, main_loop, monkeypatch
    ):
        # A plain loop-BODY operator is the shape that carries a NON-zero
        # counter: _process_state_frame's default tail calls
        # process_input_state(output_loop_counter=in_counter,
        # output_loop_start_id=frame.loop_start_id), so both envelope fields
        # have to reach _emit_and_save_state unchanged. Blanking the counter
        # would strip the iteration number off every body operator's boundary
        # state -- the lost-envelope class #6660/#6661 fixed -- and the values
        # used here (7, "outer-loop") are ones no parameter default can supply,
        # so this discriminates a real forward from a constant.
        assert not isinstance(
            main_loop.context.executor_manager.executor, LoopStartOperator
        ), "a body operator is not a LoopStart, so no id stamping happens here"
        emitted, _, _ = self._capture_state_emit(main_loop, monkeypatch)
        monkeypatch.setattr(
            main_loop.context.state_processing_manager,
            "get_output_state",
            lambda: State({"i": 3}),
        )

        main_loop.process_input_state(
            output_loop_counter=7, output_loop_start_id="outer-loop"
        )

        assert emitted == [(State({"i": 3}), 7, "outer-loop")], (
            f"both envelope fields must be forwarded verbatim; emitted: {emitted}"
        )

    # ------------------------------------------------------------------ #
    # _process_end_channel: the two guards that hold a worker open
    # ------------------------------------------------------------------ #

    def _register_input_port(self, main_loop, schema, port_id, sender):
        """Register one input port carrying a single data channel and return
        that channel. Uses the public InputManager API rather than a DCM
        round-trip so a test can build a multi-port worker directly."""
        channel_id = ChannelIdentity(
            ActorVirtualIdentity(sender),
            ActorVirtualIdentity("dummy_worker_id"),
            False,
        )
        main_loop.context.input_manager.add_input_port(port_id, schema, [], [])
        main_loop.context.input_manager.register_input(channel_id, port_id)
        return channel_id

    def _capture_end_channel_effects(self, main_loop, monkeypatch):
        """Stub out everything _process_end_channel does apart from the
        completion decision itself, and return
        (port_completed_calls, closed, completed)."""
        port_completed_calls = []
        closed = []
        completed = []
        monkeypatch.setattr(main_loop, "process_input_state", lambda *a, **k: None)
        monkeypatch.setattr(main_loop, "process_input_tuple", lambda: None)
        monkeypatch.setattr(main_loop, "complete", lambda: completed.append(True))
        monkeypatch.setattr(
            main_loop.context.output_manager,
            "close_port_storage_writers",
            lambda: closed.append(True),
        )

        class _Coordinator:
            def port_completed(self, request):
                port_completed_calls.append(request)

        monkeypatch.setattr(
            main_loop._async_rpc_client, "coordinator_stub", lambda: _Coordinator()
        )
        return port_completed_calls, closed, completed

    @pytest.mark.timeout(5)
    def test_end_channel_does_not_complete_while_a_second_input_port_is_open(
        self, main_loop, monkeypatch, mock_raw_schema
    ):
        # A worker with several input ports gets one EndChannel per port. The
        # first of them must report ITS port complete and stop there: closing
        # the storage writers or calling complete() while another port is still
        # streaming would truncate that port's results and let the coordinator
        # mark the region done early (region completion is port-based).
        schema = Schema(raw_schema=mock_raw_schema)
        port_0 = PortIdentity(0, internal=False)
        port_1 = PortIdentity(1, internal=False)
        self._register_input_port(main_loop, schema, port_0, "sender-0")
        channel_1 = self._register_input_port(main_loop, schema, port_1, "sender-1")
        # The port that FINISHES is deliberately the NON-zero one. With port 0
        # finishing, "report the arriving channel's port" and "always report
        # port 0" are the same program: port 0 would be the finished port, the
        # lowest port id and the expected value at once. A worker hardcoded to
        # port 0 lets the coordinator close a port that is still streaming,
        # since region completion is port-based.
        main_loop.context.input_manager.complete_current_port(channel_1)
        main_loop.context.current_input_channel_id = channel_1
        assert not main_loop.context.input_manager.all_ports_completed(), (
            "port 0 must still be open for this test to mean anything"
        )
        # The output port is what makes this test non-vacuous: with none, the
        # is_missing_output_ports() guard below returns early regardless of what
        # all_ports_completed() answered, and a broken port-completion check
        # would go unnoticed.
        main_loop.context.output_manager.add_output_port(port_0, schema)
        assert not main_loop.context.output_manager.is_missing_output_ports()

        port_completed_calls, closed, completed = self._capture_end_channel_effects(
            main_loop, monkeypatch
        )

        main_loop._process_end_channel()

        assert port_completed_calls == [
            PortCompletedRequest(port_id=port_1, input=True)
        ], (
            "only the FINISHED input port may be reported complete; got "
            f"{port_completed_calls}"
        )
        assert closed == [], "an open input port must keep the storage writers open"
        assert completed == [], "the worker must not complete with a port still open"

    @staticmethod
    def _queued_size(output_queue, channel):
        """How many elements are queued for `channel`.

        Sub-queues are created lazily on first put, so an untouched channel is
        simply absent -- reading it as 0 rather than raising lets a test assert
        "nothing was sent here" without depending on whether the sub-queue was
        ever created.
        """
        try:
            return output_queue._queue.size(channel)
        except KeyError:
            return 0

    @pytest.mark.timeout(5)
    def test_end_channel_holds_the_worker_open_when_it_has_no_output_ports(
        self, main_loop, monkeypatch, output_queue, mock_raw_schema
    ):
        # The two-phase dependee-port region shape (see
        # OutputManager.is_missing_output_ports): this worker's only input port
        # has finished, but it has no output port at all, which means it is
        # running the dependee-port phase and must stay open for the
        # non-dependee-port phase that follows. So it reports its input port
        # complete and then stops -- no storage close, no EndChannel ECM, no
        # complete().
        schema = Schema(raw_schema=mock_raw_schema)
        port_0 = PortIdentity(0, internal=False)
        channel_0 = self._register_input_port(main_loop, schema, port_0, "sender-0")
        main_loop.context.input_manager.complete_current_port(channel_0)
        main_loop.context.current_input_channel_id = channel_0
        assert main_loop.context.input_manager.all_ports_completed()
        assert main_loop.context.output_manager.is_missing_output_ports()
        # A downstream data CHANNEL with no output PORT. OutputManager keeps
        # _ports and _channels in independent dicts (output_manager.py:85-86)
        # and add_partitioning only writes _channels, so the hold-open guard
        # still fires while get_output_channel_ids() has somewhere to send.
        # Without this channel _send_ecm_to_data_channels is a no-op whatever
        # the guard does, and a premature EndChannel broadcast injected into
        # the guard -- which would close downstream ports before the
        # non-dependee-port phase runs, the exact failure the two-phase scheme
        # exists to prevent -- would go unnoticed.
        downstream = ChannelIdentity(
            ActorVirtualIdentity("dummy_worker_id"),
            ActorVirtualIdentity("downstream"),
            False,
        )
        main_loop.context.output_manager.add_partitioning(
            PhysicalLink(
                from_op_id=PhysicalOpIdentity(OperatorIdentity("from"), "from"),
                from_port_id=PortIdentity(0, internal=False),
                to_op_id=PhysicalOpIdentity(OperatorIdentity("to"), "to"),
                to_port_id=PortIdentity(0, internal=False),
            ),
            set_one_of(
                Partitioning,
                OneToOnePartitioning(batch_size=1, channels=[downstream]),
            ),
        )
        assert main_loop.context.output_manager.is_missing_output_ports(), (
            "registering a channel must not create an output port"
        )
        assert list(main_loop.context.output_manager.get_output_channel_ids()) == [
            downstream
        ], "the broadcast must have a live channel to reach"

        port_completed_calls, closed, completed = self._capture_end_channel_effects(
            main_loop, monkeypatch
        )

        main_loop._process_end_channel()

        assert port_completed_calls == [
            PortCompletedRequest(port_id=port_0, input=True)
        ], "the input port is still reported complete"
        assert closed == [], (
            "the dependee-port phase must not close the storage writers"
        )
        assert self._queued_size(output_queue, downstream) == 0, (
            "the dependee-port phase must not send EndChannel downstream"
        )
        assert completed == [], "the worker must stay open for the next phase"

    # ------------------------------------------------------------------ #
    # _process_ecm: per-worker command dispatch and scoped forwarding
    # ------------------------------------------------------------------ #

    @staticmethod
    def _no_op_invocation():
        return ControlInvocation(
            "NoOperation",
            ControlRequest(empty_request=EmptyRequest()),
            AsyncRpcContext(ActorVirtualIdentity(), ActorVirtualIdentity()),
            -1,
        )

    @pytest.mark.timeout(5)
    def test_ecm_dispatches_only_the_command_addressed_to_this_worker(
        self, main_loop, monkeypatch, mock_data_input_channel
    ):
        # An ECM's command_mapping is keyed by worker id: a message travelling
        # a scope carries commands only for the workers that must act on it,
        # and every other worker on the path still has to align and propagate
        # it. Handing the missing entry (None) to the RPC server would dispatch
        # a control invocation with no method. Both directions are asserted
        # here so the guard is pinned as a discriminator rather than as a path
        # that merely happens to be taken.
        received = []
        monkeypatch.setattr(
            main_loop._async_rpc_server,
            "receive",
            lambda channel_id, command: received.append((channel_id, command)),
        )
        main_loop.context.current_input_channel_id = mock_data_input_channel

        def deliver(ecm_id, command_mapping):
            main_loop._process_ecm(
                ECMElement(
                    tag=mock_data_input_channel,
                    payload=EmbeddedControlMessage(
                        EmbeddedControlMessageIdentity(ecm_id),
                        EmbeddedControlMessageType.NO_ALIGNMENT,
                        [],
                        command_mapping,
                    ),
                )
            )

        deliver(
            "ecm-for-somebody-else", {"some-other-worker": self._no_op_invocation()}
        )
        assert received == [], (
            "an ECM carrying no command for this worker must dispatch nothing; "
            f"dispatched: {received}"
        )

        mine = self._no_op_invocation()
        deliver("ecm-for-me", {"dummy_worker_id": mine})
        assert received == [(mock_data_input_channel, mine)], (
            "an ECM carrying a command for this worker must dispatch it; "
            f"dispatched: {received}"
        )

    @pytest.mark.timeout(5)
    def test_ecm_is_forwarded_only_to_the_output_channels_in_its_scope(
        self, main_loop, output_queue, mock_data_input_channel
    ):
        # An ECM's scope is the set of channels it is allowed to travel. A
        # worker with several downstream channels must forward the message only
        # along the ones the scope names -- sending it down a channel outside
        # the scope would inject an alignment barrier into a region the message
        # was never meant to reach. Two output channels are required for this
        # to mean anything: with one, "forward to the in-scope channel" and
        # "forward to every channel" are the same program.
        in_scope = ChannelIdentity(
            ActorVirtualIdentity("dummy_worker_id"),
            ActorVirtualIdentity("downstream-in-scope"),
            False,
        )
        out_of_scope = ChannelIdentity(
            ActorVirtualIdentity("dummy_worker_id"),
            ActorVirtualIdentity("downstream-out-of-scope"),
            False,
        )
        link = PhysicalLink(
            from_op_id=PhysicalOpIdentity(OperatorIdentity("from"), "from"),
            from_port_id=PortIdentity(0, internal=False),
            to_op_id=PhysicalOpIdentity(OperatorIdentity("to"), "to"),
            to_port_id=PortIdentity(0, internal=False),
        )
        main_loop.context.output_manager.add_partitioning(
            link,
            set_one_of(
                Partitioning,
                OneToOnePartitioning(batch_size=1, channels=[in_scope, out_of_scope]),
            ),
        )
        assert set(main_loop.context.output_manager.get_output_channel_ids()) == {
            in_scope,
            out_of_scope,
        }

        main_loop.context.current_input_channel_id = mock_data_input_channel
        # The scope is expressed with a freshly built (equal, not identical)
        # ChannelIdentity, the way a real scope arrives off the wire.
        scoped_ecm = EmbeddedControlMessage(
            EmbeddedControlMessageIdentity("scoped-ecm"),
            EmbeddedControlMessageType.NO_ALIGNMENT,
            [
                ChannelIdentity(
                    ActorVirtualIdentity("dummy_worker_id"),
                    ActorVirtualIdentity("downstream-in-scope"),
                    False,
                )
            ],
            {},
        )

        main_loop._process_ecm(
            ECMElement(tag=mock_data_input_channel, payload=scoped_ecm)
        )

        assert self._queued_size(output_queue, out_of_scope) == 0, (
            "a channel outside the ECM's scope must receive nothing"
        )
        assert self._queued_size(output_queue, in_scope) == 1, (
            "the channel named by the scope must receive the ECM"
        )
        element = output_queue.get()
        assert isinstance(element, ECMElement)
        assert element.tag == in_scope
        assert element.payload.id == EmbeddedControlMessageIdentity("scoped-ecm")

    # ------------------------------------------------------------------ #
    # Console / debugger reporting
    # ------------------------------------------------------------------ #

    @pytest.mark.timeout(5)
    def test_console_message_is_sent_to_the_coordinator_as_an_rpc(
        self, main_loop, output_queue
    ):
        # Every console report -- user prints, operator errors, debugger events
        # -- funnels through _send_console_message, and the surrounding tests
        # all stub that method off the instance, so nothing pins the RPC it
        # actually makes. Let the real method run and read the resulting
        # control message off the output queue.
        msg = ConsoleMessage(
            worker_id="dummy_worker_id",
            timestamp=current_time_in_local_timezone(),
            msg_type=ConsoleMessageType.PRINT,
            source="pytest",
            title="hello from the operator",
            message="",
        )
        main_loop.context.console_message_manager.put_message(msg)

        main_loop._check_and_report_console_messages(force_flush=True)

        coordinator_channel = ChannelIdentity(
            ActorVirtualIdentity("dummy_worker_id"),
            ActorVirtualIdentity("COORDINATOR"),
            True,
        )
        # Check the queue is non-empty BEFORE reading it: output_queue.get()
        # blocks forever, so a regression that drops the RPC entirely would
        # hang here instead of failing (and on Windows pytest-timeout's default
        # `thread` method then kills the whole session, yielding no per-test
        # signal at all).
        queued = {
            str(key): output_queue._queue.size(key)
            for key in output_queue._queue.sub_queues
        }
        assert self._queued_size(output_queue, coordinator_channel) == 1, (
            f"the console message must be queued for the coordinator; queued: {queued}"
        )

        element = output_queue.get()
        assert isinstance(element, DCMElement)
        assert element.tag == coordinator_channel, (
            "console messages go to the coordinator on the control channel"
        )
        invocation = element.payload.control_invocation
        assert invocation.method_name == "ConsoleMessageTriggered"
        assert (
            invocation.command.console_message_triggered_request.console_message == msg
        )

    @pytest.mark.timeout(5)
    def test_debug_event_is_reported_as_a_debugger_message_and_pauses_the_worker(
        self, main_loop, monkeypatch
    ):
        # pdb writes its output into a SingleBlockingIO that the worker polls
        # after every context switch. An event there has to reach the frontend
        # as a DEBUGGER console message AND pause the worker -- without the
        # pause the debugger would report a breakpoint and then run straight
        # past it. The buffered prints have to go out on the same beat: the
        # worker is about to stop, so anything still sitting in the console
        # buffer when the pause lands would stay invisible until a resume.
        console_msgs = []
        pauses = []
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        # The stub RECORDS change_state instead of dropping it: that kwarg is
        # what decides whether the worker actually reports itself PAUSED
        # (pause_manager.py:59-62 gates transit_to(WorkerState.PAUSED) on it).
        # With change_state=False the input queue is disabled but the state
        # never transits, i.e. the frontend shows RUNNING while the operator
        # sits at a breakpoint. The stub's own default is True, so an omitted
        # kwarg records True and an explicit False records False -- which is
        # what makes the pair discriminating rather than decorative.
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda pause_type, change_state=True: pauses.append(
                (pause_type, change_state)
            ),
        )
        buffered_print = ConsoleMessage(
            worker_id="dummy_worker_id",
            timestamp=current_time_in_local_timezone(),
            msg_type=ConsoleMessageType.PRINT,
            source="pytest",
            title="printed just before the breakpoint",
            message="",
        )
        main_loop.context.console_message_manager.put_message(buffered_print)
        # flush() is what makes the buffered text readable; without it
        # has_debug_event() stays False and readline() would block.
        debug_out = main_loop.context.debug_manager.debugger.stdout
        debug_out.write("> <string>(3)update()")
        debug_out.flush()
        assert main_loop.context.debug_manager.has_debug_event()

        before = current_time_in_local_timezone()
        main_loop._check_and_report_debug_event()
        after = current_time_in_local_timezone()

        assert len(console_msgs) == 2, f"sent: {console_msgs}"
        assert console_msgs[1] == buffered_print, (
            "the console buffer must be flushed before the worker pauses; "
            f"sent: {console_msgs}"
        )
        reported = console_msgs[0]
        assert reported.msg_type == ConsoleMessageType.DEBUGGER
        assert reported.source == "(Pdb)"
        assert "> <string>(3)update()" in reported.title, (
            f"the pdb event is the message title; got title={reported.title!r} "
            f"message={reported.message!r}"
        )
        assert reported.message == ""
        assert reported.worker_id == "dummy_worker_id"
        # `timestamp` is a plain betterproto datetime field, so `timestamp=None`
        # constructs cleanly and a DEBUGGER message would reach the frontend
        # with no time on it. Bracketing it against the same helper the runtime
        # uses pins that a real clock reading was taken.
        assert reported.timestamp is not None, "the console message needs a time"
        assert before <= reported.timestamp <= after, (
            f"timestamp {reported.timestamp!r} outside [{before!r}, {after!r}]"
        )
        assert pauses == [(PauseType.DEBUG_PAUSE, True)], (
            "the debug pause must also transit the worker to PAUSED "
            f"(change_state); recorded: {pauses}"
        )
        # The event was consumed, so a second poll reports nothing.
        assert not main_loop.context.debug_manager.has_debug_event()
        main_loop._check_and_report_debug_event()
        assert len(console_msgs) == 2

    @pytest.mark.timeout(5)
    def test_failing_element_reports_exception_and_stops_batch(
        self, main_loop, monkeypatch, mock_raw_schema
    ):
        console_msgs = []
        pauses = []
        monkeypatch.setattr(
            main_loop, "_send_console_message", lambda msg: console_msgs.append(msg)
        )
        monkeypatch.setattr(
            main_loop.context.pause_manager,
            "pause",
            lambda reason: pauses.append(reason),
        )
        schema = Schema(raw_schema=mock_raw_schema)
        port_0 = PortIdentity(0, internal=False)
        channel = self._register_input_port(main_loop, schema, port_0, "sender")
        main_loop.context.current_input_channel_id = channel

        element = DataElement(
            tag=channel,
            payload=DataFrame(
                frame=pyarrow.Table.from_pandas(
                    pandas.DataFrame(
                        [
                            {"test-1": "a", "test-2": 0},
                            {"test-1": "b", "test-2": 1},
                        ]
                    )
                )
            ),
        )

        attempted = []

        def _boom(port_id, size):
            attempted.append(
                main_loop.context.tuple_processing_manager.current_input_tuple["test-2"]
            )
            raise RuntimeError("statistics backend unavailable")

        monkeypatch.setattr(
            main_loop.context.statistics_manager, "increase_input_statistics", _boom
        )

        main_loop._process_data_element(element)

        assert attempted == [0]
        assert main_loop.context.exception_manager.has_exception()
        assert pauses == [PauseType.EXCEPTION_PAUSE]
        error_msgs = [m for m in console_msgs if m.msg_type == ConsoleMessageType.ERROR]
        assert len(error_msgs) == 1
        assert "statistics backend unavailable" in error_msgs[0].title
