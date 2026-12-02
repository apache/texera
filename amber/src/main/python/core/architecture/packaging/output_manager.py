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
import threading
import typing
from collections import OrderedDict
from itertools import chain
from loguru import logger
from pyarrow import Table
from queue import Queue
from threading import Thread
from typing import Iterable, Iterator
from typing import Union

from core.architecture.packaging.input_manager import WorkerPort, Channel
from core.architecture.sendsemantics.broad_cast_partitioner import (
    BroadcastPartitioner,
)
from core.architecture.sendsemantics.hash_based_shuffle_partitioner import (
    HashBasedShufflePartitioner,
)
from core.architecture.sendsemantics.one_to_one_partitioner import OneToOnePartitioner
from core.architecture.sendsemantics.partitioner import Partitioner
from core.architecture.sendsemantics.range_based_shuffle_partitioner import (
    RangeBasedShufflePartitioner,
)
from core.architecture.sendsemantics.round_robin_partitioner import (
    RoundRobinPartitioner,
)
from core.models import Tuple, Schema, StateFrame
from core.models.payload import DataPayload, DataFrame
from core.models.state import State
from core.storage.document_factory import DocumentFactory
from core.storage.vfs_uri_factory import VFSURIFactory
from core.storage.runnables.port_storage_writer import (
    PortStorageWriter,
    PortStorageWriterElement,
)
from core.util import get_one_of
from core.util.virtual_identity import get_worker_index
from proto.org.apache.texera.amber.core import (
    ActorVirtualIdentity,
    PhysicalLink,
    PortIdentity,
    ChannelIdentity,
)
from proto.org.apache.texera.amber.engine.architecture.rpc import EmbeddedControlMessage
from proto.org.apache.texera.amber.engine.architecture.sendsemantics import (
    HashBasedShufflePartitioning,
    OneToOnePartitioning,
    Partitioning,
    RoundRobinPartitioning,
    RangeBasedShufflePartitioning,
    BroadcastPartitioning,
)


def _same_port(a: PortIdentity, b: PortIdentity) -> bool:
    """
    Compare two ports by value (id and internal flag).

    Do not use dict lookups or hashing for this, and do not read the fields of
    a message that is a dict key: `Message.__hash__` is repr-based (see
    core.util.proto), the repr omits fields still at their default, and
    reading such a field materializes it, changing the repr. So
    `PortIdentity(1)` and `PortIdentity(id=1, internal=False)` compare equal
    but hash differently, and a key whose fields were read may no longer
    match an equal port looked up later.
    betterproto's `==` compares values without materializing fields.
    """
    return a == b


def _describe_port(port_id: PortIdentity) -> str:
    # Read the fields of a copy so a dict key is never mutated (see above).
    port_id = copy.deepcopy(port_id)
    return f"{port_id.id}{' (internal)' if port_id.internal else ''}"


class OutputManager:
    def __init__(self, worker_id: str):
        self.worker_id = worker_id
        self._partitioners: OrderedDict[PhysicalLink, Partitioning] = OrderedDict()
        # For each link, in the same order as `_partitioners`: the output port
        # it leaves from, the names of the workers it sends to from this
        # worker, and its partitioner. Routing iterates these values, so it
        # neither hashes the link per tuple nor reads the link's fields (see
        # `_same_port`).
        self._link_routes: typing.Dict[
            PhysicalLink,
            typing.Tuple[PortIdentity, typing.FrozenSet[str], Partitioner],
        ] = dict()
        self._partitioning_to_partitioner: dict[
            type(Partitioning), type(Partitioner)
        ] = {
            OneToOnePartitioning: OneToOnePartitioner,
            RoundRobinPartitioning: RoundRobinPartitioner,
            HashBasedShufflePartitioning: HashBasedShufflePartitioner,
            RangeBasedShufflePartitioning: RangeBasedShufflePartitioner,
            BroadcastPartitioning: BroadcastPartitioner,
        }
        self._ports: typing.Dict[PortIdentity, WorkerPort] = dict()
        # The sorted indices of the external ports in `_ports`, kept here so
        # DataProcessor can read them per tuple without touching the keys.
        self._external_port_indices: typing.List[int] = []
        self._channels: typing.Dict[ChannelIdentity, Channel] = dict()
        self._port_storage_writers: typing.Dict[
            PortIdentity, typing.Tuple[Queue, PortStorageWriter, Thread]
        ] = dict()

        self._port_state_writers: typing.Dict[
            PortIdentity, typing.Tuple[Queue, PortStorageWriter, Thread]
        ] = dict()

        # Remember each output port's storage base URI so
        # `reset_output_storage` can re-provision that port's iceberg tables
        # on each loop iteration.
        self._storage_uri_bases: typing.Dict[PortIdentity, str] = dict()

    def is_missing_output_ports(self):
        """
        This method is only used for ensuring correct region execution.
        Some operators may have input port dependency relationships, for
        which we currently use a two-phase region execution scheme.
        (See `RegionExecutionManager.scala` for details.)
        This logic will only be executed when the worker is part of an
        `executingDependeePortPhase` region-execution phase.
        We currently assume that in this phase the operator (worker) will
        not output any data, hence no output ports.
        However we still need to keep this worker open for the next
        `executingNonDependeePortPhase` phase.
        :return: Whether this worker currently does not have any output port.
        """
        return not self._ports

    def add_output_port(
        self,
        port_id: PortIdentity,
        schema: Schema,
        storage_uri_base: typing.Optional[str] = None,
    ) -> None:
        if port_id.id is None:
            port_id.id = 0
        if port_id.internal is None:
            port_id.internal = False

        # each port can only be added and initialized once.
        if port_id not in self._ports:
            if storage_uri_base is not None:
                self.set_up_port_storage_writer(port_id, storage_uri_base)
            self._ports[port_id] = WorkerPort(schema)
            if not port_id.internal:
                self._external_port_indices = sorted(
                    self._external_port_indices + [port_id.id]
                )

    def set_up_port_storage_writer(self, port_id: PortIdentity, storage_uri_base: str):
        """
        Create a separate thread for saving output tuples of a port
        to storage in batch, and open a long-lived buffered writer for
        state materialization on the same port. `storage_uri_base` is the
        port's base URI; the result and state URIs are derived from it.
        """
        # Remember the base URI so `reset_output_storage` can re-provision
        # the iceberg tables on subsequent loop iterations.
        self._storage_uri_bases[port_id] = storage_uri_base

        def start_writer(uri: str, name_prefix: str, registry: dict) -> None:
            document, _ = DocumentFactory.open_document(uri)
            writer_queue = Queue()
            writer = PortStorageWriter(
                buffered_item_writer=document.writer(
                    str(get_worker_index(self.worker_id))
                ),
                queue=writer_queue,
            )
            thread = threading.Thread(
                target=writer.run, daemon=True, name=f"{name_prefix}_{port_id}"
            )
            thread.start()
            registry[port_id] = (writer_queue, writer, thread)

        start_writer(
            VFSURIFactory.result_uri(storage_uri_base),
            "port_storage_writer_thread",
            self._port_storage_writers,
        )
        start_writer(
            VFSURIFactory.state_uri(storage_uri_base),
            "port_state_writer_thread",
            self._port_state_writers,
        )

    def get_port(self, port_id=None) -> WorkerPort:
        return list(self._ports.values())[0]

    def _require_port(self, port_id: PortIdentity) -> WorkerPort:
        """
        Look up an output port by value, raising a ValueError that names the
        requested port and the registered ones when it does not exist (e.g. a
        UDF yielded `PortOutput(..., port=7)` on a two-port operator).
        """
        for registered_id, port in self._ports.items():
            if _same_port(registered_id, port_id):
                return port
        registered = [_describe_port(p) for p in self._ports]
        raise ValueError(
            f"output port {_describe_port(port_id)} does not exist on this "
            f"operator; its output ports are [{', '.join(registered)}]"
        )

    def get_output_schema(self, port_id: PortIdentity) -> Schema:
        """
        :return: the schema of the given output port.
        :raises ValueError: if the port is not one of this worker's output ports.
        """
        return self._require_port(port_id).get_schema()

    def get_port_ids(self) -> typing.List[PortIdentity]:
        return list(self._ports.keys())

    def get_external_port_indices(self) -> typing.List[int]:
        """
        :return: the sorted indices of this worker's external output ports.
        """
        return list(self._external_port_indices)

    def get_output_channel_ids(self) -> typing.List[ChannelIdentity]:
        return self._channels.keys()

    def save_tuple_to_storage_if_needed(self, tuple_: Tuple, port_id=None) -> None:
        """
        Optionally write the tuple to storage if the specified output port
        is determined by the scheduler to need storage. This method is not blocking
        because a separate thread is used to flush the tuple to storage in batch.
        :param tuple_: A tuple produced by the data processor.
        :param port_id: If not specified, the tuple will be written to all
        output ports that need storage.
        :return:
        """
        for writer_port_id, (writer_queue, _, _) in self._port_storage_writers.items():
            if port_id is None or _same_port(writer_port_id, port_id):
                writer_queue.put(PortStorageWriterElement(data_tuple=tuple_))

    def save_state_to_storage_if_needed(
        self,
        state: State,
        loop_counter: int = 0,
        loop_start_id: str = "",
        port_id=None,
    ) -> None:
        # When port_id is omitted the same state row is fanned out to
        # every output port's state table. This mirrors the
        # broadcast-to-all-workers behavior on the emit side: state is
        # shared context, not per-key data, so every downstream operator
        # (and every worker reading the materialization) needs the full
        # set.
        element = PortStorageWriterElement(
            data_tuple=state.to_tuple(loop_counter, loop_start_id)
        )
        if port_id is None:
            for writer_queue, _, _ in self._port_state_writers.values():
                writer_queue.put(element)
        elif port_id in self._port_state_writers:
            self._port_state_writers[port_id][0].put(element)

    def reset_output_storage(self) -> None:
        """Drop and recreate this operator's result and state tables, then
        reopen the storage writers against the empty tables.

        Called only for the inner Loop End of a nested loop, once per outer
        iteration (see the ``MainLoop._process_state_frame`` call site).
        Truncating live storage is safe because loop workflows run in
        MATERIALIZED mode, so no reader observes the intermediate truncation.

        Every output port whose storage writer was set up is reset, each
        result table with that port's own schema. Preconditions, checked so
        misuse fails loudly: the operator has at least one output port, and
        ``set_up_port_storage_writer`` has already run for at least one of
        them.
        """
        if not self._ports:
            raise RuntimeError("reset_output_storage found no output port")
        if not self._storage_uri_bases:
            raise RuntimeError(
                "reset_output_storage called before the output port's storage "
                "writer was set up"
            )
        storage_uri_bases = list(self._storage_uri_bases.items())
        self.close_port_storage_writers()
        for port_id, storage_uri_base in storage_uri_bases:
            DocumentFactory.create_document(
                VFSURIFactory.result_uri(storage_uri_base),
                self._require_port(port_id).get_schema(),
            )
            DocumentFactory.create_document(
                VFSURIFactory.state_uri(storage_uri_base), State.SCHEMA
            )
        for port_id, storage_uri_base in storage_uri_bases:
            self.set_up_port_storage_writer(port_id, storage_uri_base)

    def close_port_storage_writers(self) -> None:
        """
        Flush the buffers of port storage writers and wait for all the
        writer threads to finish, which indicates the port storage writing
        are finished.
        """
        for registry in (self._port_storage_writers, self._port_state_writers):
            # Non-blocking stop lets each writer flush its remaining buffer;
            # the join then waits for the commit to finish.
            for _, writer, _ in registry.values():
                writer.stop()
            for _, _, thread in registry.values():
                thread.join()
            # Drop the stopped writers so a later reset/close doesn't act on
            # stale entries (set_up_port_storage_writer repopulates on reset).
            registry.clear()

    def add_partitioning(self, tag: PhysicalLink, partitioning: Partitioning) -> None:
        """
        Add down stream operator and its transfer policy
        :param tag:
        :param partitioning:
        :return:
        """
        the_partitioning = get_one_of(partitioning)
        logger.debug(f"adding {the_partitioning}")
        receivers = frozenset(
            channel_id.to_worker_id.name
            for channel_id in the_partitioning.channels
            if channel_id.from_worker_id.name == self.worker_id
        )
        for channel_id in the_partitioning.channels:
            if channel_id.from_worker_id.name == self.worker_id:
                # Explicitly set is_control to trigger lazy computation.
                # If not set, it may be computed at different times,
                # causing hash inconsistencies.
                channel_id.is_control = False
                self._channels[channel_id] = Channel()
        partitioner = self._partitioning_to_partitioner[type(the_partitioning)]
        self._partitioners[tag] = (
            partitioner(the_partitioning)
            if partitioner != OneToOnePartitioner
            else partitioner(the_partitioning, self.worker_id)
        )
        self._link_routes[tag] = (
            copy.deepcopy(tag).from_port_id,
            receivers,
            self._partitioners[tag],
        )

    def tuple_to_batch(
        self, tuple_: Tuple, port_id: PortIdentity
    ) -> Iterator[typing.Tuple[ActorVirtualIdentity, DataFrame]]:
        """
        Feed a tuple produced for output port `port_id` to the partitioners of
        the links leaving that port, and return the batches that became full.
        :raises ValueError: if `port_id` is not one of this worker's output
            ports. Raised eagerly, even if the port has no link.
        """
        self._require_port(port_id)
        return chain(
            *(
                (
                    (receiver, self.tuple_to_frame(tuples, port_id))
                    for receiver, tuples in partitioner.add_tuple_to_batch(tuple_)
                )
                for from_port_id, _, partitioner in self._link_routes.values()
                if _same_port(from_port_id, port_id)
            )
        )

    def emit_ecm(
        self, to: ActorVirtualIdentity, ecm: EmbeddedControlMessage
    ) -> Iterable[Union[DataPayload, EmbeddedControlMessage]]:
        """
        Flush the links that send to `to`, then pass the ECM through. Each
        flushed batch is serialized with the schema of the output port its
        link leaves from.

        :raises ValueError: if no link sends to `to`, so the ECM is never
            dropped silently.
        """
        sent = False
        for from_port_id, receivers, partitioner in self._link_routes.values():
            # Flush only the links that send to `to`: MainLoop calls this
            # once per output channel, and a OneToOne partitioner's flush
            # does not check `to` itself.
            if to.name not in receivers:
                continue
            sent = True
            for payload in partitioner.flush(to, ecm):
                yield (
                    payload
                    if isinstance(payload, EmbeddedControlMessage)
                    else self.tuple_to_frame(payload, from_port_id)
                )
        if not sent:
            raise ValueError(
                f"cannot send an ECM to {to.name}: no output link of this "
                f"worker sends to it"
            )

    def emit_state(
        self,
        state: State,
        loop_counter: int = 0,
        loop_start_id: str = "",
    ) -> Iterable[typing.Tuple[ActorVirtualIdentity, DataPayload]]:
        """
        Flush every link's buffered tuples, each serialized with the schema of
        the output port its link leaves from, then send the state on every
        link of every output port.
        """
        for from_port_id, _, partitioner in self._link_routes.values():
            for receiver, payload in partitioner.flush_state(state):
                yield (
                    receiver,
                    (
                        StateFrame(
                            payload,
                            loop_counter=loop_counter,
                            loop_start_id=loop_start_id,
                        )
                        if isinstance(payload, State)
                        else self.tuple_to_frame(payload, from_port_id)
                    ),
                )

    def tuple_to_frame(
        self, tuples: typing.List[Tuple], port_id: PortIdentity
    ) -> DataFrame:
        """Serialize tuples into an Arrow frame with output port `port_id`'s
        schema."""
        schema = self.get_output_schema(port_id)
        return DataFrame(
            frame=Table.from_pydict(
                {
                    name: [t.get_serialized_field(name) for t in tuples]
                    for name in schema.get_attr_names()
                },
                schema=schema.as_arrow_schema(),
            )
        )
