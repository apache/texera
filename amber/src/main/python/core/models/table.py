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

import pandas
import pyarrow as pa
from pampy import match
from typing import Iterator, TypeVar, List, Optional
from typing import Tuple as PyTuple

from core.models import Tuple, TupleLike
from core.models.port_output import PortOutput

TableLike = TypeVar("TableLike", pandas.DataFrame, List[TupleLike])


class Table(pandas.DataFrame):
    @staticmethod
    def empty_of(schema) -> "Table":
        """
        The declared columns with no rows under them.

        ``from_tuple_likes`` reads the column names off the tuples it is given,
        so with none to read it produces a frame of no columns at all, and an
        operator naming any of its own columns raises KeyError. A port that
        carried no rows still has a schema, and this is what it looks like as a
        table. Building it through Arrow gives each column the dtype it would
        have had with rows in it.
        """
        return Table(
            pa.Table.from_pylist([], schema=schema.as_arrow_schema()).to_pandas()
        )

    @staticmethod
    def from_table(table):
        return table

    @staticmethod
    def from_data_frame(df):
        return df

    @staticmethod
    def from_tuple_likes(tuple_likes: Iterator[TupleLike]):
        # TODO: currently only validate all Tuples have the same fields.
        #  should validate types as well
        column_names = None
        records = []
        for tuple_like in tuple_likes:
            tuple_ = Tuple(tuple_like)
            field_names = tuple_.get_field_names()

            if column_names is not None:
                assert field_names == column_names
            else:
                column_names = field_names

            records.append(tuple_.get_fields())

        return pandas.DataFrame.from_records(records, columns=column_names)

    def __init__(self, table_like):
        df: pandas.DataFrame

        if isinstance(table_like, Table):
            df = self.from_table(table_like)
        elif isinstance(table_like, pandas.DataFrame):
            df = self.from_data_frame(table_like)
        elif isinstance(table_like, list):
            # only supports List[TupleLike]
            df = self.from_tuple_likes(table_like)
        else:
            raise TypeError(f"unsupported tablelike type {type(table_like)}")
        super().__init__(df)

    def as_tuples(self) -> Iterator[Tuple]:
        """
        Convert rows of the table into Tuples, and returning an iterator of Tuples
        following their row index order.
        :return:
        """
        for raw_tuple in self.itertuples(index=False, name=None):
            yield Tuple(dict(zip(self.columns, raw_tuple)))

    def __eq__(self, other: "Table") -> bool:
        if isinstance(other, Table):
            return all(a == b for a, b in zip(self.as_tuples(), other.as_tuples()))
        else:
            return super().__eq__(other).all()


def all_output_to_tuple(output) -> Iterator[Tuple]:
    """
    Convert all kinds of types into Tuples.

    A PortOutput is unwrapped and its port dropped; use
    `all_output_to_port_tuples` where the target output port matters.
    :param output:
    :return:
    """
    if isinstance(output, list) and not output:
        # An empty list is zero rows; pampy cannot match it to List[TupleLike].
        return
    yield from match(
        output,
        PortOutput,
        lambda x: all_output_to_tuple(x.value),
        None,
        iter([None]),
        Table,
        lambda x: x.as_tuples(),
        pandas.DataFrame,
        lambda x: Table(x).as_tuples(),
        List[TupleLike],
        lambda x: (Tuple(t) for t in x),
        TupleLike,
        lambda x: iter([Tuple(x)]),
        Tuple,
        lambda x: iter([x]),
    )


def all_output_to_port_tuples(output) -> Iterator[PyTuple[Optional[Tuple], int]]:
    """
    Convert all kinds of types into (Tuple, output port index) pairs.

    A PortOutput sends every tuple of its value to its port; any other value
    goes to output port 0. The port travels next to the tuple and is never
    attached to the Tuple itself.
    :param output: anything a UDF may yield, optionally wrapped in PortOutput.
    :return: an iterator of (Tuple or None, output port index) pairs.
    """
    port = output.port if isinstance(output, PortOutput) else 0
    for tuple_ in all_output_to_tuple(output):
        yield tuple_, port
