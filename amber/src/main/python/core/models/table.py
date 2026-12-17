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

import numbers

import pandas
import pyarrow as pa
from pampy import match
from typing import Iterator, TypeVar, List

from core.models import Tuple, TupleLike

TableLike = TypeVar("TableLike", pandas.DataFrame, List[TupleLike])


def _holds_integers_and_a_null(values) -> bool:
    """Whether every value is an integer or None, with at least one of each.
    A bool is an int in Python but not an integer column."""
    holds_null = holds_integer = False
    for value in values:
        if value is None:
            holds_null = True
        elif isinstance(value, bool) or not isinstance(value, numbers.Integral):
            return False
        else:
            holds_integer = True
    return holds_null and holds_integer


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

        df = pandas.DataFrame.from_records(records, columns=column_names)
        # from_records turns an integer column holding a None into float64,
        # which rounds every value past 2**53. Only such columns are rebuilt,
        # as nullable Int64, so a column without a null keeps its int64. Only a
        # float64 column can be one, so no other column is scanned.
        for i, name in enumerate(column_names or []):
            if df.dtypes.iloc[i] != "float64":
                continue
            values = [record[i] for record in records]
            if _holds_integers_and_a_null(values):
                try:
                    df[name] = pandas.array(values, dtype="Int64")
                except OverflowError:
                    pass
        return df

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
        return super().__eq__(other).all()


def all_output_to_tuple(output) -> Iterator[Tuple]:
    """
    Convert all kinds of types into Tuples.
    :param output:
    :return:
    """
    yield from match(
        output,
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
