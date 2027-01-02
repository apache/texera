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

import datetime
import numpy
import pandas
import pickle
import pyarrow
import pytest
import re
from pandas import RangeIndex

from core.models import Table, Tuple
from core.models.tuple import ArrowTableTupleProvider
from core.models.schema.schema import Schema


class TestTable:
    @pytest.fixture
    def a_timestamp(self):
        return datetime.datetime.now()

    @pytest.fixture
    def target_raw_tuples(self, a_timestamp):
        return [
            {
                "field1": 1,
                "field2": "hello",
                "field3": 2.3,
                "field4": True,
                "field5": a_timestamp,
                "field6": b"some binary",
                "7_special-name": None,
                "none": None,
            },
            {
                "field1": 2,
                "field2": "world",
                "field3": 0.0,
                "field4": False,
                "field5": datetime.datetime.fromtimestamp(1000000000),
                "field6": pickle.dumps([1, 2, 3]),
                "7_special-name": "a strange value",
                "none": None,
            },
        ]

    @pytest.fixture
    def target_tuples(self, target_raw_tuples):
        return [Tuple(raw_tuple) for raw_tuple in target_raw_tuples]

    @pytest.fixture
    def target_table(self, target_raw_tuples):
        return Table(target_raw_tuples)

    @pytest.fixture
    def target_data_frame(self, a_timestamp):
        return pandas.DataFrame(
            {
                "field1": [1, 2],
                "field2": ["hello", "world"],
                "field3": [2.3, 0.0],
                "field4": [True, False],
                "field5": [
                    a_timestamp,
                    datetime.datetime.fromtimestamp(1000000000),
                ],
                "field6": [b"some binary", pickle.dumps([1, 2, 3])],
                "7_special-name": [None, "a strange value"],
                "none": [None, None],
            },
            columns=[
                "field1",
                "field2",
                "field3",
                "field4",
                "field5",
                "field6",
                "7_special-name",
                "none",
            ],
        )

    @staticmethod
    def _assert_table_round_trips(source, target_table, target_tuples):
        table = Table(source)
        assert table == target_table
        assert list(table.as_tuples()) == target_tuples

    def test_table_creation(self, target_table, a_timestamp):
        assert target_table["field1"][0] == 1
        assert target_table["field1"][1] == 2
        assert target_table["field2"][0] == "hello"
        assert target_table["field2"][1] == "world"
        assert target_table["field3"][0] == 2.3
        assert target_table["field3"][1] == 0.0
        assert target_table["field4"][0]
        assert not target_table["field4"][1]
        assert target_table["field5"][0] == a_timestamp
        assert target_table["field5"][1] == datetime.datetime.fromtimestamp(1000000000)
        assert target_table["field6"][0] == b"some binary"
        assert target_table["field6"][1] == pickle.dumps([1, 2, 3])
        assert target_table["7_special-name"][0] is None
        assert target_table["7_special-name"][1] == "a strange value"
        assert target_table["none"][0] is None
        assert target_table["none"][1] is None

    def test_as_tuples_preserve_types(self, target_table, target_tuples):
        assert list(target_table.as_tuples()) == target_tuples

    def test_table_from_data_frame(self, target_table, target_data_frame):
        assert Table(target_data_frame) == target_table

    def test_table_from_list_of_tuples(self, target_table, target_tuples):
        self._assert_table_round_trips(target_tuples, target_table, target_tuples)

    def test_table_from_list_of_series(
        self, target_table, target_raw_tuples, target_tuples
    ):
        self._assert_table_round_trips(
            [pandas.Series(raw_tuple) for raw_tuple in target_raw_tuples],
            target_table,
            target_tuples,
        )

    def test_table_from_table(self, target_table, target_tuples):
        self._assert_table_round_trips(target_table, target_table, target_tuples)

    def test_use_table_as_data_frame(self, target_table, target_data_frame):
        df = target_table
        assert (df.index == RangeIndex(start=0, stop=2, step=1)).all()
        concat_df = pandas.concat([df, df])
        assert len(concat_df) == 4
        assert target_table.equals(target_data_frame)

    def test_validation_of_schema(self):
        with pytest.raises(AssertionError):
            Table([{"text": "hello"}, {"book": "harry"}])

    @pytest.mark.parametrize(
        "table_like", [42, "hello", None, {"field1": [1, 2]}, (1, 2), b"bytes"]
    )
    def test_an_unsupported_tablelike_is_rejected(self, table_like):
        # Only Table / DataFrame / list reach a constructor; anything else must
        # be refused with a message naming the offending type, rather than
        # falling through into `super().__init__` with an unbound frame.
        #
        # Match the *whole* rendered message, interpolation included: a prefix
        # match would leave `{type(table_like)}` -- the only non-constant part
        # of that line -- unpinned, and would also make all six parametrized
        # cases assert the identical string.
        expected = (
            "^" + re.escape(f"unsupported tablelike type {type(table_like)}") + "$"
        )
        with pytest.raises(TypeError, match=expected):
            Table(table_like)

    @pytest.fixture
    def comparable_frame(self):
        # Deliberately free of all-None columns: elementwise `None == None`
        # is False, which would make the comparison below fail for reasons
        # unrelated to the branch under test.
        return pandas.DataFrame(
            {"field1": [1, 2], "field2": ["hello", "world"], "field3": [2.3, 0.0]},
            columns=["field1", "field2", "field3"],
        )

    def test_comparing_to_an_equal_data_frame_reports_equal(self, comparable_frame):
        # A non-Table operand takes the `super().__eq__` branch. Reduce with
        # `numpy.all` rather than asserting the result's *shape*: today that
        # branch yields a per-column Series (see the characterization test
        # below), and hard-asserting that here would cement the very mismatch
        # between the code and its `-> bool` annotation.
        table = Table(comparable_frame)
        assert numpy.all(table == comparable_frame)

    def test_comparing_to_a_differing_data_frame_reports_unequal(
        self, comparable_frame
    ):
        table = Table(comparable_frame)
        differing = comparable_frame.copy()
        differing.loc[0, "field2"] = "goodbye"
        # One cell of one column differs. Reducing the whole comparison must
        # therefore be falsy -- which is also what distinguishes the real
        # `.all()` reduction from an `.any()` one (under `.any()` every column
        # has at least one matching row, so the reduction would come back True).
        assert not numpy.all(table == differing)

    def test_comparing_to_a_data_frame_currently_yields_a_per_column_series(
        self, comparable_frame
    ):
        # CHARACTERIZATION, not a contract. `Table.__eq__` is annotated
        # `-> bool`, but its non-Table branch returns
        # `super().__eq__(other).all()`, which for a DataFrame operand reduces
        # only over rows and leaves a Series indexed by column name. A bare
        # `assert table == frame` therefore raises "truth value of a Series is
        # ambiguous". This test records today's shape so that narrowing the
        # branch to a real bool surfaces here deliberately, with a name that
        # says so, rather than silently through the behavioural tests above.
        table = Table(comparable_frame)
        comparison = table == comparable_frame
        assert isinstance(comparison, pandas.Series)
        assert list(comparison.index) == ["field1", "field2", "field3"]

    def test_two_tables_with_differing_rows_are_not_equal(self, comparable_frame):
        # The Table-vs-Table arm had only positive coverage: every pre-existing
        # test in this file compares two *equal* Tables, so replacing the arm's
        # body with `return True` survived the whole suite. One negative case
        # closes that.
        #
        # Deliberately NOT pinned here: `zip` truncates to the shorter operand,
        # so `Table(frame.head(1)) == Table(frame)` is True today. That is a
        # defect, not a contract, and asserting it would cement it.
        differing = comparable_frame.copy()
        differing.loc[0, "field2"] = "goodbye"
        assert (Table(comparable_frame) == Table(differing)) is False

    def test_a_holed_integer_column_keeps_values_past_2_53(self):
        # from_records alone makes this column float64 and reads the value as
        # 9007199254740992.
        table = Table([{"big": 9007199254740993}, {"big": None}])
        assert table["big"].dtype == "Int64"
        assert table["big"][0] == 9007199254740993
        assert table["big"][1] is pandas.NA

    def test_a_holed_long_column_round_trips_through_its_schema(self):
        tuples = list(Table([{"big": 9007199254740993}, {"big": None}]).as_tuples())
        for tuple_ in tuples:
            tuple_.finalize(Schema(raw_schema={"big": "LONG"}))
        assert [tuple_["big"] for tuple_ in tuples] == [9007199254740993, None]

    def test_an_integer_column_without_a_null_keeps_int64(self):
        assert Table([{"n": 1}, {"n": 2}])["n"].dtype == "int64"

    def test_a_holed_boolean_column_is_not_made_integer(self):
        assert Table([{"b": True}, {"b": None}])["b"].dtype == object

    _A_TIME = datetime.datetime(2024, 1, 2, 3, 4, 5, 678901)
    _PICKLED = b"pickle    " + pickle.dumps({"a": 1})
    _ARROW_COLUMNS = {
        "int": (pyarrow.int32(), [1, 2, 3]),
        "long": (pyarrow.int64(), [2**60 + 1, 2, 3]),
        "double": (pyarrow.float64(), [1.5, float("nan"), 3.0]),
        "bool": (pyarrow.bool_(), [True, False, True]),
        "string": (pyarrow.string(), ["a", "", "c"]),
        "timestamp": (pyarrow.timestamp("us"), [_A_TIME] * 3),
        # Past what a nanosecond timestamp holds.
        "timestamp_3000": (
            pyarrow.timestamp("us"),
            [datetime.datetime(3000, 1, 1), _A_TIME, _A_TIME],
        ),
        "binary": (pyarrow.binary(), [_PICKLED, b"raw", _PICKLED]),
        "large_binary": (pyarrow.string(), ["s3://bucket/key"] * 3),
    }

    @pytest.mark.parametrize("nulls", ["none", "some", "all"])
    @pytest.mark.parametrize("name", list(_ARROW_COLUMNS))
    def test_from_arrow_builds_what_the_tuples_build(self, name, nulls):
        arrow_type, values = self._ARROW_COLUMNS[name]
        if nulls == "some":
            values = [values[0], None, values[2]]
        elif nulls == "all":
            values = [None] * 3
        metadata = {b"texera_type": b"LARGE_BINARY"} if name == "large_binary" else None
        schema = pyarrow.schema([pyarrow.field(name, arrow_type, metadata=metadata)])
        # Two chunks, as two batches concatenated.
        arrow_table = pyarrow.concat_tables(
            pyarrow.Table.from_arrays([pyarrow.array(part, arrow_type)], schema=schema)
            for part in (values[:1], values[1:])
        )
        from_tuples = Table(
            [
                Tuple({name: accessor})
                for accessor in ArrowTableTupleProvider(arrow_table)
            ]
        )
        from_arrow = Table(Table.from_arrow(arrow_table))
        assert from_arrow[name].dtype == from_tuples[name].dtype
        assert list(map(repr, from_arrow[name])) == list(map(repr, from_tuples[name]))

    def test_from_arrow_keeps_the_column_order(self):
        arrow_table = pyarrow.table(
            {
                "b": pyarrow.array([b"x"], pyarrow.binary()),
                "a": [1],
                "c": ["s"],
            }
        )
        assert list(Table.from_arrow(arrow_table).columns) == ["b", "a", "c"]
