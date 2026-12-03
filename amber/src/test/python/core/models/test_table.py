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
import pytest
import re
from pandas import RangeIndex

from core.models import PortOutput, Table, Tuple
from core.models.table import all_output_to_port_tuples, all_output_to_tuple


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


class TestAllOutputToPortTuples:
    """`all_output_to_port_tuples` tags each produced tuple with the OUTPUT
    port it targets: 0 for a bare value, `PortOutput.port` otherwise."""

    def test_a_bare_dict_goes_to_port_zero(self):
        assert list(all_output_to_port_tuples({"a": 1})) == [(Tuple({"a": 1}), 0)]

    def test_a_bare_none_goes_to_port_zero(self):
        assert list(all_output_to_port_tuples(None)) == [(None, 0)]

    def test_a_port_output_dict_goes_to_its_port(self):
        assert list(all_output_to_port_tuples(PortOutput({"a": 1}, port=1))) == [
            (Tuple({"a": 1}), 1)
        ]

    def test_every_row_of_a_wrapped_data_frame_goes_to_its_port(self):
        frame = pandas.DataFrame({"a": [1, 2, 3]})
        pairs = list(all_output_to_port_tuples(PortOutput(frame, port=2)))
        assert [port for _, port in pairs] == [2, 2, 2]
        assert [t["a"] for t, _ in pairs] == [1, 2, 3]

    def test_every_tuple_of_a_wrapped_list_goes_to_its_port(self):
        pairs = list(all_output_to_port_tuples(PortOutput([{"a": 1}, {"a": 2}], 3)))
        assert pairs == [(Tuple({"a": 1}), 3), (Tuple({"a": 2}), 3)]

    def test_a_wrapped_table_goes_to_its_port(self):
        pairs = list(all_output_to_port_tuples(PortOutput(Table([{"a": 1}]), 1)))
        assert pairs == [(Tuple({"a": 1}), 1)]

    def test_a_wrapped_empty_data_frame_yields_nothing(self):
        assert list(all_output_to_port_tuples(PortOutput(pandas.DataFrame(), 1))) == []

    def test_a_wrapped_empty_list_yields_nothing(self):
        # e.g. a UDF that collected no rejected rows on this run.
        assert list(all_output_to_port_tuples(PortOutput([], 1))) == []

    def test_a_bare_empty_list_yields_nothing(self):
        assert list(all_output_to_tuple([])) == []

    def test_a_wrapped_none_keeps_its_port(self):
        assert list(all_output_to_port_tuples(PortOutput(None, port=1))) == [(None, 1)]

    def test_a_wrapped_tuple_goes_to_its_port(self):
        tuple_ = Tuple({"a": 1})
        assert list(all_output_to_port_tuples(PortOutput(tuple_, port=1))) == [
            (tuple_, 1)
        ]

    def test_does_not_tag_the_tuple_itself(self):
        # The port travels next to the tuple, never as an attribute on it.
        ((out, _),) = all_output_to_port_tuples(PortOutput({"a": 1}, port=1))
        assert not hasattr(out, "port")
        assert out == Tuple({"a": 1})

    def test_all_output_to_tuple_unwraps_a_port_output_and_drops_the_port(self):
        assert list(all_output_to_tuple(PortOutput({"a": 1}, port=1))) == [
            Tuple({"a": 1})
        ]

    def test_all_output_to_tuple_is_unchanged_for_bare_values(self):
        assert list(all_output_to_tuple({"a": 1})) == [Tuple({"a": 1})]
        assert list(all_output_to_tuple(None)) == [None]
