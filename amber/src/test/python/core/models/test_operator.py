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

import base64
import math
import struct

import pandas
import pyarrow
import pytest

from core.models import (
    BatchOperator,
    Schema,
    SourceOperator,
    State,
    Table,
    Tuple,
    TupleOperatorV2,
)
from core.models.operator import (
    Operator,
    TableOperator,
    referenced_loop_variable_values,
    referenced_loop_variables,
)


class _ConcreteOperator(TupleOperatorV2):
    """Minimal concrete subclass; implements abstract process_tuple."""

    def process_tuple(self, tuple_, port):
        yield tuple_


class _ConcreteSource(SourceOperator):
    """Minimal concrete subclass; implements abstract produce."""

    def produce(self):
        yield None


class _ConcreteBatch(BatchOperator):
    BATCH_SIZE = 4

    def process_batch(self, batch, port):
        yield batch


class _ProducingSource(SourceOperator):
    """Source whose produce() actually emits raw (non-Tuple) records."""

    def produce(self):
        yield {"x": 1}
        yield {"x": 2}


class _TableProducingSource(SourceOperator):
    """Source whose produce() emits a whole Table in one go."""

    def produce(self):
        yield Table([Tuple({"x": 1}), Tuple({"x": 2})])


class _MixedProducingSource(SourceOperator):
    """Source whose produce() interleaves a None signal between two records."""

    def produce(self):
        yield {"x": 1}
        yield None
        yield {"x": 2}


class _NoneOutputBatch(BatchOperator):
    """Batch operator whose process_batch declines to emit anything.

    It records the Batches it is handed so a test asserting *absence* of output
    can also assert the batch actually ran.
    """

    BATCH_SIZE = 1

    def __init__(self):
        super().__init__()
        self.batches = []

    def process_batch(self, batch, port):
        self.batches.append(batch)
        yield None


class _TupleOutputBatch(BatchOperator):
    """Batch operator whose process_batch emits a non-DataFrame output."""

    BATCH_SIZE = 1

    def process_batch(self, batch, port):
        yield Tuple({"y": 42})


class _DataFrameOutputBatch(BatchOperator):
    """Batch operator whose process_batch emits a multi-row DataFrame."""

    BATCH_SIZE = 1

    def process_batch(self, batch, port):
        yield pandas.DataFrame([{"y": 1}, {"y": 2}])


class _MultiOutputBatch(BatchOperator):
    """Batch operator whose process_batch emits more than one output."""

    BATCH_SIZE = 1

    def process_batch(self, batch, port):
        yield Tuple({"y": 1})
        yield Tuple({"y": 2})


class _SpyBatch(BatchOperator):
    """Batch operator that records the rows and the port of every Batch handed
    to it, and echoes the row count back as its single output."""

    BATCH_SIZE = 2

    def __init__(self):
        super().__init__()
        self.seen = []
        self.ports = []

    def process_batch(self, batch, port):
        self.seen.append([list(row) for _, row in batch.iterrows()])
        self.ports.append(port)
        yield Tuple({"batched": len(self.seen[-1])})


def _take(iterator, limit):
    """The first `limit` items of `iterator`.

    Bounded on purpose: `BatchOperator.on_finish` loops `while` the port buffer
    is non-empty, so a mutant that stops `_process_batch` from draining that
    buffer turns it into an infinite generator. An unbounded `list()` would
    hang there instead of failing an assertion.
    """
    return [item for _, item in zip(range(limit), iterator)]


class _ConcreteTable(TableOperator):
    """Concrete subclass that records the table it received via process_table."""

    def __init__(self):
        super().__init__()
        self.received_tables = []

    def process_table(self, table, port):
        self.received_tables.append(table)
        yield None


class TestPythonTemplateDecoder:
    def test_stdlib_decoder_decodes_str_input(self):
        decoder = Operator.PythonTemplateDecoder.StdlibBase64Decoder()
        encoded = base64.b64encode(b"hello").decode("ascii")
        assert decoder.to_str(encoded) == "hello"

    def test_stdlib_decoder_accepts_bytes_input(self):
        decoder = Operator.PythonTemplateDecoder.StdlibBase64Decoder()
        encoded = base64.b64encode("中".encode("utf-8"))  # bytes
        assert decoder.to_str(encoded) == "中"

    def test_stdlib_decoder_rejects_non_utf8_bytes_strictly(self):
        # `errors='strict'` must raise; `0x80` is not a valid UTF-8 leading byte.
        decoder = Operator.PythonTemplateDecoder.StdlibBase64Decoder()
        bad = base64.b64encode(b"\x80\x81").decode("ascii")
        with pytest.raises(UnicodeDecodeError):
            decoder.to_str(bad)

    def test_default_decoder_when_none_supplied(self):
        wrapper = Operator.PythonTemplateDecoder()
        encoded = base64.b64encode(b"abc").decode("ascii")
        assert wrapper.decode(encoded) == "abc"

    def test_uses_injected_custom_decoder(self):
        class CountingDecoder:
            def __init__(self):
                self.calls = 0

            def to_str(self, data):
                self.calls += 1
                return f"decoded:{data}"

        injected = CountingDecoder()
        wrapper = Operator.PythonTemplateDecoder(decoder=injected)
        assert wrapper.decode("x") == "decoded:x"
        assert injected.calls == 1

    def test_lru_cache_reuses_results_for_repeated_inputs(self):
        # Pin: the cache short-circuits the underlying decoder so identical
        # inputs incur only one decode call. This is what makes the wrapper
        # cheap when the same template appears in many tuples.
        class CountingDecoder:
            def __init__(self):
                self.calls = 0

            def to_str(self, data):
                self.calls += 1
                return f"d{self.calls}:{data}"

        injected = CountingDecoder()
        wrapper = Operator.PythonTemplateDecoder(decoder=injected, cache_size=8)
        first = wrapper.decode("same")
        second = wrapper.decode("same")
        assert first == "d1:same"
        assert second == "d1:same"  # same cached result
        assert injected.calls == 1

    def test_lru_cache_evicts_when_size_exceeded(self):
        class CountingDecoder:
            def __init__(self):
                self.calls = 0

            def to_str(self, data):
                self.calls += 1
                return f"d{self.calls}:{data}"

        injected = CountingDecoder()
        wrapper = Operator.PythonTemplateDecoder(decoder=injected, cache_size=2)
        wrapper.decode("a")
        wrapper.decode("b")
        wrapper.decode("c")  # evicts "a"
        wrapper.decode("a")  # cache miss → re-decode
        assert injected.calls == 4


class TestIsSourceProperty:
    def test_default_is_false(self):
        op = _ConcreteOperator()
        assert op.is_source is False

    def test_setter_true_takes_effect(self):
        op = _ConcreteOperator()
        op.is_source = True
        assert op.is_source is True

    def test_setter_can_flip_back_to_false(self):
        op = _ConcreteOperator()
        op.is_source = True
        op.is_source = False
        assert op.is_source is False

    def test_source_operator_subclass_reports_is_source_true(self):
        src = _ConcreteSource()
        assert src.is_source is True


class TestOperatorDefaultMethods:
    def test_open_is_no_op(self):
        # No state to assert; verify it does not raise and returns None.
        assert _ConcreteOperator().open() is None

    def test_close_is_no_op(self):
        assert _ConcreteOperator().close() is None

    def test_process_state_returns_input_state_unchanged(self):
        # Default behavior is to forward the State to downstream operators.
        op = _ConcreteOperator()
        state = State()
        assert op.process_state(state, port=0) is state

    def test_produce_state_on_start_returns_none_by_default(self):
        assert _ConcreteOperator().produce_state_on_start(port=0) is None

    def test_produce_state_on_finish_returns_none_by_default(self):
        assert _ConcreteOperator().produce_state_on_finish(port=0) is None

    def test_default_on_finish_yields_exactly_one_none(self):
        # TupleOperatorV2.on_finish is the model-layer default hook. No in-repo
        # subclass inherits it: SourceOperator/BatchOperator/TableOperator all
        # override it, and pytexera's UDFOperatorV2 shadows it with a
        # byte-identical body of its own. So this pins the base-class contract
        # for any future direct subclass -- a generator that yields exactly one
        # None, not an empty generator and not a plain return.
        assert list(_ConcreteOperator().on_finish(port=0)) == [None]


class TestLoopVariables:
    # Inside a control block the loop variables reach an operator as state
    # messages; the runtime registers each one (register_state) right before
    # process_state, with the nesting depth its envelope carries: 0 from the
    # innermost loop around the operator, 1 from the loop around that. A state
    # no loop sent (an operator's produce_state_on_finish) travels at depth 0.

    def test_empty_until_the_runtime_registers_a_state(self):
        assert dict(_ConcreteOperator().loop_variables) == {}

    def test_holds_the_variables_a_registered_state_carries(self):
        op = _ConcreteOperator()
        op.register_state(State({"i": 2, "k": "a"}), 0)
        assert dict(op.loop_variables) == {"i": 2, "k": "a"}

    def test_a_state_that_names_no_loop_variable_leaves_them_intact(self):
        # The loop's state, then a body operator's own state from
        # produce_state_on_finish, both at depth 0: the second adds its names
        # and must not erase i (Xiaozhen's KeyError 'i' on #8642).
        op = _ConcreteOperator()
        op.register_state(State({"i": 2}), 0)
        op.register_state(State({"note": "from-body-op"}), 0)
        assert dict(op.loop_variables) == {"i": 2, "note": "from-body-op"}

    def test_two_different_values_from_the_same_depth_fail_when_read(self):
        # Xiaozhen's case on #8642: the loop's i = 0, then a body operator's
        # state carrying i = 99, both at depth 0. A JVM operator whose setting
        # refers to i fails with this message (StateReferenceBinding); a UDF
        # gets the same one when it reads i.
        op = _ConcreteOperator()
        op.register_state(State({"i": 0, "k": "a"}), 0)
        op.register_state(State({"i": 99}), 0)
        with pytest.raises(RuntimeError) as error:
            op.loop_variables["i"]
        assert str(error.value) == (
            "loop variable i got two different values in one iteration, 0 and 99: "
            "a loop's variables must not change inside its body"
        )
        for read in (
            lambda view: view.get("i"),
            lambda view: dict(view),
            lambda view: list(view.values()),
            lambda view: list(view.items()),
        ):
            with pytest.raises(RuntimeError, match="two different values"):
                read(op.loop_variables)
        # Only reading i fails: the other names read, and i is still listed.
        assert op.loop_variables["k"] == "a"
        assert "i" in op.loop_variables
        assert sorted(op.loop_variables) == ["i", "k"]
        assert len(op.loop_variables) == 2

    def test_equal_copies_from_the_same_depth_read_without_error(self):
        # Copies of one message, from several upstream workers or branches,
        # carry equal values: no conflict, as on the JVM (2 equals 2.0 there).
        op = _ConcreteOperator()
        op.register_state(State({"i": 2}), 0)
        op.register_state(State({"i": 2}), 0)
        op.register_state(State({"i": 2.0}), 0)
        assert op.loop_variables["i"] == 2
        assert dict(op.loop_variables) == {"i": 2}

    @pytest.mark.parametrize(
        "score",
        [
            pytest.param(lambda: float("nan"), id="nan"),
            pytest.param(lambda: [0.5, float("nan")], id="nan-in-a-list"),
            pytest.param(lambda: {"train": float("nan")}, id="nan-in-a-dict"),
        ],
    )
    def test_copies_that_carry_nan_read_without_error(self, score):
        # Xiaozhen's case on #9366: Loop Start sets score to NaN and feeds
        # both inputs of a two-input UDF, which registers the copy each input
        # brings. NaN never equals itself under ==. Copies off the wire hold
        # json's one NaN; here each copy holds a NaN, and a list or a dict, of
        # its own, so they cannot pass as one by identity. A copy repeats the
        # value, as the worker's own check takes it: score reads as the value
        # the copies carry.
        op = _ConcreteOperator()
        for _ in range(2):
            op.register_state(State({"score": score()}), 0)
        assert repr(op.loop_variables["score"]) == repr(score())

    @pytest.mark.parametrize(
        "earlier, later",
        [
            pytest.param(float("nan"), 0.5, id="nan-and-0.5"),
            pytest.param(0.5, float("nan"), id="0.5-and-nan"),
            pytest.param([float("nan")], [0.5], id="inside-a-list"),
        ],
    )
    def test_a_nan_and_a_number_from_the_same_depth_fail_when_read(
        self, earlier, later
    ):
        # A copy repeats a NaN, but a number is another value.
        op = _ConcreteOperator()
        op.register_state(State({"score": earlier}), 0)
        op.register_state(State({"score": later}), 0)
        with pytest.raises(RuntimeError) as error:
            op.loop_variables["score"]
        assert str(error.value) == _two_values("score", earlier, later)

    @pytest.mark.parametrize(
        "earlier, later",
        [
            pytest.param(False, 0, id="false-and-0"),
            pytest.param(True, 1, id="true-and-1"),
            pytest.param(1.0, True, id="1.0-and-true"),
            pytest.param([True], [1], id="inside-a-list"),
            pytest.param({"on": False}, {"on": 0}, id="inside-a-dict"),
        ],
    )
    def test_a_boolean_and_a_number_from_the_same_depth_fail_when_read(
        self, earlier, later
    ):
        # Python's == takes False for 0 and True for 1, but JSON and a JVM
        # operator keep a boolean apart from a number: they are two different
        # values of flag.
        op = _ConcreteOperator()
        op.register_state(State({"flag": earlier}), 0)
        op.register_state(State({"flag": later}), 0)
        with pytest.raises(RuntimeError) as error:
            op.loop_variables["flag"]
        assert str(error.value) == _two_values("flag", earlier, later)

    def test_an_inner_value_replaces_two_different_outer_ones(self):
        # The enclosing loop delivered two different values of i, then the
        # inner loop's own i arrives: the operator reads the inner one.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 1)
        op.register_state(State({"i": 2}), 1)
        op.register_state(State({"i": 5}), 0)
        assert op.loop_variables["i"] == 5

    def test_different_outer_values_after_an_inner_one_read_the_inner_one(self):
        op = _ConcreteOperator()
        op.register_state(State({"i": 5}), 0)
        op.register_state(State({"i": 1}), 1)
        op.register_state(State({"i": 2}), 1)
        assert op.loop_variables["i"] == 5

    def test_the_inner_value_wins_over_an_outer_one_that_arrives_later(self):
        # i = 1 from the outer loop, i = 5 from the inner one, then the outer
        # message again: the smallest depth wins, as a JVM operator binds it.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 1)
        assert op.loop_variables["i"] == 1, "the outer i until the inner arrives"
        op.register_state(State({"i": 5}), 0)
        op.register_state(State({"i": 1}), 1)
        assert op.loop_variables["i"] == 5

    def test_an_outer_variable_the_inner_loop_does_not_name_stays_visible(self):
        op = _ConcreteOperator()
        op.register_state(State({"i": 1, "n": 10}), 1)
        op.register_state(State({"i": 5}), 0)
        assert dict(op.loop_variables) == {"i": 5, "n": 10}

    def test_a_deeper_message_takes_over_from_an_outer_one_at_any_depth(self):
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 2)
        op.register_state(State({"i": 2}), 1)
        op.register_state(State({"i": 3}), 2)
        assert op.loop_variables["i"] == 2

    def test_registering_leaves_the_state_message_unchanged(self):
        op = _ConcreteOperator()
        first, second = State({"i": 1}), State({"note": "n"})
        op.register_state(first, 0)
        op.register_state(second, 0)
        assert first == State({"i": 1})
        assert second == State({"note": "n"})

    def test_loop_variables_are_read_only(self):
        # A UDF changes a loop variable by sending a state message, which
        # downstream operators then receive too, not by writing this view.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 0)
        with pytest.raises(TypeError):
            op.loop_variables["i"] = 2
        assert op.loop_variables["i"] == 1

    def test_registers_on_the_instance_only(self):
        # The defaults live on the class, so a registration written to the
        # class (instead of the instance) would reach every operator.
        target, bystander = _ConcreteOperator(), _ConcreteOperator()
        target.register_state(State({"i": 1}), 0)
        assert dict(bystander.loop_variables) == {}
        assert dict(_ConcreteOperator().loop_variables) == {}

    def test_a_subclass_init_that_skips_super_still_reads_and_registers(self):
        class _NoSuperInit(TupleOperatorV2):
            def __init__(self):
                pass

            def process_tuple(self, tuple_, port):
                yield tuple_

        op = _NoSuperInit()
        assert dict(op.loop_variables) == {}
        op.register_state(State({"i": 1}), 0)
        assert dict(op.loop_variables) == {"i": 1}


class TestLazyTemplateDecoder:
    def test_first_call_creates_decoder_and_caches_on_instance(self):
        op = _ConcreteOperator()
        assert not hasattr(op, "_python_template_decoder")
        op._get_template_decoder()
        assert hasattr(op, "_python_template_decoder")

    def test_subsequent_calls_reuse_the_cached_decoder(self):
        op = _ConcreteOperator()
        first = op._get_template_decoder()
        second = op._get_template_decoder()
        assert first is second

    def test_decode_python_template_delegates_to_lazy_decoder(self):
        op = _ConcreteOperator()
        encoded = base64.b64encode(b"payload").decode("ascii")
        assert op.decode_python_template(encoded) == "payload"


# The shape the backend gives a Python-generated operator's code inside a
# control block: where a text property holds `$name`, the rendered
# `self.decode_python_template('<base64 of "$name">')` is replaced by
# `self.loop_variable_text('name')`. Mirrors the sklearn trainers'
# `<name> = <type> (<value>),` hyperparameter rendering, including the lambda
# the SVC trainer emits as its boolean converter.
_GENERATED_TRAINER_TEMPLATE = """from pytexera import *

class ProcessTableOperator(UDFTableOperator):

  @overrides
  def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
    yield dict(C = float (self.loop_variable_text('c')),kernel = str (self.loop_variable_text('kernel')),probability = (lambda value: value.lower() == "true") (self.loop_variable_text('p')),)
"""


class TestLoopVariableText:
    def test_returns_the_text_of_an_int_a_float_and_a_string(self):
        op = _ConcreteOperator()
        op.register_state(State({"n": 3, "rate": 0.5, "ticker": "AAPL"}))
        assert op.loop_variable_text("n") == "3"
        assert op.loop_variable_text("rate") == "0.5"
        assert op.loop_variable_text("ticker") == "AAPL"

    def test_spells_a_boolean_as_the_jvm_binds_one(self):
        # A JVM operator's text property takes a boolean as true / false
        # (StateReferenceBinding), and so does this, not Python's True / False.
        op = _ConcreteOperator()
        op.register_state(State({"on": True, "off": False}))
        assert op.loop_variable_text("on") == "true"
        assert op.loop_variable_text("off") == "false"

    def test_a_falsy_value_is_still_carried(self):
        # Zero, False and the empty string are values the state carried, not
        # absent ones: none of them may fall into the missing-name error.
        op = _ConcreteOperator()
        op.register_state(State({"n": 0, "flag": False, "note": ""}))
        assert op.loop_variable_text("n") == "0"
        assert op.loop_variable_text("flag") == "false"
        assert op.loop_variable_text("note") == ""

    @pytest.mark.parametrize("value", [None, [1, 2], {"p": 2}, b"raw"], ids=repr)
    def test_raises_for_a_value_that_is_not_a_scalar(self, value):
        # The JVM rejects a non-scalar for a text property too, rather than
        # pass on a spelling of its own, such as Python's repr.
        op = _ConcreteOperator()
        op.register_state(State({"m": value}))
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_text("m")
        assert str(excinfo.value) == (
            f"the operator refers to loop variable $m, but its value {value!r} "
            "is not a scalar"
        )

    def test_a_value_that_looks_like_a_reference_is_returned_verbatim(self):
        # The text is the value itself; it is never resolved again.
        op = _ConcreteOperator()
        op.register_state(State({"ticker": "$AAPL", "AAPL": "not me"}))
        assert op.loop_variable_text("ticker") == "$AAPL"

    def test_a_later_state_message_replaces_a_value_it_carries(self):
        # The text is read from the value loop_variables holds when the code
        # runs, never cached: here the inner loop's message replaces the outer
        # loop's value.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 1)
        assert op.loop_variable_text("i") == "1"
        op.register_state(State({"i": 2}), 0)
        assert op.loop_variable_text("i") == "2"

    def test_a_later_state_message_without_the_name_keeps_its_value(self):
        # A loop body operator's own state (here a UDF publishing centroids)
        # reaches the operator after the loop's: it must not hide `i`.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}))
        op.register_state(State({"centroids": 3}))
        assert op.loop_variable_text("i") == "1"
        assert op.loop_variable_text("centroids") == "3"

    def test_an_inner_loops_state_shadows_the_outer_one_and_keeps_the_rest(self):
        # A nested loop's body receives the outer loop's state first (depth 1),
        # then the inner Loop Start's (depth 0), as a JVM operator does.
        op = _ConcreteOperator()
        op.register_state(State({"j": 5, "i": "outer"}), 1)
        op.register_state(State({"i": 0}), 0)
        assert op.loop_variable_text("j") == "5"
        assert op.loop_variable_text("i") == "0"

    def test_the_inner_value_wins_over_an_outer_one_that_arrives_later(self):
        # A JVM operator binds the inner loop's i even when another copy of
        # the outer message arrives after it, so the generated code reads the
        # same i.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 1)
        op.register_state(State({"i": 5}), 0)
        op.register_state(State({"i": 1}), 1)
        assert op.loop_variable_text("i") == "5"

    def test_registering_reaches_the_one_operator_only(self):
        # The defaults live on the class, so a registration written there
        # would reach every operator.
        target, bystander = _ConcreteOperator(), _ConcreteOperator()
        target.register_state(State({"i": 1}))
        assert target.loop_variable_text("i") == "1"
        with pytest.raises(RuntimeError, match="read before the iteration's state"):
            bystander.loop_variable_text("i")

    def test_raises_when_read_before_the_iterations_state_arrived(self):
        op = _ConcreteOperator()
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_text("i")
        assert str(excinfo.value) == (
            "loop variable $i is read before the iteration's state arrived"
        )

    def test_raises_for_a_name_no_state_message_carried(self):
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}))
        op.register_state(State({"k": 2}))
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_text("j")
        assert str(excinfo.value) == (
            "the operator refers to loop variable $j, but no state message carried it"
        )

    def test_an_empty_state_has_arrived_but_carries_no_name(self):
        # An empty state is a state that arrived: the missing-name error, not
        # the not-yet-arrived one.
        op = _ConcreteOperator()
        op.register_state(State())
        with pytest.raises(RuntimeError, match="no state message carried it"):
            op.loop_variable_text("i")

    def test_a_prefix_of_a_declared_name_is_not_matched(self):
        op = _ConcreteOperator()
        op.register_state(State({"items": 3}))
        with pytest.raises(RuntimeError, match=r"\$item, but no state message"):
            op.loop_variable_text("item")

    def test_an_extension_of_a_declared_name_is_not_matched(self):
        op = _ConcreteOperator()
        op.register_state(State({"item": 3}))
        with pytest.raises(RuntimeError, match=r"\$items, but no state message"):
            op.loop_variable_text("items")

    def test_names_are_case_sensitive(self):
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError, match=r"\$I, but no state message"):
            op.loop_variable_text("I")

    def test_generated_code_reads_the_iterations_value_at_run_time(self):
        # __name__ so the exec'd class's methods get a real __module__ (the
        # @overrides decorator on the generated methods inspects it).
        namespace: dict = {"__name__": "generated_trainer_operator"}
        exec(_GENERATED_TRAINER_TEMPLATE, namespace)
        op = namespace["ProcessTableOperator"]()

        # Before the iteration's state arrives, the generated call fails loud
        # instead of converting a stand-in value.
        with pytest.raises(RuntimeError, match="read before the iteration's state"):
            list(op.process_table(Table([Tuple({"a": 1})]), 0))

        op.register_state(State({"c": 2, "kernel": "rbf", "p": True}))
        # The worker binds them before the operator's first tuple.
        op.bind_loop_variables()
        (params,) = list(op.process_table(Table([Tuple({"a": 1})]), 0))
        assert params == {"C": 2.0, "kernel": "rbf", "probability": True}

        # A state message after that leaves the iteration's values as bound.
        op.register_state(State({"c": 0.25, "kernel": "linear", "p": False}))
        (params,) = list(op.process_table(Table([Tuple({"a": 1})]), 0))
        assert params == {"C": 2.0, "kernel": "rbf", "probability": True}

        # The next iteration runs on a fresh worker, which binds its own.
        op = namespace["ProcessTableOperator"]()
        op.register_state(State({"c": 0.25, "kernel": "linear", "p": False}))
        op.bind_loop_variables()
        (params,) = list(op.process_table(Table([Tuple({"a": 1})]), 0))
        assert params == {"C": 0.25, "kernel": "linear", "probability": False}


class TestBindLoopVariables:
    # The paper (sec. 5): an operator binds its properties immediately before
    # its first tuple, and they stay fixed for the iteration; UDF code still
    # reads the values that arrive later. A JVM operator does the same
    # (OperatorExecutor.bindStateReferences).

    def test_a_state_after_binding_changes_loop_variables_but_not_the_text(self):
        # The outer loop's i, then the operator's first tuple, then a deeper
        # i (a body UDF's produce_state_on_finish): a JVM operator keeps 1.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 1)
        op.bind_loop_variables()
        op.register_state(State({"i": 5}), 0)
        assert op.loop_variable_text("i") == "1"
        assert op.loop_variables == {"i": 5}

    def test_binding_again_keeps_the_first_values(self):
        # The worker binds before every tuple and on every finishing port;
        # only the first call takes the values.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}))
        op.bind_loop_variables()
        op.register_state(State({"i": 2}))
        op.bind_loop_variables()
        assert op.loop_variable_text("i") == "1"

    def test_binds_the_inner_value_when_the_outer_one_arrives_again_first(self):
        # Xiaozhen's order on #8671 (outer, inner, outer again), all before
        # the first tuple: the bound i is the inner one, as on the JVM.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}), 1)
        op.register_state(State({"i": 5}), 0)
        op.register_state(State({"i": 1}), 1)
        op.bind_loop_variables()
        assert op.loop_variable_text("i") == "5"

    def test_a_name_that_arrives_only_after_binding_is_missing(self):
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}))
        op.bind_loop_variables()
        op.register_state(State({"j": 2}))
        assert op.loop_variables["j"] == 2
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_text("j")
        # Bound at the first tuple, or when an input ended before any tuple.
        assert str(excinfo.value) == (
            "the operator refers to loop variable $j, but no state message "
            "carried it before the operator's first tuple or the end of an input"
        )

    def test_binding_before_any_state_binds_no_values(self):
        # Bound with nothing received (no state came before the first tuple,
        # or a source), the name is missing, not yet to arrive, and a later
        # state cannot supply it.
        op = _ConcreteOperator()
        op.bind_loop_variables()
        with pytest.raises(RuntimeError, match="before the operator's first tuple"):
            op.loop_variable_text("i")
        op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError, match="before the operator's first tuple"):
            op.loop_variable_text("i")

    def test_binding_reaches_the_one_operator_only(self):
        # The defaults live on the class, so a binding written there would
        # reach every operator.
        target, bystander = _ConcreteOperator(), _ConcreteOperator()
        for op in (target, bystander):
            op.register_state(State({"i": 1}), 1)
        target.bind_loop_variables()
        for op in (target, bystander):
            op.register_state(State({"i": 2}), 0)
        assert target.loop_variable_text("i") == "1"
        assert bystander.loop_variable_text("i") == "2"


def _missing(name: str) -> str:
    """The error for a required loop variable that no state carried in time."""
    return (
        f"the operator refers to loop variable ${name}, but no state message "
        "carried it before the operator's first tuple or the end of an input"
    )


# The shape of a generated table operator's code whose text property refers to
# $t, read only when its input has rows, as Line Chart reads its axis title.
_GENERATED_CHART_TEMPLATE = """from pytexera import *

class ProcessTableOperator(UDFTableOperator):

    @overrides
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        if table.empty:
            yield {"html-content": "input table is empty"}
            return
        yield {"html-content": self.loop_variable_text('t')}
"""


class TestRequiredLoopVariables:
    # The paper (sec. 5): an operator reports an error if a required value is
    # missing at its first tuple, on any input, whether or not its code reads
    # the value then. A JVM operator's binding fails there, naming each
    # property no state message could write (StateReferenceBinding.bind).

    def test_binding_fails_for_a_required_variable_no_state_carried(self):
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _missing("t")

    def test_binding_fails_when_no_state_arrived_at_all(self):
        # A source, or a body operator whose first tuple came before any state.
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _missing("t")

    def test_binding_names_every_variable_it_cannot_take_in_one_error(self):
        # As the JVM's binding does, in order, joined by "; ": a missing name,
        # and values a text property refuses (a list, an integer past 64 bits).
        op = _ConcreteOperator()
        op.require_loop_variables(["m", "big", "t", "i"])
        op.register_state(State({"i": 1, "m": [1, 2], "big": 2**64}))
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == "; ".join(
            [
                "the operator refers to loop variable $m, but its value [1, 2] "
                "is not a scalar",
                "the operator refers to loop variable $big, but its value "
                "18446744073709551616 does not fit in the 64-bit integer a JVM "
                "operator reads it as",
                _missing("t"),
            ]
        )

    def test_a_failed_binding_binds_nothing_and_the_next_one_can_succeed(self):
        # As on the JVM, the values stay unbound after a failed binding: the
        # text still reads every state, and the next binding, before the next
        # tuple, takes the values once every required one has arrived. Each
        # later state comes from a more deeply nested loop, so it replaces the
        # values.
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        op.register_state(State({"i": 1, "t": [1]}), 2)
        with pytest.raises(RuntimeError, match="is not a scalar"):
            op.bind_loop_variables()
        op.register_state(State({"i": 2, "t": "x"}), 1)
        assert op.loop_variable_text("i") == "2"
        op.bind_loop_variables()
        op.register_state(State({"i": 3, "t": "y"}), 0)
        assert op.loop_variable_text("i") == "2"
        assert op.loop_variable_text("t") == "x"

    def test_only_the_required_variables_need_to_arrive(self):
        # A loop variable no property refers to is UDF code's to read, if it
        # comes at all: binding does not wait for it.
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        op.register_state(State({"t": "x"}))
        op.bind_loop_variables()
        assert op.loop_variable_text("t") == "x"
        with pytest.raises(RuntimeError, match=r"\$i, but no state message"):
            op.loop_variable_text("i")

    def test_requiring_reaches_the_one_operator_only(self):
        # The default lives on the class, so a requirement written there would
        # reach every operator.
        target, bystander = _ConcreteOperator(), _ConcreteOperator()
        target.require_loop_variables(["t"])
        for op in (target, bystander):
            op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError, match=r"\$t, but no state message"):
            target.bind_loop_variables()
        bystander.bind_loop_variables()
        assert bystander.loop_variable_text("i") == "1"

    def test_generated_code_that_skips_its_read_still_fails_at_binding(self):
        # An empty input takes the chart's early return, which never reads $t;
        # the binding before it reports the missing value all the same.
        namespace: dict = {"__name__": "generated_chart_operator"}
        exec(_GENERATED_CHART_TEMPLATE, namespace)
        op = namespace["ProcessTableOperator"]()
        op.require_loop_variables(["t"])
        op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _missing("t")


def _two_values(name: str, earlier, later) -> str:
    """The error for reading a loop variable that got two different values."""
    return (
        f"loop variable {name} got two different values in one iteration, "
        f"{earlier} and {later}: a loop's variables must not change inside its body"
    )


# The shape of a generated operator's code whose text properties refer to $k
# only.
_GENERATED_K_TEMPLATE = """from pytexera import *

class ProcessTupleOperator(UDFOperatorV2):

    @overrides
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield {"k": self.loop_variable_text('k')}
"""


class TestTwoValuesOfOneNameAtBinding:
    # Reading a name that got two different values from the depth it is held
    # at fails (TestLoopVariables), and a JVM operator fails only for a name
    # its setting refers to (StateReferenceBinding). So binding fails only for
    # a required name, and the bound values keep the two: the other names
    # read, and reading that name fails.

    def test_an_operator_whose_code_reads_only_k_binds_and_reads_k(self):
        namespace: dict = {"__name__": "generated_k_operator"}
        exec(_GENERATED_K_TEMPLATE, namespace)
        op = namespace["ProcessTupleOperator"]()
        # What the executor manager requires for this code.
        op.require_loop_variables(referenced_loop_variables(_GENERATED_K_TEMPLATE))
        op.register_state(State({"i": 0, "k": "a"}), 0)
        op.register_state(State({"i": 99}), 0)
        op.bind_loop_variables()
        assert list(op.process_tuple(Tuple({"x": 1}), 0)) == [{"k": "a"}]

    def test_binding_fails_for_a_required_variable_with_two_values(self):
        # In the one error, in order, beside a refused and a missing value.
        op = _ConcreteOperator()
        op.require_loop_variables(["i", "m", "t"])
        op.register_state(State({"i": 0, "m": [1, 2]}), 0)
        op.register_state(State({"i": 99}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == "; ".join(
            [
                _two_values("i", 0, 99),
                "the operator refers to loop variable $m, but its value [1, 2] "
                "is not a scalar",
                _missing("t"),
            ]
        )

    def test_the_text_of_a_variable_with_two_values_at_binding_fails(self):
        # Bound with i's two values (its properties refer to k only), the
        # operator fails where its code reads i, and still does after a deeper
        # i arrives, as the bound values stay as they were.
        op = _ConcreteOperator()
        op.require_loop_variables(["k"])
        op.register_state(State({"i": 1, "k": "a"}), 1)
        op.register_state(State({"i": 2}), 1)
        op.bind_loop_variables()
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_text("i")
        assert str(excinfo.value) == _two_values("i", 1, 2)
        assert op.loop_variable_text("k") == "a"
        op.register_state(State({"i": 5}), 0)
        assert op.loop_variables["i"] == 5
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_text("i")
        assert str(excinfo.value) == _two_values("i", 1, 2)

    def test_a_deeper_value_before_binding_replaces_the_two_values(self):
        op = _ConcreteOperator()
        op.require_loop_variables(["i"])
        op.register_state(State({"i": 1}), 1)
        op.register_state(State({"i": 2}), 1)
        op.register_state(State({"i": 5}), 0)
        op.bind_loop_variables()
        assert op.loop_variable_text("i") == "5"


# Generated on the JVM, JDK 17 as the engine's images run it: each value's JSON
# as pyamber's State.to_json writes it, read by the JVM's State.fromJson, then
# turned to text as a JVM operator's text property binds it (value.toString in
# StateReferenceBinding).
_JVM_TEXT_OF_JSON = [
    ("0", "0"),
    ("1", "1"),
    ("-1", "-1"),
    ("42", "42"),
    ("2147483648", "2147483648"),
    ("9007199254740993", "9007199254740993"),
    ("9223372036854775807", "9223372036854775807"),
    ("-9223372036854775808", "-9223372036854775808"),
    ("0.0", "0.0"),
    ("-0.0", "-0.0"),
    ("1.0", "1.0"),
    ("-2.5", "-2.5"),
    ("100.0", "100.0"),
    ("1200.0", "1200.0"),
    ("123.0", "123.0"),
    ("123.456", "123.456"),
    ("0.1", "0.1"),
    ("0.3333333333333333", "0.3333333333333333"),
    ("4.35", "4.35"),
    ("0.001", "0.001"),
    ("0.0009999999999999998", "9.999999999999998E-4"),
    ("0.00099", "9.9E-4"),
    ("0.0005", "5.0E-4"),
    ("-1.5e-05", "-1.5E-5"),
    ("1e-07", "1.0E-7"),
    ("1234567.0", "1234567.0"),
    ("9999999.999999998", "9999999.999999998"),
    ("10000000.0", "1.0E7"),
    ("10000000.5", "1.00000005E7"),
    ("12345678.9", "1.23456789E7"),
    ("1e+16", "1.0E16"),
    ("1e+21", "1.0E21"),
    ("9007199254740992.0", "9.007199254740992E15"),
    ("1.7976931348623157e+308", "1.7976931348623157E308"),
    ("2.2250738585072014e-308", "2.2250738585072014E-308"),
    ("1e-320", "1.0E-320"),
    ("1.5e+300", "1.5E300"),
    ("true", "true"),
    ("false", "false"),
    ('"AAPL"', "AAPL"),
    ('""', ""),
    ('" padded "', " padded "),
    ('"\\u4f60\\u597d \\ud83d\\udc4b"', "你好 👋"),
    ('"1e7"', "1e7"),
    ('"true"', "true"),
    ('"line\\nbreak"', "line\nbreak"),
]

# Doubles JDK 17 spells with other digits than the fewest that read back as the
# value (JDK-4511638, fixed in JDK 19): (JSON, JDK 17's text, pyamber's text).
_JDK_17_OTHER_DIGITS = [
    ("1e+23", "9.999999999999999E22", "1.0E23"),
    ("2e+23", "1.9999999999999998E23", "2.0E23"),
    ("2.82879384806159e+17", "2.82879384806159008E17", "2.82879384806159E17"),
    ("5.960464477539063e-08", "5.9604644775390625E-8", "5.960464477539063E-8"),
    ("5e-324", "4.9E-324", "5.0E-324"),
]

# Integers past 64 bits: (JSON, the wrapped long the JVM reads).
_JVM_WRAPPED_INTEGERS = [
    ("9223372036854775808", "-9223372036854775808"),
    ("-9223372036854775809", "9223372036854775807"),
    ("18446744073709551616", "0"),
    ("100000000000000000000", "7766279631452241920"),
]


def _received(json_value: str) -> _ConcreteOperator:
    """An operator that received a state carrying `v` as this JSON."""
    op = _ConcreteOperator()
    op.register_state(State.from_json('{"v":' + json_value + "}"))
    return op


class TestLoopVariableTextParity:
    def test_spells_each_value_as_a_jvm_operators_text_property_binds_it(self):
        texts = [
            (json, _received(json).loop_variable_text("v"))
            for json, _ in _JVM_TEXT_OF_JSON
        ]
        assert texts == _JVM_TEXT_OF_JSON

    @pytest.mark.parametrize("json_value, jdk_17, text", _JDK_17_OTHER_DIGITS)
    def test_a_double_jdk_17_spells_otherwise_keeps_the_fewest_digits(
        self, json_value, jdk_17, text
    ):
        # Java's notation over Python's shortest digits: the text JDK 19 and
        # later print, and the same double JDK 17's text reads back as.
        assert _received(json_value).loop_variable_text("v") == text
        assert float(text) == float(jdk_17) == float(json_value)

    @pytest.mark.parametrize("json_value, jvm_long", _JVM_WRAPPED_INTEGERS)
    def test_refuses_an_integer_a_jvm_operator_reads_as_another(
        self, json_value, jvm_long
    ):
        # The JVM's State.fromJson keeps an integer as a 64-bit long, so it
        # reads this one wrapped, as jvm_long; refusing it keeps the generated
        # code from reading another number than a JVM operator.
        with pytest.raises(RuntimeError) as excinfo:
            _received(json_value).loop_variable_text("v")
        assert str(excinfo.value) == (
            f"the operator refers to loop variable $v, but its value {json_value} "
            "does not fit in the 64-bit integer a JVM operator reads it as"
        )

    @pytest.mark.parametrize(
        "json_value, text",
        [("NaN", "NaN"), ("Infinity", "Infinity"), ("-Infinity", "-Infinity")],
    )
    def test_spells_nan_and_infinity_as_java_does(self, json_value, text):
        # The JVM's State.fromJson rejects such a message (Jackson's default),
        # so no JVM operator reads one; the text is Double.toString's.
        assert _received(json_value).loop_variable_text("v") == text


# The shape the backend gives a Python-generated operator's code inside a
# control block where a numeric or boolean property holds `$name`: the value
# it wrote into the code is replaced by
# `self.loop_variable_value('<name>', '<kind>')`. Mirrors the 2D histogram's
# `nbinsx=$xBins,` rendering, with a number and a boolean keyword beside it.
_GENERATED_HISTOGRAM_TEMPLATE = """from pytexera import *

class ProcessTableOperator(UDFTableOperator):

    @overrides
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        yield dict(
            nbinsx=self.loop_variable_value('n', 'integer'),
            nbinsy=self.loop_variable_value('n', 'integer'),
            opacity=self.loop_variable_value('alpha', 'number'),
            text_auto=self.loop_variable_value('labels', 'boolean')
        )
"""


class TestLoopVariableValue:
    @staticmethod
    def _read(value, kind):
        op = _ConcreteOperator()
        op.register_state(State({"v": value}))
        return op.loop_variable_value("v", kind)

    @staticmethod
    def _rejection(value, kind):
        op = _ConcreteOperator()
        op.register_state(State({"v": value}))
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_value("v", kind)
        return str(excinfo.value)

    @pytest.mark.parametrize("kind", ["integer", "long"])
    @pytest.mark.parametrize(
        "value, expected",
        [
            (3, 3),
            (-7, -7),
            (0, 0),
            # An integral float, as BigDecimal("3.0").longValueExact() takes it,
            # including one Python spells with an exponent (1e+09).
            (3.0, 3),
            (1e9, 10**9),
            ("42", 42),
            (" 42 ", 42),
            ("-5", -5),
            ("+5", 5),
            ("4.2e1", 42),
            # The bounds of a 32-bit int.
            (2**31 - 1, 2**31 - 1),
            (-(2**31), -(2**31)),
        ],
        ids=repr,
    )
    def test_an_integer_is_read_from_every_scalar_that_holds_one(
        self, value, expected, kind
    ):
        result = self._read(value, kind)
        assert result == expected
        assert type(result) is int

    @pytest.mark.parametrize(
        "value, expected",
        [
            (1e16, 10**16),
            ("3000000000", 3 * 10**9),
            (2**31, 2**31),
            (-(2**31) - 1, -(2**31) - 1),
            (2**63 - 1, 2**63 - 1),
            (-(2**63), -(2**63)),
        ],
        ids=repr,
    )
    def test_a_long_holds_a_whole_number_past_32_bits(self, value, expected):
        # A JVM long property takes what BigDecimal.longValueExact() reads.
        assert self._read(value, "long") == expected

    @pytest.mark.parametrize(
        "value",
        [2**31, -(2**31) - 1, "3000000000", "-2147483649", 1e16, 2**63 - 1],
        ids=repr,
    )
    def test_an_integer_refuses_a_whole_number_past_32_bits(self, value):
        # A JVM int or Integer property refuses it too, after the coercion
        # (Jackson: "out of range of int").
        assert self._rejection(value, "integer") == (
            f"the operator refers to loop variable $v, but its value {value!r} "
            "does not fit its property, a 32-bit integer"
        )

    @pytest.mark.parametrize("kind", ["integer", "long"])
    @pytest.mark.parametrize(
        "value",
        [
            # Not integral.
            3.5,
            "2.5",
            # Outside a signed 64-bit long, which longValueExact rejects.
            "9223372036854775808",
            "-9223372036854775809",
            1e20,
            # Not a number at all, or not a finite one.
            "abc",
            "",
            "inf",
            "nan",
            "snan",
            "Infinity",
            float("inf"),
            # A boolean is spelled true / false first, as the JVM spells it,
            # so it is no integer even though Python's bool is an int.
            True,
            False,
        ],
        ids=repr,
    )
    def test_an_integer_rejects_what_the_jvm_rejects(self, value, kind):
        assert self._rejection(value, kind) == (
            f"the operator refers to loop variable $v, but its value {value!r} "
            "is not an integer"
        )

    @pytest.mark.parametrize(
        "value, expected",
        [
            (0.25, 0.25),
            (0.0, 0.0),
            (3, 3.0),
            ("2.5", 2.5),
            (" 7.5 ", 7.5),
            ("1e-3", 0.001),
            ("-.5", -0.5),
            ("1.", 1.0),
            ("Infinity", math.inf),
            ("-Infinity", -math.inf),
            (float("inf"), math.inf),
            ("9223372036854775808", float(2**63)),
        ],
        ids=repr,
    )
    def test_a_number_is_read_from_every_scalar_that_holds_one(self, value, expected):
        result = self._read(value, "number")
        assert result == expected
        assert type(result) is float

    @pytest.mark.parametrize("value", ["NaN", "+NaN", float("nan")], ids=repr)
    def test_a_number_is_nan_where_the_jvm_reads_nan(self, value):
        assert math.isnan(self._read(value, "number"))

    @pytest.mark.parametrize(
        "value",
        [
            "abc",
            "",
            "1.2.3",
            True,
            False,
        ],
        ids=repr,
    )
    def test_a_number_rejects_what_the_jvm_rejects(self, value):
        assert self._rejection(value, "number") == (
            f"the operator refers to loop variable $v, but its value {value!r} "
            "is not a number"
        )

    @pytest.mark.parametrize(
        "value, expected",
        [
            (True, True),
            (False, False),
            ("true", True),
            ("false", False),
            # Any case, around spaces, as the JVM trims the text (String.trim)
            # and reads it (Scala's toBooleanOption).
            ("TRUE", True),
            ("False", False),
            ("tRuE", True),
            (" true ", True),
        ],
        ids=repr,
    )
    def test_a_boolean_is_read_from_every_scalar_that_holds_one(self, value, expected):
        assert self._read(value, "boolean") is expected

    @pytest.mark.parametrize("value", [1, 0, 1.0, "1", "0", "yes", "t", ""], ids=repr)
    def test_a_boolean_rejects_what_the_jvm_rejects(self, value):
        # 1 and 0 are no booleans to the JVM's toBooleanOption, so neither
        # are they here.
        assert self._rejection(value, "boolean") == (
            f"the operator refers to loop variable $v, but its value {value!r} "
            "is not a boolean"
        )

    @pytest.mark.parametrize("kind", ["integer", "long", "number", "boolean"])
    @pytest.mark.parametrize("value", [None, [1, 2], {"p": 2}, b"raw"], ids=repr)
    def test_raises_for_a_value_that_is_not_a_scalar(self, value, kind):
        assert self._rejection(value, kind) == (
            f"the operator refers to loop variable $v, but its value {value!r} "
            "is not a scalar"
        )

    @pytest.mark.parametrize("kind", ["string", "Integer", "int", "double", ""])
    def test_raises_for_a_kind_the_backend_never_writes(self, kind):
        op = _ConcreteOperator()
        op.register_state(State({"v": 3}))
        with pytest.raises(ValueError, match="cannot be read as"):
            op.loop_variable_value("v", kind)

    def test_an_unknown_kind_is_reported_before_the_state_is_read(self):
        # The kind is the generated code's own mistake, so it is reported
        # whether or not a state has arrived.
        with pytest.raises(ValueError, match="cannot be read as 'int'"):
            _ConcreteOperator().loop_variable_value("v", "int")

    @pytest.mark.parametrize("kind", ["integer", "long", "number", "boolean"])
    def test_raises_when_read_before_the_iterations_state_arrived(self, kind):
        with pytest.raises(RuntimeError) as excinfo:
            _ConcreteOperator().loop_variable_value("n", kind)
        assert str(excinfo.value) == (
            "loop variable $n is read before the iteration's state arrived"
        )

    @pytest.mark.parametrize("kind", ["integer", "long", "number", "boolean"])
    def test_raises_for_a_name_no_state_message_carried(self, kind):
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_value("n", kind)
        assert str(excinfo.value) == (
            "the operator refers to loop variable $n, but no state message carried it"
        )

    def test_a_later_state_message_wins_and_an_earlier_name_is_kept(self):
        # The later state comes from a more deeply nested loop, so it replaces
        # the value it carries.
        op = _ConcreteOperator()
        op.register_state(State({"n": 3, "on": True, "rate": 0.5}), 1)
        op.register_state(State({"n": 5, "centroids": "2"}), 0)
        assert op.loop_variable_value("n", "integer") == 5
        assert op.loop_variable_value("on", "boolean") is True
        assert op.loop_variable_value("rate", "number") == 0.5
        assert op.loop_variable_value("centroids", "integer") == 2

    def test_reads_the_values_bound_at_the_first_tuple(self):
        # The outer loop's values, then the operator's first tuple, then deeper
        # ones (a body UDF's produce_state_on_finish): a JVM operator's numeric
        # and boolean properties keep the first ones, and so does this.
        op = _ConcreteOperator()
        op.register_state(State({"n": 3, "on": True, "rate": 0.5}), 1)
        op.bind_loop_variables()
        op.register_state(State({"n": 5, "on": False, "rate": 2.5}), 0)
        assert op.loop_variable_value("n", "integer") == 3
        assert op.loop_variable_value("on", "boolean") is True
        assert op.loop_variable_value("rate", "number") == 0.5
        assert op.loop_variables == {"n": 5, "on": False, "rate": 2.5}

    @pytest.mark.parametrize("kind", ["integer", "long", "number", "boolean"])
    def test_a_name_that_arrives_only_after_binding_is_missing(self, kind):
        op = _ConcreteOperator()
        op.register_state(State({"i": 1}))
        op.bind_loop_variables()
        op.register_state(State({"n": 2}))
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_value("n", kind)
        assert str(excinfo.value) == (
            "the operator refers to loop variable $n, but no state message "
            "carried it before the operator's first tuple or the end of an input"
        )

    def test_names_the_bound_value_it_cannot_read(self):
        # The value it cannot read is the bound one, not one that came later.
        op = _ConcreteOperator()
        op.register_state(State({"n": "abc"}), 1)
        op.bind_loop_variables()
        op.register_state(State({"n": 5}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_value("n", "integer")
        assert str(excinfo.value) == (
            "the operator refers to loop variable $n, but its value 'abc' "
            "is not an integer"
        )

    def test_generated_code_reads_the_iterations_value_at_run_time(self):
        # __name__ so the exec'd class's methods get a real __module__ (the
        # @overrides decorator on the generated methods inspects it).
        namespace: dict = {"__name__": "generated_histogram_operator"}
        exec(_GENERATED_HISTOGRAM_TEMPLATE, namespace)
        op = namespace["ProcessTableOperator"]()

        # Before the iteration's state arrives, the generated call fails loud
        # instead of running on the value the backend generated the code with.
        with pytest.raises(RuntimeError, match="read before the iteration's state"):
            list(op.process_table(Table([Tuple({"a": 1})]), 0))

        op.register_state(State({"n": 3, "alpha": 0.25, "labels": True}))
        # The worker binds them before the operator's first tuple.
        op.bind_loop_variables()
        (params,) = list(op.process_table(Table([Tuple({"a": 1})]), 0))
        assert params == {"nbinsx": 3, "nbinsy": 3, "opacity": 0.25, "text_auto": True}

        # A state message after that leaves the iteration's values as bound.
        op.register_state(State({"n": "90", "alpha": 2, "labels": "false"}))
        (params,) = list(op.process_table(Table([Tuple({"a": 1})]), 0))
        assert params == {"nbinsx": 3, "nbinsy": 3, "opacity": 0.25, "text_auto": True}

        # The next iteration runs on a fresh worker, which binds its own, and
        # its values are converted to the kind the code asks for.
        op = namespace["ProcessTableOperator"]()
        op.register_state(State({"n": "90", "alpha": 2, "labels": "false"}))
        op.bind_loop_variables()
        (params,) = list(op.process_table(Table([Tuple({"a": 1})]), 0))
        assert params == {
            "nbinsx": 90,
            "nbinsy": 90,
            "opacity": 2.0,
            "text_auto": False,
        }
        assert [type(v) for v in params.values()] == [int, int, float, bool]


class TestRequiredLoopVariableValues:
    # As TestRequiredLoopVariables, for a numeric or boolean property: a JVM
    # operator's binding fails for a value that does not fit its property,
    # whenever the message carrying it arrived (StateReferenceBinding.write
    # notes it, bind reports it), and so binding fails here, not the read.

    def test_binding_fails_for_a_required_value_no_state_carried(self):
        op = _ConcreteOperator()
        op.require_loop_variable_values([("n", "integer")])
        op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _missing("n")

    @pytest.mark.parametrize(
        "kind, value, problem",
        [
            ("integer", "abc", "is not an integer"),
            ("integer", 3000000000, "does not fit its property, a 32-bit integer"),
            ("long", 2.5, "is not an integer"),
            ("number", "1_000", "is not a number"),
            ("boolean", 1, "is not a boolean"),
        ],
        ids=repr,
    )
    def test_binding_fails_for_a_value_its_property_cannot_take(
        self, kind, value, problem
    ):
        # The read would fail the same way, but only when the code runs it.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("v", kind)])
        op.register_state(State({"v": value}))
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == (
            f"the operator refers to loop variable $v, but its value {value!r} {problem}"
        )

    def test_binding_names_the_texts_then_the_values_it_cannot_take(self):
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        op.require_loop_variable_values([("a", "boolean"), ("n", "integer")])
        op.register_state(State({"n": "x", "a": True}))
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == "; ".join(
            [
                _missing("t"),
                "the operator refers to loop variable $n, but its value 'x' "
                "is not an integer",
            ]
        )

    def test_binding_names_a_value_two_kinds_refuse_once_for_each_kind(self):
        # Each refusal says what its property takes, so both are named.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("v", "integer"), ("v", "number")])
        op.register_state(State({"v": "x"}))
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == "; ".join(
            [
                "the operator refers to loop variable $v, but its value 'x' "
                "is not an integer",
                "the operator refers to loop variable $v, but its value 'x' "
                "is not a number",
            ]
        )

    def test_a_failed_binding_binds_nothing_and_the_next_one_can_succeed(self):
        # Each later state comes from a more deeply nested loop, so it replaces
        # the value.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("n", "integer")])
        op.register_state(State({"n": "x"}), 2)
        with pytest.raises(RuntimeError, match="is not an integer"):
            op.bind_loop_variables()
        op.register_state(State({"n": "7"}), 1)
        op.bind_loop_variables()
        op.register_state(State({"n": 9}), 0)
        assert op.loop_variable_value("n", "integer") == 7

    def test_requiring_values_reaches_the_one_operator_only(self):
        target, bystander = _ConcreteOperator(), _ConcreteOperator()
        target.require_loop_variable_values([("n", "integer")])
        for op in (target, bystander):
            op.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError, match=r"\$n, but no state message"):
            target.bind_loop_variables()
        bystander.bind_loop_variables()


# The shape of a generated operator's code whose numeric properties refer to $n
# only.
_GENERATED_N_TEMPLATE = """from pytexera import *

class ProcessTupleOperator(UDFOperatorV2):

    @overrides
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield {"n": self.loop_variable_value('n', 'integer')}
"""


# The shape of a generated operator's code whose properties refer to $n three
# ways: an integer property, a number one and a text one.
_GENERATED_N_THREE_WAYS_TEMPLATE = """from pytexera import *

class ProcessTupleOperator(UDFOperatorV2):

    @overrides
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield {
            "bins": self.loop_variable_value('n', 'integer'),
            "width": self.loop_variable_value('n', 'number'),
            "title": self.loop_variable_text('n'),
        }
"""


class TestTwoValuesOfOneNameAsAValue:
    # As TestTwoValuesOfOneNameAtBinding, for a numeric or boolean property:
    # binding fails only for a required name that got two different values,
    # and the bound values keep the two, so the other names read and convert,
    # and reading that name fails, as any kind. A JVM operator fails for the
    # two values before it converts either (StateReferenceBinding.write), so
    # that error comes before the kind's. It fails once for the name, however
    # many of its properties refer to it, so binding names the two values
    # once.

    def test_an_operator_whose_code_reads_only_n_binds_and_converts_n(self):
        namespace: dict = {"__name__": "generated_n_operator"}
        exec(_GENERATED_N_TEMPLATE, namespace)
        op = namespace["ProcessTupleOperator"]()
        # What the executor manager requires for this code.
        op.require_loop_variable_values(
            referenced_loop_variable_values(_GENERATED_N_TEMPLATE)
        )
        op.register_state(State({"i": 0, "n": "3"}), 0)
        op.register_state(State({"i": 99}), 0)
        op.bind_loop_variables()
        assert list(op.process_tuple(Tuple({"x": 1}), 0)) == [{"n": 3}]

    def test_binding_fails_for_a_required_value_with_two_values(self):
        # In the one error, in order, after the texts and beside a refused and
        # a missing value.
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        op.require_loop_variable_values(
            [("i", "integer"), ("m", "number"), ("b", "boolean")]
        )
        op.register_state(State({"i": 0, "m": "x"}), 0)
        op.register_state(State({"i": 99}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == "; ".join(
            [
                _missing("t"),
                _two_values("i", 0, 99),
                "the operator refers to loop variable $m, but its value 'x' "
                "is not a number",
                _missing("b"),
            ]
        )

    @pytest.mark.parametrize(
        "kind, earlier, later",
        [
            ("integer", 1, 3000000000),
            ("integer", "a", "b"),
            ("long", 1, 2),
            ("number", 0.5, 2.5),
            ("number", "a", "b"),
            ("boolean", True, False),
            ("boolean", 1, 0),
        ],
        ids=repr,
    )
    def test_binding_names_the_two_values_whether_or_not_they_fit(
        self, kind, earlier, later
    ):
        op = _ConcreteOperator()
        op.require_loop_variable_values([("v", kind)])
        op.register_state(State({"v": earlier}), 0)
        op.register_state(State({"v": later}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _two_values("v", earlier, later)

    def test_an_operator_whose_code_reads_n_three_ways_names_its_two_values_once(self):
        # Once a deeper value replaces the two, the code reads it all three
        # ways.
        namespace: dict = {"__name__": "generated_n_three_ways_operator"}
        exec(_GENERATED_N_THREE_WAYS_TEMPLATE, namespace)
        op = namespace["ProcessTupleOperator"]()
        # What the executor manager requires for this code.
        op.require_loop_variables(
            referenced_loop_variables(_GENERATED_N_THREE_WAYS_TEMPLATE)
        )
        op.require_loop_variable_values(
            referenced_loop_variable_values(_GENERATED_N_THREE_WAYS_TEMPLATE)
        )
        op.register_state(State({"n": 3}), 1)
        op.register_state(State({"n": 4}), 1)
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _two_values("n", 3, 4)
        op.register_state(State({"n": 5}), 0)
        op.bind_loop_variables()
        assert list(op.process_tuple(Tuple({"x": 1}), 0)) == [
            {"bins": 5, "width": 5.0, "title": "5"}
        ]

    @pytest.mark.parametrize(
        "texts, values",
        [
            (["n"], [("n", "boolean")]),
            ([], [("n", "integer"), ("n", "long")]),
            (
                ["n"],
                [("n", "integer"), ("n", "long"), ("n", "number"), ("n", "boolean")],
            ),
        ],
        ids=repr,
    )
    def test_binding_names_the_two_values_once_for_all_the_reads_of_the_name(
        self, texts, values
    ):
        # As a text and as a value, and as several kinds.
        op = _ConcreteOperator()
        op.require_loop_variables(texts)
        op.require_loop_variable_values(values)
        op.register_state(State({"n": "a"}), 0)
        op.register_state(State({"n": "b"}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _two_values("n", "a", "b")

    def test_binding_names_each_name_with_two_values_once_where_first_read(self):
        # In the one error, in order, beside a missing and a refused value,
        # which are named as before.
        op = _ConcreteOperator()
        op.require_loop_variables(["a", "n"])
        op.require_loop_variable_values(
            [
                ("n", "integer"),
                ("b", "number"),
                ("m", "integer"),
                ("n", "number"),
                ("m", "long"),
            ]
        )
        op.register_state(State({"n": 3, "b": "x", "m": 1}), 0)
        op.register_state(State({"n": 4, "m": 2}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == "; ".join(
            [
                _missing("a"),
                _two_values("n", 3, 4),
                "the operator refers to loop variable $b, but its value 'x' "
                "is not a number",
                _two_values("m", 1, 2),
            ]
        )

    @pytest.mark.parametrize("kind", ["integer", "long", "number", "boolean"])
    def test_the_value_of_a_variable_with_two_values_at_binding_fails(self, kind):
        # Bound with i's two values (its properties refer to k only), the
        # operator fails where its code reads i, and still does after a deeper
        # i arrives, as the bound values stay as they were.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("k", "integer")])
        op.register_state(State({"i": 1, "k": "4"}), 1)
        op.register_state(State({"i": 0}), 1)
        op.bind_loop_variables()
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_value("i", kind)
        assert str(excinfo.value) == _two_values("i", 1, 0)
        assert op.loop_variable_value("k", "integer") == 4
        op.register_state(State({"i": 5}), 0)
        assert op.loop_variables["i"] == 5
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_value("i", kind)
        assert str(excinfo.value) == _two_values("i", 1, 0)

    def test_the_value_of_a_variable_with_two_values_fails_before_binding(self):
        # Before the operator binds, the read goes to loop_variables, which
        # fails the same way, while the other names convert.
        op = _ConcreteOperator()
        op.register_state(State({"i": 1, "on": " TRUE "}), 0)
        op.register_state(State({"i": 2}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variable_value("i", "integer")
        assert str(excinfo.value) == _two_values("i", 1, 2)
        assert op.loop_variable_value("on", "boolean") is True

    def test_a_deeper_value_before_binding_replaces_the_two_values(self):
        op = _ConcreteOperator()
        op.require_loop_variable_values([("i", "integer")])
        op.register_state(State({"i": 1}), 1)
        op.register_state(State({"i": 2}), 1)
        op.register_state(State({"i": "5"}), 0)
        op.bind_loop_variables()
        assert op.loop_variable_value("i", "integer") == 5


# Generated on the JVM, JDK 17 as the engine's images run it: each value's JSON
# as pyamber's State.to_json writes it, read by the JVM's State.fromJson, then
# bound to a property of the row's kind as a JVM operator binds it
# (StateReferenceBinding.coerce): (kind, JSON, the value; None where the JVM
# rejects it). The integer rows are a long property's; an int property also
# refuses a value past 32 bits (_JVM_INT_PROPERTY).
_JVM_VALUE_OF_JSON = [
    ("long", '"42"', 42),
    ("long", '" 42 "', 42),
    ("long", '"\\u000042\\u001f"', 42),
    ("long", '"\\u00a042"', None),
    ("long", '"+5"', 5),
    ("long", '"-5"', -5),
    ("long", '"4.2e1"', 42),
    ("long", '"4.2E+1"', 42),
    ("long", '"3.0"', 3),
    ("long", '"1e3"', 1000),
    ("long", '"100e-2"', 1),
    ("long", '"15e-1"', None),
    ("long", '"0.5"', None),
    ("long", '"-0"', 0),
    ("long", '"9223372036854775807"', 9223372036854775807),
    ("long", '"9223372036854775808"', None),
    ("long", '"-9223372036854775808"', -9223372036854775808),
    ("long", '"-9223372036854775809"', None),
    ("long", '"9.223372036854775807e18"', 9223372036854775807),
    ("long", '"1e00000000000000000003"', 1000),
    ("long", '"0e2147483647"', 0),
    ("long", '"0e2147483648"', None),
    ("long", '"0.0e-2147483647"', None),
    ("long", '"1e2147483647"', None),
    ("long", '"1e-2147483648"', None),
    ("long", '"1e19"', None),
    ("long", '"12345678901234567890e-1"', 1234567890123456789),
    ("long", '"1_000"', None),
    ("long", '"\\uff11\\uff12"', 12),
    ("long", '"\\u0661\\u0662"', 12),
    ("long", '"\\ud835\\udfcf"', None),
    ("long", '"inf"', None),
    ("long", '"nan"', None),
    ("long", '"NaN"', None),
    ("long", '"Infinity"', None),
    ("long", '"sNaN"', None),
    ("long", '"2.5d"', None),
    ("long", '"0x1p3"', None),
    ("long", '"1L"', None),
    ("long", '""', None),
    ("long", '"1e"', None),
    ("long", '"."', None),
    ("long", '"3."', 3),
    ("long", '"-3."', -3),
    ("long", '".0"', 0),
    ("long", '"+.0"', 0),
    ("long", '".5e1"', 5),
    ("long", '"\\u00b2"', None),
    ("long", '"true"', None),
    ("long", "3", 3),
    ("long", "-7", -7),
    ("long", "0", 0),
    ("long", "3.0", 3),
    ("long", "-0.0", 0),
    ("long", "1e+16", 10000000000000000),
    ("long", "1e+17", 100000000000000000),
    ("long", "1.8014398509481984e+16", 18014398509481984),
    ("long", "9223372036854775807", 9223372036854775807),
    ("long", "-9223372036854775808", -9223372036854775808),
    ("long", "3.5", None),
    ("long", "1e+20", None),
    ("long", "true", None),
    ("long", "false", None),
    ("number", '"2.5"', 2.5),
    ("number", '" 7.5 "', 7.5),
    ("number", '"\\u00007.5\\u001f"', 7.5),
    ("number", '"\\u00a07.5"', None),
    ("number", '"\\u30007.5"', None),
    ("number", '"1e-3"', 0.001),
    ("number", '"-.5"', -0.5),
    ("number", '"1."', 1.0),
    ("number", '"+5"', 5.0),
    ("number", '"-0"', -0.0),
    ("number", '"0.1"', 0.1),
    ("number", '"9007199254740993"', 9007199254740992.0),
    ("number", '"2.5d"', 2.5),
    ("number", '"2.5f"', 2.5),
    ("number", '"2.5D"', 2.5),
    ("number", '"2.5F"', 2.5),
    ("number", '"0x1p3"', 8.0),
    ("number", '"0X1.8P1"', 3.0),
    ("number", '"-0x.8p1"', -1.0),
    ("number", '"0x1p3d"', 8.0),
    ("number", '"0x1p3f"', 8.0),
    ("number", '"0xAp0"', 10.0),
    ("number", '"0xfp0"', 15.0),
    ("number", '"0x1.p3"', 8.0),
    ("number", '"0x1p+3"', 8.0),
    ("number", '"1e+3"', 1000.0),
    ("number", '"0x1p99999"', math.inf),
    ("number", '"-0x1p99999"', -math.inf),
    ("number", '"0x1p-99999"', 0.0),
    ("number", '"0x1"', None),
    ("number", '"0x"', None),
    ("number", '"2.5dd"', None),
    ("number", '"+-Infinity"', None),
    ("number", '"--NaN"', None),
    ("number", '"NaN"', math.nan),
    ("number", '"+NaN"', math.nan),
    ("number", '"-NaN"', math.nan),
    ("number", '"Infinity"', math.inf),
    ("number", '"+Infinity"', math.inf),
    ("number", '"-Infinity"', -math.inf),
    ("number", '"inf"', None),
    ("number", '"Inf"', None),
    ("number", '"-inf"', None),
    ("number", '"nan"', None),
    ("number", '"infinity"', None),
    ("number", '"INFINITY"', None),
    ("number", '"sNaN"', None),
    ("number", '"snan"', None),
    ("number", '"1_000"', None),
    ("number", '"\\uff11\\uff12"', None),
    ("number", '"\\u0661\\u0662"', None),
    ("number", '"1e400"', math.inf),
    ("number", '"-1e400"', -math.inf),
    ("number", '"1e-400"', 0.0),
    ("number", '"abc"', None),
    ("number", '""', None),
    ("number", '"1.2.3"', None),
    ("number", '"1L"', None),
    ("number", '"1e"', None),
    ("number", '"true"', None),
    ("number", "0.25", 0.25),
    ("number", "0.0", 0.0),
    ("number", "-0.0", -0.0),
    ("number", "3", 3.0),
    ("number", "9007199254740993", 9007199254740992.0),
    ("number", "1e-320", 1e-320),
    ("number", "1.7976931348623157e+308", 1.7976931348623157e308),
    ("number", "true", None),
    ("boolean", '"true"', True),
    ("boolean", '"false"', False),
    ("boolean", '"TRUE"', True),
    ("boolean", '"False"', False),
    ("boolean", '"tRuE"', True),
    ("boolean", '" true "', True),
    ("boolean", '"\\u0000true\\u001f"', True),
    ("boolean", '"\\u00a0true"', None),
    ("boolean", '"fal\\u017fe"', False),
    ("boolean", '"1"', None),
    ("boolean", '"0"', None),
    ("boolean", '"yes"', None),
    ("boolean", '"t"', None),
    ("boolean", '""', None),
    ("boolean", '"truee"', None),
    ("boolean", "true", True),
    ("boolean", "false", False),
    ("boolean", "1", None),
    ("boolean", "0", None),
    ("boolean", "1.0", None),
]

# Whole doubles past 10^16 that JDK 17 spells with other digits (JDK-4511638,
# fixed in JDK 19), so a JVM operator's integer property reads another whole
# number: (JSON, JDK 17's long, pyamber's, which the fewest digits spell).
_JDK_17_OTHER_INTEGERS = [
    ("4.611686018427388e+18", 4611686018427387900, 4611686018427388000),
    ("-7.941474943999277e+16", -79414749439992768, -79414749439992770),
    ("1.757954302296075e+18", 1757954302296075010, 1757954302296075000),
    ("9.223372036854775e+18", 9223372036854774800, 9223372036854775000),
]


# Generated on the JVM as the table above, through a JVM operator's int
# property itself (Limit's limit: ExecFactory, registerState and
# bindStateReferences): (JSON, whether it binds). The coerced long must fit 32
# bits.
_JVM_INT_PROPERTY = [
    ("2147483647", True),
    ("2147483648", False),
    ("-2147483648", True),
    ("-2147483649", False),
    ("3000000000", False),
    ('"2147483647"', True),
    ('"2147483648"', False),
    ('"3e9"', False),
    ("2147483647.0", True),
    ("2147483648.0", False),
    ("9223372036854775807", False),
]


def _value_read(json_value: str, kind: str):
    """What an operator that received `v` as this JSON reads it as, as a
    `kind`, or None where it raises."""
    try:
        return _received(json_value).loop_variable_value("v", kind)
    except RuntimeError:
        return None


def _exactly(value):
    """`value`'s type and value, a float's as its bits, so that -0.0 and NaN
    compare as themselves."""
    if isinstance(value, float):
        return "float", struct.pack(">d", value)
    return type(value).__name__, value


class TestLoopVariableValueParity:
    def test_reads_each_value_as_a_jvm_operators_property_binds_it(self):
        read = [
            (kind, json, _exactly(_value_read(json, kind)))
            for kind, json, _ in _JVM_VALUE_OF_JSON
        ]
        assert read == [
            (kind, json, _exactly(value)) for kind, json, value in _JVM_VALUE_OF_JSON
        ]

    def test_an_int_property_reads_what_a_long_one_does_within_32_bits(self):
        # Jackson writes the coerced long into an int property only when it
        # fits, so an integer reads a long row's value or nothing.
        rows = [
            (json, value) for kind, json, value in _JVM_VALUE_OF_JSON if kind == "long"
        ]
        read = [(json, _value_read(json, "integer")) for json, _ in rows]
        assert read == [
            (json, value if value is None or -(2**31) <= value < 2**31 else None)
            for json, value in rows
        ]

    @pytest.mark.parametrize("json_value, binds", _JVM_INT_PROPERTY)
    def test_an_int_property_binds_what_a_jvm_int_property_binds(
        self, json_value, binds
    ):
        assert (_value_read(json_value, "integer") is not None) == binds

    @pytest.mark.parametrize(
        "text, kind, value",
        [
            ("1e" + "0" * 5000 + "3", "integer", 1000),
            ("1e" + "1" * 5000, "integer", None),
            ("0e" + "1" * 5000, "integer", None),
            ("1e" + "1" * 5000, "number", math.inf),
            ("1e-" + "1" * 5000, "number", 0.0),
        ],
        ids=[
            "leading zeros",
            "too long",
            "too long for a zero",
            "overflow",
            "underflow",
        ],
    )
    def test_reads_an_exponent_of_any_length_as_a_jvm_operator_does(
        self, text, kind, value
    ):
        # Generated on the JVM as the table above. BigDecimal skips an
        # exponent's leading zeros and refuses one of more than ten digits
        # after them, even for a zero; Double.parseDouble reads any exponent.
        assert _exactly(_value_read(f'"{text}"', kind)) == _exactly(value)

    @pytest.mark.parametrize("json_value, jdk_17, read", _JDK_17_OTHER_INTEGERS)
    def test_a_whole_double_jdk_17_spells_otherwise_reads_as_its_fewest_digits(
        self, json_value, jdk_17, read
    ):
        # The text loop_variable_text spells, read as a whole number: what JDK
        # 19 and later bind, and the same double as JDK 17's.
        assert _value_read(json_value, "long") == read
        assert float(read) == float(jdk_17) == float(json_value)

    @pytest.mark.parametrize("kind", ["integer", "long", "number", "boolean"])
    @pytest.mark.parametrize("json_value, jvm_long", _JVM_WRAPPED_INTEGERS)
    def test_refuses_an_integer_a_jvm_operator_reads_as_another(
        self, json_value, jvm_long, kind
    ):
        # As loop_variable_text: the JVM reads it wrapped, as jvm_long.
        with pytest.raises(RuntimeError) as excinfo:
            _received(json_value).loop_variable_value("v", kind)
        assert str(excinfo.value) == (
            f"the operator refers to loop variable $v, but its value {json_value} "
            "does not fit in the 64-bit integer a JVM operator reads it as"
        )


# Generated on the JVM as the tables above, through a JVM operator's setting
# itself (Limit's limit, referring to $v: ExecFactory, then registerState twice
# at one depth): (the JSON of the value the first message carried, that of the
# second's, whether the JVM takes the two for the same value). Unlike Python,
# the JVM takes True for no number, reads an integer past 64 bits wrapped, and
# compares an integer with a floating-point number as two doubles.
_JVM_SAME_VALUE = [
    ("0.25", "0.75", False),
    ("0.25", "0.25", True),
    ("3", "3", True),
    ("3", "4", False),
    ("1", "1.0", True),
    ("1.0", "1", True),
    ("2", "2.5", False),
    ("1", "true", False),
    ("true", "1", False),
    ("1.0", "true", False),
    ("true", "1.0", False),
    ("false", "0", False),
    ("true", "true", True),
    ("true", "false", False),
    ('"1"', "1", False),
    ("1", '"1"', False),
    ('"a"', '"a"', True),
    ('"a"', '"b"', False),
    ('"true"', "true", False),
    ("true", '"true"', False),
    ("0", "-0.0", True),
    ("0.0", "-0.0", True),
    ("0", "18446744073709551616", True),
    ("-1", "18446744073709551615", True),
    ("1", "18446744073709551617", True),
    ("9223372036854775807", "-9223372036854775809", True),
    ("9007199254740993", "9007199254740992.0", True),
    ("9007199254740992.0", "9007199254740993", True),
    ("9223372036854775807", "9.223372036854776e18", True),
    ("9223372036854775807", "9223372036854775806", False),
    ("1e400", "1e401", True),
    # Not generated on the JVM, whose State.fromJson rejects the bare NaN
    # Python writes: these rows follow State.sameValue, with which
    # StateReferenceBinding.write takes two NaNs for one value.
    ("NaN", "NaN", True),
    ("NaN", "0.25", False),
    ("0.25", "NaN", False),
    ("1", "null", False),
    ("1", "[1]", False),
    ('"a"', '["a"]', False),
    ("1", '{"v":1}', False),
]


class TestAnotherValueAfterBinding:
    # Bound at the operator's first tuple, a loop variable the operator reads
    # holds one value for the iteration. A JVM operator fails as soon as a
    # message from the depth that value came from carries another value of a
    # name its setting refers to, bound or not (StateReferenceBinding.write).
    # Before binding, that error waits for the binding here
    # (TestTwoValuesOfOneNameAtBinding); after it, registering such a message
    # fails with the JVM's message and registers nothing of it, as on the JVM.

    def test_another_number_from_the_depth_it_was_bound_at_fails(self):
        # Xiaozhen's case on #9359: o = 0.25 before the first tuple, then
        # o = 0.75 from another branch of the same loop.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("o", "number")])
        op.register_state(State({"o": 0.25}), 0)
        op.bind_loop_variables()
        with pytest.raises(RuntimeError) as excinfo:
            op.register_state(State({"o": 0.75, "k": "a"}), 0)
        assert str(excinfo.value) == _two_values("o", 0.25, 0.75)
        assert op.loop_variables == {"o": 0.25}
        assert op.loop_variable_value("o", "number") == 0.25

    def test_a_copy_of_a_nan_from_the_depth_it_was_bound_at_is_the_same(self):
        # Xiaozhen's case on #9366: Loop Start's score is NaN, and the copy
        # from a two-input operator's other input arrives after the operator
        # bound score. NaN never equals itself under ==, but the copy repeats
        # the value, as StateReferenceBinding.write takes it; a number is
        # another value.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("score", "number")])
        op.register_state(State.from_json('{"score":NaN}'), 0)
        op.bind_loop_variables()
        op.register_state(State.from_json('{"score":NaN}'), 0)
        assert math.isnan(op.loop_variable_value("score", "number"))
        with pytest.raises(RuntimeError) as excinfo:
            op.register_state(State({"score": 0.25}), 0)
        assert str(excinfo.value) == _two_values("score", math.nan, 0.25)

    def test_another_text_from_the_depth_it_was_bound_at_fails(self):
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        op.register_state(State({"t": "x"}), 1)
        op.bind_loop_variables()
        with pytest.raises(RuntimeError) as excinfo:
            op.register_state(State({"t": "y"}), 1)
        assert str(excinfo.value) == _two_values("t", "x", "y")
        assert op.loop_variable_text("t") == "x"

    def test_only_a_message_from_the_depth_it_was_bound_at_must_repeat_it(self):
        # As on the JVM: a deeper or an outer message may carry another value,
        # which the bound one keeps, and the depth the value was bound at is
        # still the one checked after that.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("o", "number")])
        op.register_state(State({"o": 0.25}), 1)
        op.bind_loop_variables()
        op.register_state(State({"o": 0.75}), 0)
        op.register_state(State({"o": 0.5}), 2)
        op.register_state(State({"o": 0.25}), 1)
        assert op.loop_variable_value("o", "number") == 0.25
        with pytest.raises(RuntimeError) as excinfo:
            op.register_state(State({"o": 0.3}), 1)
        assert str(excinfo.value) == _two_values("o", 0.25, 0.3)

    def test_a_name_the_operator_does_not_read_may_take_another_value(self):
        # A JVM operator checks only the names its setting refers to; reading
        # the other name fails, as it does before binding.
        op = _ConcreteOperator()
        op.require_loop_variable_values([("o", "number")])
        op.register_state(State({"o": 0.25, "i": 1}), 0)
        op.bind_loop_variables()
        op.register_state(State({"o": 0.25, "i": 2}), 0)
        assert op.loop_variable_value("o", "number") == 0.25
        with pytest.raises(RuntimeError) as excinfo:
            op.loop_variables["i"]
        assert str(excinfo.value) == _two_values("i", 1, 2)

    def test_names_the_first_name_whose_value_changed_in_name_order(self):
        # As a JVM operator checks a message's names, in name order, a text's
        # and a value's alike.
        op = _ConcreteOperator()
        op.require_loop_variables(["t"])
        op.require_loop_variable_values([("b", "boolean"), ("n", "integer")])
        op.register_state(State({"t": "x", "b": True, "n": 1}), 0)
        op.bind_loop_variables()
        with pytest.raises(RuntimeError) as excinfo:
            op.register_state(State({"t": "y", "n": 2}), 0)
        assert str(excinfo.value) == _two_values("n", 1, 2)

    def test_a_failed_binding_leaves_the_two_values_to_the_next_one(self):
        # Until a binding succeeds, nothing is bound, so another value from
        # the same depth fails the next binding, as before any binding.
        op = _ConcreteOperator()
        op.require_loop_variables(["t", "n"])
        op.register_state(State({"n": 1}), 0)
        with pytest.raises(RuntimeError, match=r"\$t, but no state message"):
            op.bind_loop_variables()
        op.register_state(State({"n": 2, "t": "x"}), 0)
        with pytest.raises(RuntimeError) as excinfo:
            op.bind_loop_variables()
        assert str(excinfo.value) == _two_values("n", 1, 2)

    @pytest.mark.parametrize("earlier, later, same", _JVM_SAME_VALUE)
    def test_takes_two_values_for_the_same_where_the_jvm_does(
        self, earlier, later, same
    ):
        op = _ConcreteOperator()
        op.require_loop_variables(["v"])
        op.register_state(State.from_json('{"v":' + earlier + "}"), 0)
        op.bind_loop_variables()
        second = State.from_json('{"v":' + later + "}")
        if same:
            op.register_state(second, 0)
        else:
            with pytest.raises(RuntimeError) as excinfo:
                op.register_state(second, 0)
            assert str(excinfo.value) == _two_values(
                "v", State.from_json('{"v":' + earlier + "}")["v"], second["v"]
            )


class TestBatchOperatorValidation:
    def test_validate_batch_size_rejects_none(self):
        with pytest.raises(ValueError, match="cannot be None"):
            BatchOperator._validate_batch_size(None)

    def test_validate_batch_size_rejects_non_int(self):
        with pytest.raises(ValueError):
            BatchOperator._validate_batch_size("10")

    def test_validate_batch_size_non_int_message_names_the_float_type(self):
        # The message must name the offending type, not a template literal.
        with pytest.raises(ValueError) as excinfo:
            BatchOperator._validate_batch_size(10.0)
        assert str(excinfo.value) == "BATCH_SIZE cannot be <class 'float'>."

    def test_validate_batch_size_non_int_message_names_the_str_type(self):
        with pytest.raises(ValueError) as excinfo:
            BatchOperator._validate_batch_size("10")
        assert str(excinfo.value) == "BATCH_SIZE cannot be <class 'str'>."

    def test_concrete_batch_operator_with_float_size_reports_type_in_message(self):
        class _FloatBatch(BatchOperator):
            BATCH_SIZE = 10.0

            def process_batch(self, batch, port):
                yield batch

        with pytest.raises(ValueError) as excinfo:
            _FloatBatch()
        assert str(excinfo.value) == "BATCH_SIZE cannot be <class 'float'>."

    def test_validate_batch_size_rejects_zero(self):
        with pytest.raises(ValueError, match="positive"):
            BatchOperator._validate_batch_size(0)

    def test_validate_batch_size_rejects_negative(self):
        with pytest.raises(ValueError, match="positive"):
            BatchOperator._validate_batch_size(-3)

    def test_validate_batch_size_accepts_positive_int(self):
        # No raise = pass; method returns None implicitly.
        assert BatchOperator._validate_batch_size(1) is None
        assert BatchOperator._validate_batch_size(1024) is None

    def test_concrete_batch_operator_initializes_with_valid_size(self):
        op = _ConcreteBatch()
        assert op.BATCH_SIZE == 4


class TestTableOperator:
    def test_process_tuple_buffers_input_and_yields_none(self):
        # process_tuple is @final on TableOperator: it must record the tuple
        # internally and yield exactly one None so the framework's iterator
        # protocol still sees a value, but no output is produced per-tuple.
        op = _ConcreteTable()
        out = list(op.process_tuple(Tuple({"x": 1}), port=0))
        assert out == [None]
        # Nothing was passed downstream to process_table yet.
        assert op.received_tables == []

    def test_on_finish_calls_process_table_with_buffered_tuples(self):
        op = _ConcreteTable()
        list(op.process_tuple(Tuple({"x": 1, "y": "a"}), port=0))
        list(op.process_tuple(Tuple({"x": 2, "y": "b"}), port=0))
        # Drain on_finish so the generator runs.
        list(op.on_finish(port=0))

        assert len(op.received_tables) == 1
        table = op.received_tables[0]
        assert isinstance(table, Table)
        rows = [t for t in table.as_tuples()]
        assert rows == [Tuple({"x": 1, "y": "a"}), Tuple({"x": 2, "y": "b"})]

    def test_on_finish_with_no_buffered_tuples_yields_empty_table(self):
        op = _ConcreteTable()
        list(op.on_finish(port=0))
        assert len(op.received_tables) == 1
        assert list(op.received_tables[0].as_tuples()) == []

    def test_on_finish_with_no_rows_keeps_the_declared_columns(self):
        # The column names are read off the tuples, so a port that carried none
        # left the operator a frame of no columns and every operator naming one
        # of its own raised KeyError. The port's schema is the only record left.
        op = _ConcreteTable()
        op.input_schemas[0] = Schema(raw_schema={"x": "INTEGER", "y": "STRING"})

        list(op.on_finish(port=0))

        table = op.received_tables[0]
        # Still a Table, so an operator reading it with as_tuples() keeps working.
        assert isinstance(table, Table)
        assert list(table.as_tuples()) == []
        assert list(table.columns) == ["x", "y"]
        assert table.empty
        # The dtype each column would have had with rows under it.
        assert table["x"].dtype == "int32"

    def test_buffers_are_keyed_by_port(self):
        # Each input port has its own tuple buffer; on_finish for one port
        # must not surface tuples written through a different port.
        op = _ConcreteTable()
        list(op.process_tuple(Tuple({"x": 1}), port=0))
        list(op.process_tuple(Tuple({"x": 99}), port=1))

        list(op.on_finish(port=0))
        rows = list(op.received_tables[0].as_tuples())
        assert rows == [Tuple({"x": 1})]

    def test_on_finish_builds_one_table_from_the_collected_frames(self):
        op = _ConcreteTable()
        # The batches of one port share its schema.
        schema = pyarrow.schema([("x", pyarrow.int32()), ("y", pyarrow.string())])
        op.collect_frame(
            pyarrow.table({"x": [1, 2], "y": ["a", "b"]}, schema=schema), port=0
        )
        op.collect_frame(pyarrow.table({"x": [3], "y": [None]}, schema=schema), port=0)

        list(op.on_finish(port=0))

        assert len(op.received_tables) == 1
        table = op.received_tables[0]
        assert isinstance(table, Table)
        assert table["x"].tolist() == [1, 2, 3]
        assert table["y"].tolist() == ["a", "b", None]
        # As a tuple's Python int makes it.
        assert table["x"].dtype == "int64"

    def test_frames_are_keyed_by_port(self):
        op = _ConcreteTable()
        op.collect_frame(pyarrow.table({"x": [1]}), port=0)
        op.collect_frame(pyarrow.table({"x": [99]}), port=1)

        list(op.on_finish(port=0))

        assert op.received_tables[0]["x"].tolist() == [1]


class TestSourceOperatorFinalMethods:
    """SourceOperator replaces both TupleOperatorV2 tuple hooks: on_finish is a
    source's only output path, and process_tuple is deliberately inert because
    a source has no input."""

    def test_on_finish_converts_each_produced_item_to_tuples(self):
        # produce() may emit raw records; on_finish must normalize every one of
        # them into a Tuple before it leaves the operator. Tuple.__eq__ starts
        # with `isinstance(other, Tuple)`, so this equality already pins the
        # type -- a raw dict fails it outright.
        out = list(_ProducingSource().on_finish(port=0))
        assert out == [Tuple({"x": 1}), Tuple({"x": 2})]

    def test_on_finish_flattens_a_produced_table_into_its_tuples(self):
        # A single produced Table must be exploded into its rows, not passed
        # downstream as one Table object.
        out = list(_TableProducingSource().on_finish(port=0))
        assert out == [Tuple({"x": 1}), Tuple({"x": 2})]

    def test_on_finish_preserves_produce_order_and_forwards_a_none_signal(self):
        # produce() yielding None is the documented "no data this round" signal.
        # Placing it *between* two records pins three things at once: the None
        # survives conversion, the records around it are still normalized, and
        # produce()'s emission order is preserved.
        out = list(_MixedProducingSource().on_finish(port=0))
        assert out == [Tuple({"x": 1}), None, Tuple({"x": 2})]

    def test_process_tuple_yields_exactly_one_none(self):
        # A source ignores any tuple handed to it, but still has to behave as a
        # generator producing one None.
        src = _ConcreteSource()
        assert list(src.process_tuple(Tuple({"x": 1}), port=0)) == [None]


class TestBatchOperatorOutputConversion:
    """_process_batch owns the batch->output conversion: drop Nones, explode
    DataFrames row-wise, pass anything else through untouched."""

    def test_none_output_batch_is_dropped(self):
        # BATCH_SIZE=1 makes process_tuple flush immediately.
        op = _NoneOutputBatch()
        assert list(op.process_tuple(Tuple({"x": 1}), port=0)) == []
        # Positive control for the absence above: the empty output must mean
        # "the None was dropped", not "no batch ever ran". A mutant that
        # suppresses the flush, or never calls process_batch, leaves this empty.
        assert len(op.batches) == 1
        assert list(op.batches[0].columns) == ["x"]

    def test_non_dataframe_output_batch_is_yielded_as_is(self):
        op = _TupleOutputBatch()
        out = list(op.process_tuple(Tuple({"x": 1}), port=0))
        assert out == [Tuple({"y": 42})]

    def test_dataframe_output_batch_is_exploded_into_rows(self):
        # The counterweight to the test above: a DataFrame output must come out
        # as one object per row, not as the frame itself.
        op = _DataFrameOutputBatch()
        out = list(op.process_tuple(Tuple({"x": 1}), port=0))
        assert len(out) == 2
        # This also pins provenance: the rows come from the *output* frame
        # (column "y"), not the input batch (column "x"). A mutant that
        # iterates the input batch fails here with a KeyError, or on the row
        # count above. An extra `isinstance(row, DataFrame)` check would be
        # dead weight -- DataFrame.iterrows() yields Series by library
        # contract, and the frame-yielding mutant fails the count first.
        assert [row["y"] for row in out] == [1, 2]

    def test_every_output_of_process_batch_is_forwarded_in_order(self):
        # One Batch may produce several outputs; all of them must come out, in
        # the order process_batch emitted them.
        op = _MultiOutputBatch()
        out = list(op.process_tuple(Tuple({"x": 1}), port=0))
        assert out == [Tuple({"y": 1}), Tuple({"y": 2})]


class TestBatchOperatorBatchAssembly:
    """The other half of _process_batch: how the Batch handed to process_batch
    is assembled out of the per-port tuple buffer."""

    def test_flush_hands_process_batch_the_buffered_rows_in_order(self):
        op = _SpyBatch()  # BATCH_SIZE = 2
        # First tuple is buffered only -- the batch is not full yet.
        assert list(op.process_tuple(Tuple({"x": 1}), port=1)) == []
        assert op.seen == []
        # The second tuple fills the batch and triggers the flush.
        out = list(op.process_tuple(Tuple({"x": 2}), port=1))
        assert op.seen == [[[1], [2]]]  # FIFO: 1 before 2
        assert op.ports == [1]  # the port it was buffered on, not port 0
        assert out == [Tuple({"batched": 2})]

    def test_on_finish_drains_the_buffer_in_batch_size_chunks(self):
        op = _SpyBatch()
        op.BATCH_SIZE = 5  # buffer more than one batch's worth without flushing
        for value in (1, 2, 3):
            assert list(op.process_tuple(Tuple({"x": value}), port=1)) == []
        assert op.seen == []
        op.BATCH_SIZE = 2  # now the buffer holds more than a single batch
        out = _take(op.on_finish(port=1), 8)
        # Two chunks: BATCH_SIZE rows, then the remainder. Not one big batch
        # (the min() cap), not a single chunk (the while loop), and not LIFO.
        assert op.seen == [[[1], [2]], [[3]]]
        assert op.ports == [1, 1]
        assert out == [Tuple({"batched": 2}), Tuple({"batched": 1})]

    def test_batch_buffers_are_keyed_by_port(self):
        # Mirrors TestTableOperator::test_buffers_are_keyed_by_port for the
        # batch path: a tuple arriving on one port must not fill another
        # port's batch.
        op = _SpyBatch()  # BATCH_SIZE = 2
        assert list(op.process_tuple(Tuple({"x": 1}), port=0)) == []
        assert list(op.process_tuple(Tuple({"x": 99}), port=1)) == []
        assert op.seen == []  # neither port reached 2 tuples
        out = list(op.process_tuple(Tuple({"x": 2}), port=0))
        assert op.seen == [[[1], [2]]]  # the port-1 tuple is not in here
        assert op.ports == [0]
        assert out == [Tuple({"batched": 2})]


class _TableWithoutSuperInit(TableOperator):
    def __init__(self):
        self.threshold = 1  # forgets super().__init__()

    def process_table(self, table, port):
        yield table


class _BatchWithoutSuperInit(BatchOperator):
    BATCH_SIZE = 2

    def __init__(self):
        self.seen = 0  # forgets super().__init__()

    def process_batch(self, batch, port):
        yield batch


class _TableReturningDataFrame(TableOperator):
    def process_table(self, table, port):
        return table


class _TableReturningNone(TableOperator):
    def process_table(self, table, port):
        return None


class _TableReturningList(TableOperator):
    def process_table(self, table, port):
        return [{"x": 1}]


class _BatchReturningBatch(BatchOperator):
    BATCH_SIZE = 1

    def process_batch(self, batch, port):
        return batch


class _SourceReturningDict(SourceOperator):
    def produce(self):
        return {"x": 1}


class TestCommonUDFMistakes:
    """Mistakes UDF authors make should either work or say how to fix them."""

    def test_table_operator_works_without_super_init(self):
        op = _TableWithoutSuperInit()
        list(op.process_tuple(Tuple({"x": 1}), 0))
        (table,) = list(op.on_finish(0))
        assert list(table["x"]) == [1]

    def test_batch_operator_works_without_super_init(self):
        op = _BatchWithoutSuperInit()
        list(op.process_tuple(Tuple({"x": 1}), 0))
        outputs = list(op.process_tuple(Tuple({"x": 2}), 0))
        assert [t["x"] for t in outputs] == [1, 2]

    @pytest.mark.parametrize(
        "operator", [_TableReturningDataFrame, _TableReturningNone]
    )
    def test_process_table_return_says_to_yield(self, operator):
        op = operator()
        list(op.process_tuple(Tuple({"x": 1}), 0))
        with pytest.raises(TypeError) as exc_info:
            list(op.on_finish(0))
        assert "process_table must `yield` results, not `return` them" in str(
            exc_info.value
        )

    def test_process_table_returning_a_list_still_works(self):
        op = _TableReturningList()
        assert list(op.on_finish(0)) == [{"x": 1}]

    def test_process_batch_return_says_to_yield(self):
        op = _BatchReturningBatch()
        with pytest.raises(TypeError) as exc_info:
            list(op.process_tuple(Tuple({"x": 1}), 0))
        assert "process_batch must `yield` results" in str(exc_info.value)

    def test_produce_return_says_to_yield(self):
        op = _SourceReturningDict()
        with pytest.raises(TypeError) as exc_info:
            list(op.on_finish(0))
        assert "produce must `yield` results" in str(exc_info.value)


class TestBufferCreatedOnlyByGetter:
    def test_table_operator_has_no_buffer_until_first_tuple(self):
        op = _TableWithoutSuperInit()
        assert "_TableOperator__table_data" not in op.__dict__

        class _WithSuper(TableOperator):
            def process_table(self, table, port):
                yield table

        assert "_TableOperator__table_data" not in _WithSuper().__dict__

    def test_batch_operator_still_rejects_a_bad_batch_size_at_construction(self):
        class _BadSize(BatchOperator):
            BATCH_SIZE = 0

            def process_batch(self, batch, port):
                yield batch

        with pytest.raises(ValueError):
            _BadSize()
