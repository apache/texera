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

import ast
import inspect
import math
import overrides
import textwrap
import types
import pandas
import re
import unicodedata
from functools import lru_cache
from abc import ABC, abstractmethod
from collections import defaultdict
from decimal import Decimal
from typing import (
    Any,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Union,
    MutableMapping,
    Protocol,
    Tuple as TypingTuple,
)

from . import Table, TableLike, Tuple, TupleLike, Batch, BatchLike, Schema
from .state import State, same_value
from .table import all_output_to_tuple

import base64


def require_yielded(result, method_name: str):
    """
    Catch the common case of a user method such as process_table using
    `return` instead of `yield`: it rejects a returned None, Tuple, dict or
    DataFrame, which would otherwise fail later with a confusing error.
    Other values (e.g. a list, or a pandas Series) are passed through
    unchecked.
    """
    if result is None or isinstance(result, (Tuple, dict, pandas.DataFrame)):
        raise TypeError(
            f"{method_name} must `yield` results, not `return` them. "
            "Replace `return x` with `yield x`."
        )
    return result


def _two_values_error(name: str, earlier: Any, later: Any) -> RuntimeError:
    """
    The error a JVM operator whose setting refers to loop variable ``name``
    raises for the two different values ``earlier`` and ``later`` of it from
    the same loop (``StateReferenceBinding``).
    """
    return RuntimeError(
        f"loop variable {name} got two different values in one iteration, "
        f"{earlier} and {later}: a loop's variables must not change inside "
        "its body"
    )


def _same_on_the_jvm(earlier: Any, later: Any) -> bool:
    """
    Whether a JVM operator takes ``later``, a value a state message carries,
    for the same value as ``earlier``, the scalar a loop variable is bound to,
    as ``StateReferenceBinding.write`` compares them (``State.sameValue``):
    Scala's ``==`` on the two as the JVM's ``State.fromJson`` reads them. A
    boolean is the same only as a boolean and a text only as a text, where
    Python takes ``True`` for ``1``. An integer is read as a 64-bit long,
    wrapped past that, and an integer and a floating-point number are compared
    as two doubles, where Python compares them exactly. NaN is the same as
    NaN, as ``State.sameValue`` takes two NaNs, though no NaN that Python
    writes reaches a JVM operator yet: ``State.fromJson`` rejects it.
    """

    def as_read(number: Union[int, float]) -> Union[int, float]:
        if isinstance(number, float):
            return number
        return (number + 2**63) % 2**64 - 2**63

    if isinstance(earlier, bool) or isinstance(later, bool):
        return (
            isinstance(earlier, bool) and isinstance(later, bool) and earlier == later
        )
    if isinstance(earlier, (int, float)) and isinstance(later, (int, float)):
        first, second = as_read(earlier), as_read(later)
        if isinstance(first, float) or isinstance(second, float):
            first, second = float(first), float(second)
            return first == second or (math.isnan(first) and math.isnan(second))
        return first == second
    return isinstance(earlier, str) and isinstance(later, str) and earlier == later


class _LoopVariables(Mapping):
    """
    A read-only view of an operator's loop variables. Reading a name that got
    two different values from the same loop raises the error a JVM operator
    whose setting refers to that name raises (``StateReferenceBinding``); the
    other names read as usual, and the name itself is still listed.
    """

    def __init__(
        self,
        values: Mapping[str, Any],
        conflicts: Mapping[str, TypingTuple[Any, Any]],
    ) -> None:
        self._values = values
        self._conflicts = conflicts

    def __getitem__(self, name: str) -> Any:
        if name in self._conflicts:
            earlier, later = self._conflicts[name]
            raise _two_values_error(name, earlier, later)
        return self._values[name]

    def __contains__(self, name: object) -> bool:
        return name in self._values

    def __iter__(self) -> Iterator[str]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)


def _java_double_text(value: float) -> str:
    """
    ``value`` as Java's ``Double.toString`` spells it, which is how a JVM
    operator's text property binds a loop variable the JVM reads as a double:
    the fewest digits that read back as ``value`` (Python's ``repr`` finds
    them), in plain notation from 10^-3 up to 10^7 and as ``d.ddd`` with an
    ``E`` exponent outside that, always with a digit after the point; and
    ``NaN``, ``Infinity`` and ``-Infinity``. JDK 17 prints a few doubles with
    other digits (JDK-4511638, fixed in JDK 19), mostly beyond 10^16 or
    below 10^-7; its text reads back as the same double.
    """
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    negative, digit_tuple, exponent = Decimal(repr(value)).as_tuple()
    digits = "".join(map(str, digit_tuple)).rstrip("0") or "0"
    # value == 0.<digits> * 10**point
    point = len(digit_tuple) + exponent
    if -3 < point < 8:
        if point <= 0:
            text = "0." + "0" * -point + digits
        else:
            text = digits[:point].ljust(point, "0") + "." + (digits[point:] or "0")
    else:
        text = digits[0] + "." + (digits[1:] or "0") + "E" + str(point - 1)
    return "-" + text if negative else text


def _loop_variable_text(name: str, variables: Mapping[str, Any], bound: bool) -> str:
    """
    Loop variable ``name`` of ``variables`` as ``Operator.loop_variable_text``
    reads it; ``bound`` tells whether ``variables`` are the values the
    operator bound, which the error for a missing name says.
    """
    if name not in variables:
        raise RuntimeError(
            f"the operator refers to loop variable ${name}, "
            "but no state message carried it"
            + (
                " before the operator's first tuple or the end of an input"
                if bound
                else ""
            )
        )
    value = variables[name]
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int) and not -(2**63) <= value < 2**63:
        raise RuntimeError(
            f"the operator refers to loop variable ${name}, but its value {value} "
            "does not fit in the 64-bit integer a JVM operator reads it as"
        )
    if isinstance(value, float):
        return _java_double_text(value)
    if isinstance(value, (str, int)):
        return str(value)
    raise RuntimeError(
        f"the operator refers to loop variable ${name}, "
        f"but its value {value!r} is not a scalar"
    )


# The call through which the code generated for an operator inside a control
# block reads a loop variable one of its text properties refers to, as the
# compiler writes it (PythonOperatorDescriptor.loopVariableLookup): the name of
# a `$name` reference, without the `$`.
_LOOP_VARIABLE_TEXT_LOOKUP = re.compile(
    r"self\.loop_variable_text\('([A-Za-z_][A-Za-z0-9_]*)'\)"
)


# The same for a numeric or boolean property's reference, its kind beside it
# (PythonOperatorDescriptor.loopVariableValueLookup).
_LOOP_VARIABLE_VALUE_LOOKUP = re.compile(
    r"self\.loop_variable_value\('([A-Za-z_][A-Za-z0-9_]*)', '([a-z]+)'\)"
)


def referenced_loop_variables(code: str) -> List[str]:
    """
    The loop variables ``code`` reads through ``Operator.loop_variable_text``,
    each once, in name order: in the code generated for an operator inside a
    control block, the ones its properties refer to.
    """
    return sorted(set(_LOOP_VARIABLE_TEXT_LOOKUP.findall(code)))


def referenced_loop_variable_values(code: str) -> List[tuple]:
    """
    The loop variables ``code`` reads through ``Operator.loop_variable_value``,
    each as its name and kind, once, in that order: in the code generated for
    an operator inside a control block, the ones its numeric and boolean
    properties refer to.
    """
    return sorted(set(_LOOP_VARIABLE_VALUE_LOOKUP.findall(code)))


# Each kind loop_variable_value reads, and what a value of it is called.
_VALUE_KINDS = {
    "integer": "an integer",
    "long": "an integer",
    "number": "a number",
    "boolean": "a boolean",
}


def _check_value_kind(name: str, kind: str) -> None:
    """Refuse a kind the generated code never asks ``loop_variable_value`` for."""
    if kind not in _VALUE_KINDS:
        raise ValueError(
            f"loop variable ${name} cannot be read as {kind!r}: "
            "the kind is one of 'integer', 'long', 'number' and 'boolean'"
        )


def _loop_variable_value(
    name: str, kind: str, variables: Mapping[str, Any], bound: bool
) -> Union[int, float, bool]:
    """
    Loop variable ``name`` of ``variables`` as ``Operator.loop_variable_value``
    reads it as a ``kind``; ``bound`` as for ``_loop_variable_text``.
    """
    _check_value_kind(name, kind)
    text = _loop_variable_text(name, variables, bound).strip(_JAVA_TRIMMED)
    if kind in ("integer", "long"):
        value = _parse_java_long(text)
    elif kind == "number":
        value = _parse_java_double(text)
    else:
        # Scala's toBooleanOption: equalsIgnoreCase, which also takes the
        # long s (ſ) for an s, as its upper case is S.
        value = {"TRUE": True, "FALSE": False}.get(text.upper())
    if value is None:
        raise RuntimeError(
            f"the operator refers to loop variable ${name}, "
            f"but its value {variables[name]!r} is not {_VALUE_KINDS[kind]}"
        )
    if kind == "integer" and not -(2**31) <= value < 2**31:
        raise RuntimeError(
            f"the operator refers to loop variable ${name}, "
            f"but its value {variables[name]!r} does not fit its property, "
            "a 32-bit integer"
        )
    return value


# What Java's String.trim drops from either end of a text: every character from
# U+0000 to U+0020, the space and the control characters below it, and nothing
# above it.
_JAVA_TRIMMED = "".join(map(chr, range(0x21)))

# The numerals Java's Double.parseDouble reads, besides NaN and Infinity: a
# decimal one, or a hexadecimal one with a binary exponent, each with an
# optional sign and an f, F, d or D suffix that changes nothing. Their digits
# are ASCII ones.
_JAVA_DECIMAL_DOUBLE = re.compile(
    r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?[fFdD]?"
)
_JAVA_HEX_DOUBLE = re.compile(
    r"[+-]?0[xX](?:[0-9a-fA-F]+\.?|[0-9a-fA-F]*\.[0-9a-fA-F]+)[pP][+-]?[0-9]+[fFdD]?"
)

# The numerals Java's new BigDecimal(String) reads, their digits as ASCII ones:
# a sign, digits with at most one point, and an exponent; groups: the sign, the
# digits before the point, the digits after it, the exponent.
_JAVA_BIG_DECIMAL = re.compile(r"([+-]?)([0-9]*)(?:\.([0-9]*))?(?:[eE]([+-]?[0-9]+))?")


def _parse_java_double(text: str) -> Optional[float]:
    """
    ``text`` read as Java's ``Double.parseDouble`` reads a trimmed text, or
    ``None`` where that throws. Python's ``float`` reads more (``inf``,
    ``nan``, ``1_000``, other scripts' digits) and less (``2.5d``,
    ``0x1p3``).
    """
    unsigned = text[1:] if text[:1] in ("+", "-") else text
    if unsigned == "NaN":
        return math.nan
    if unsigned == "Infinity":
        return -math.inf if text[0] == "-" else math.inf
    if _JAVA_DECIMAL_DOUBLE.fullmatch(text):
        return float(text.rstrip("fFdD"))
    if _JAVA_HEX_DOUBLE.fullmatch(text):
        try:
            return float.fromhex(text.rstrip("fFdD"))
        except OverflowError:  # Java rounds it to an infinity
            return -math.inf if text[0] == "-" else math.inf
    return None


def _parse_java_long(text: str) -> Optional[int]:
    """
    ``text`` read as Java's ``new BigDecimal(text).longValueExact()`` reads a
    trimmed text, or ``None`` where that throws: a numeral that is a whole
    number within a signed 64-bit long, such as ``42``, ``4.2e1`` or ``3.0``.
    Its digits may be any script's, but only of the Basic Multilingual Plane,
    as Java reads a text one UTF-16 unit at a time, and its exponent and
    scale must each fit a 32-bit int. Python's ``Decimal`` reads more
    (``inf``, ``nan``, ``1_000``, an exponent of any size).
    """
    if any(ord(char) > 0xFFFF for char in text):
        return None
    ascii_text = "".join(
        str(unicodedata.decimal(char)) if char.isdecimal() else char for char in text
    )
    match = _JAVA_BIG_DECIMAL.fullmatch(ascii_text)
    if match is None or not (match[2] or match[3]):
        return None
    sign, whole, fraction, exponent = match.groups(default="")
    exponent_digits = exponent.lstrip("+-").lstrip("0")
    if len(exponent_digits) > 10:
        return None
    power = int(exponent_digits or "0") * (-1 if exponent[:1] == "-" else 1)
    scale = len(fraction) - power
    if not -(2**31) <= power < 2**31 or not -(2**31) <= scale < 2**31:
        return None
    digits = (whole + fraction).lstrip("0")
    if not digits:
        return 0
    # The value is significant * 10**shift, a whole number when shift >= 0.
    significant = digits.rstrip("0")
    shift = len(digits) - len(significant) - scale
    if shift < 0 or len(significant) + shift > 19:
        return None
    value = int(sign + significant) * 10**shift
    return value if -(2**63) <= value < 2**63 else None


class Operator(ABC):
    """
    Abstract base class for all operators.
    """

    class PythonTemplateDecoder:
        class Decoder(Protocol):
            """Pluggable base64 decoder interface."""

            def to_str(self, data: Union[str, bytes]) -> str: ...

        class StdlibBase64Decoder:
            """Default decoder using Python's stdlib base64."""

            def to_str(self, data: Union[str, bytes]) -> str:
                b64_bytes = data.encode("ascii") if isinstance(data, str) else data
                raw = base64.b64decode(b64_bytes, validate=False)
                return raw.decode("utf-8", errors="strict")

        def __init__(
            self,
            decoder: Optional["Operator.PythonTemplateDecoder.Decoder"] = None,
            cache_size: int = 256,
        ) -> None:
            self._decoder = decoder or self.StdlibBase64Decoder()
            self._decode_cached = self._build_cached_decoder(cache_size)

        def _build_cached_decoder(self, cache_size: int):
            @lru_cache(maxsize=cache_size)
            def _cached(data: Union[str, bytes]) -> str:
                return self._decoder.to_str(data)

            return _cached

        def decode(self, data: Union[str, bytes]) -> str:
            return self._decode_cached(data)

    def _get_template_decoder(self) -> "Operator.PythonTemplateDecoder":
        if not hasattr(self, "_python_template_decoder"):
            self._python_template_decoder = self.PythonTemplateDecoder(cache_size=256)
        return self._python_template_decoder

    def decode_python_template(self, data: Union[str, bytes]) -> str:
        return self._get_template_decoder().decode(data)

    def loop_variable_text(self, name: str) -> str:
        """
        The text of loop variable ``name`` as ``loop_variables`` holds it (see
        ``register_state`` for which value wins, and for the error a name that
        got two different values raises). Inside a control block, the
        code generated for an operator calls this where a text property holds
        ``$name``, in place of decoding the literal, so the value is read when
        the code runs. It is spelled as a JVM operator's text property binds it
        (``StateReferenceBinding``): a boolean as ``true`` or ``false``, and
        only a scalar at all. From the operator's first tuple on, it reads the
        values bound then instead (``bind_loop_variables``). A float is spelled
        as Java's ``Double.toString`` spells it (``_java_double_text``), and an
        integer past 64 bits, which a JVM operator reads wrapped, is refused.

        :param name: str, the loop variable's name, without the leading ``$``.
        :return: str, the variable's value, as text.
        """
        bound = self.__internal_bound_loop_variables
        if bound is None and self.__internal_loop_variables is None:
            raise RuntimeError(
                f"loop variable ${name} is read before the iteration's state arrived"
            )
        if bound is None:
            return _loop_variable_text(name, self.loop_variables, False)
        return _loop_variable_text(name, bound, True)

    def loop_variable_value(self, name: str, kind: str) -> Union[int, float, bool]:
        """
        The value of loop variable ``name`` as a ``kind``. Inside a control
        block, the code generated for an operator calls this where a numeric or
        boolean property holds ``$name``, in place of the value written into
        the code, so the value is read when the code runs. It is read from the
        variable's text (``loop_variable_text``, so the values bound at the
        operator's first tuple), as a JVM operator's numeric or boolean
        property binds it (``StateReferenceBinding``): the text trimmed as
        Java's ``String.trim`` trims it, then an integer as
        ``new BigDecimal(text).longValueExact()`` reads it (a whole number
        within a signed 64-bit long, and within 32 bits for an int property,
        as Jackson refuses a larger one there), a number as
        ``Double.parseDouble`` does, and a boolean as ``true`` or ``false`` in
        any case, never ``1`` or ``0``.

        :param name: str, the loop variable's name, without the leading ``$``.
        :param kind: str, the property that holds ``$name``: ``integer`` (a
            Java ``int`` or ``Integer``), ``long`` (a ``long`` or ``Long``),
            ``number`` or ``boolean``.
        :return: int, float or bool, the variable's value as ``kind``.
        """
        _check_value_kind(name, kind)
        bound = self.__internal_bound_loop_variables
        if bound is None and self.__internal_loop_variables is None:
            raise RuntimeError(
                f"loop variable ${name} is read before the iteration's state arrived"
            )
        if bound is None:
            return _loop_variable_value(name, kind, self.loop_variables, False)
        return _loop_variable_value(name, kind, bound, True)

    __internal_is_source: bool = False

    # The loop variables received so far, by name, and the nesting depth of
    # the message each value came in; see ``register_state``. ``None`` until
    # the first state message. Class-level defaults rather than ``__init__``
    # assignments: a subclass ``__init__`` that skips ``super()`` still reads
    # no loop variables until a state arrives.
    __internal_loop_variables: Optional[MutableMapping[str, Any]] = None
    __internal_loop_variable_depths: Optional[MutableMapping[str, int]] = None
    # The names that got two different values at the depth they are held at,
    # with those two values; see ``register_state``.
    __internal_loop_variable_conflicts: Optional[
        MutableMapping[str, TypingTuple[Any, Any]]
    ] = None
    # The loop variables as they were when the operator first saw data; see
    # ``bind_loop_variables``. ``None`` until then.
    __internal_bound_loop_variables: Optional[Mapping[str, Any]] = None
    # Each loop variable the operator requires, with the depth of the message
    # its bound value came in and that value; see ``register_state``. ``None``
    # until the operator binds.
    __internal_bound_required_loop_variables: Optional[
        Mapping[str, TypingTuple[int, Any]]
    ] = None
    # The loop variables the operator's properties refer to, which binding
    # requires; see ``require_loop_variables``.
    __internal_required_loop_variables: Sequence[str] = ()
    # The same for its numeric and boolean properties, each with its kind; see
    # ``require_loop_variable_values``.
    __internal_required_loop_variable_values: Sequence[tuple] = ()

    @property
    @overrides.final
    def loop_variables(self) -> Mapping[str, Any]:
        """
        The loop variables received from upstream, read-only: inside a control
        block, the values the state messages handed to this operator carried,
        by name. The runtime registers each message (``register_state``) right
        before ``process_state`` runs, so the callback and every call after it
        can read them. Empty until a state message arrives. Reading a name
        that got two different values from the same loop raises an error; see
        ``register_state``.
        """
        return _LoopVariables(
            self.__internal_loop_variables or {},
            self.__internal_loop_variable_conflicts or {},
        )

    @overrides.final
    def register_state(self, state: State, loop_counter: int = 0) -> None:
        """
        Merge the values ``state`` carries into ``loop_variables``. The runtime
        calls this for every state message, with the nesting depth its envelope
        carries (``loop_counter``): 0 from the innermost loop around this
        operator, 1 from the loop around that, and so on. A state no loop sent,
        such as one an operator returns from ``produce_state_on_finish``,
        travels at depth 0.

        For each name, the value from the smallest depth wins. So an inner
        loop's variable shadows an enclosing one of the same name, even when the
        enclosing message arrives later, and a state adds only the names it
        carries. A message from the same depth may repeat a value, as copies
        from several upstream workers, branches or input ports do, but must not
        change it (``same_value``: NaN repeats NaN, and a boolean is no number):
        reading a name that got two different values from one depth raises the
        error a JVM operator whose setting refers to it raises
        (``StateReferenceBinding``), until a value from a smaller depth replaces
        both.

        Once the operator has bound its loop variables (``bind_loop_variables``),
        a message from the depth a loop variable it requires was bound at must
        repeat that value, as a message to a JVM operator must repeat the value
        of a name its setting refers to (``StateReferenceBinding.write``).
        Otherwise registering it fails with the same error, naming the first
        such loop variable in name order, and registers nothing of the
        message. Two values are the same where the JVM takes them for the same
        (``_same_on_the_jvm``).

        :param state: State, the state message that arrived.
        :param loop_counter: int, the message's nesting depth.
        """
        for name, (depth, earlier) in sorted(
            (self.__internal_bound_required_loop_variables or {}).items()
        ):
            if (
                name in state
                and depth == loop_counter
                and not _same_on_the_jvm(earlier, state[name])
            ):
                raise _two_values_error(name, earlier, state[name])
        if self.__internal_loop_variables is None:
            self.__internal_loop_variables = {}
            self.__internal_loop_variable_depths = {}
            self.__internal_loop_variable_conflicts = {}
        for name, value in state.items():
            depth = self.__internal_loop_variable_depths.get(name)
            if depth is None or loop_counter < depth:
                self.__internal_loop_variables[name] = value
                self.__internal_loop_variable_depths[name] = loop_counter
                self.__internal_loop_variable_conflicts.pop(name, None)
            elif loop_counter == depth:
                earlier = self.__internal_loop_variables[name]
                if not same_value(earlier, value):
                    self.__internal_loop_variable_conflicts.setdefault(
                        name, (earlier, value)
                    )

    @overrides.final
    def require_loop_variables(self, names: Iterable[str]) -> None:
        """
        Make binding (``bind_loop_variables``) require the loop variables
        ``names``: the ones the operator's properties refer to, which its
        generated code reads through ``loop_variable_text``. The runtime calls
        this when it builds the operator from its code, with the names the code
        reads (``referenced_loop_variables``).

        :param names: Iterable[str], the loop variables' names, without ``$``.
        """
        self.__internal_required_loop_variables = tuple(names)

    @overrides.final
    def require_loop_variable_values(self, references: Iterable[tuple]) -> None:
        """
        As ``require_loop_variables``, for the operator's numeric and boolean
        properties, which its generated code reads through
        ``loop_variable_value``: each reference is the loop variable's name and
        the kind it is read as (``referenced_loop_variable_values``). Binding
        then also fails while one of them has no value its property can take.

        :param references: Iterable[tuple], each loop variable's name, without
            ``$``, and kind.
        """
        self.__internal_required_loop_variable_values = tuple(
            (name, kind) for name, kind in references
        )

    @overrides.final
    def bind_loop_variables(self) -> None:
        """
        Fix the loop variables the operator's own properties read
        (``loop_variable_text``) to ``loop_variables`` as it is now. The runtime
        calls this right before the operator's first tuple, on any input port,
        and when an input port finishes, in case none came (a source produces
        its output there); only the first call binds. So, as a JVM operator's
        properties (``bindStateReferences``), they hold one value for the whole
        iteration, while ``loop_variables`` still takes every later state
        message for UDF code to read. The next iteration runs on a fresh
        worker, which binds again. A name that got two different values is
        bound with both, so reading it fails there too.

        Binding fails, naming each one in one error, the texts first, while a
        loop variable the operator requires (``require_loop_variables``,
        ``require_loop_variable_values``) has no value its property can take:
        no state message carried it, it got two different values
        (``register_state``), or the value is not a scalar, not within 64
        bits, or not of the property's kind. As a JVM operator's binding does,
        it then binds nothing, whether or not the code would read the value,
        and a later binding tries again. A name with two values is named once,
        however many properties read it, as a JVM operator fails for it once.
        A name the operator does not require may have two values: only a read
        of it fails then, as a JVM operator fails only for a name its setting
        refers to. Once bound, a later message from the depth a required value
        came in must repeat it (``register_state``).
        """
        if self.__internal_bound_loop_variables is not None:
            return
        conflicts = dict(self.__internal_loop_variable_conflicts or {})
        variables = _LoopVariables(
            dict(self.__internal_loop_variables or {}), conflicts
        )
        problems = []
        for name in self.__internal_required_loop_variables:
            try:
                _loop_variable_text(name, variables, True)
            except RuntimeError as error:
                problems.append(str(error))
        for name, kind in self.__internal_required_loop_variable_values:
            try:
                _loop_variable_value(name, kind, variables, True)
            except RuntimeError as error:
                # Every read of a name with two values fails with the same
                # error, which a text or an earlier kind may have named already.
                if name not in conflicts or str(error) not in problems:
                    problems.append(str(error))
        if problems:
            raise RuntimeError("; ".join(problems))
        self.__internal_bound_loop_variables = variables
        depths = self.__internal_loop_variable_depths or {}
        required = list(self.__internal_required_loop_variables) + [
            name for name, _ in self.__internal_required_loop_variable_values
        ]
        self.__internal_bound_required_loop_variables = {
            name: (depths[name], variables[name]) for name in required
        }

    @property
    @overrides.final
    def is_source(self) -> bool:
        """
        Whether the operator is a source operator. Source operators generate output
        Tuples without having input Tuples.

        :return:
        """
        return self.__internal_is_source

    @is_source.setter
    @overrides.final
    def is_source(self, value: bool) -> None:
        self.__internal_is_source = value

    __internal_input_schemas: Optional[MutableMapping[int, Schema]] = None

    @property
    @overrides.final
    def input_schemas(self) -> MutableMapping[int, Schema]:
        """
        What each input port was declared to carry, keyed by port index and
        written by the runtime before that port's data is handed over.

        The tuples themselves say this too, so an operator only needs to ask
        when there are none: a port can finish having carried no rows at all,
        and its schema is then the only record of what its columns were.
        """
        if self.__internal_input_schemas is None:
            self.__internal_input_schemas = {}
        return self.__internal_input_schemas

    def open(self) -> None:
        """
        Open a context of the operator. Usually can be used for loading/initiating some
        resources, such as a file, a model, or an API client.
        """
        pass

    def close(self) -> None:
        """
        Close the context of the operator.
        """
        pass

    def process_state(self, state: State, port: int) -> Optional[State]:
        """
        Process an input State from the given link.
        The default implementation is to pass the State to all downstream operators.
        Inside a loop, a state of the loop that brings no name new to its input
        port is a copy, and is not handed over again. process_state gets a copy
        of a loop's state, to which it may add names but must not change one:
        the loop's state goes on with every name it arrived with and the names
        process_state adds, in the returned State or in place, also when it
        returns None, and a change to a loop variable, in the returned State
        or in place (inside a list or a dict too), fails the operator, naming
        the variable.
        :param state: State, a State from an input port to be processed.
        :param port: int, input port index of the current exhausted port.
        :return: State, producing one State object
        """
        return state

    def produce_state_on_start(self, port: int) -> Optional[State]:
        """
        Produce a State when the given link started.

        :param port: int, input port index of the current initialized port.
        :return: State, producing one State object
        """
        pass

    def produce_state_on_finish(self, port: int) -> Optional[State]:
        """
        Produce a State after the input port is exhausted.

        :param port: int, input port index of the current exhausted port.
        :return: State, producing one State object
        """
        pass


class TupleOperatorV2(Operator):
    """
    Base class for tuple-oriented operators. A concrete implementation must
    be provided upon using.
    """

    @abstractmethod
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        """
        Process an input Tuple from the given link.

        :param tuple_: Tuple, a Tuple from an input port to be processed.
        :param port: int, input port index of the current Tuple.
        :return: Iterator[Optional[TupleLike]], producing one TupleLike object at a
            time, or None.
        """
        yield

    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        """
        Callback when one input port is exhausted.

        :param port: int, input port index of the current exhausted port.
        :return: Iterator[Optional[TupleLike]], producing one TupleLike object at a
            time, or None.
        """
        yield


class SourceOperator(TupleOperatorV2):
    _Operator__internal_is_source = True

    @abstractmethod
    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
        """
        Produce Tuples or Tables. Used by the source operator only.

        :return: Iterator[Union[TupleLike, TableLike, None]], producing
            one TupleLike object, one TableLike object, or None, at a time.
        """
        yield

    @overrides.final
    def on_finish(self, port: int) -> Iterator[Optional[TupleLike]]:
        # TODO: change on_finish to output Iterator[Union[TupleLike, TableLike, None]]
        for i in require_yielded(self.produce(), "produce"):
            yield from all_output_to_tuple(i)

    @overrides.final
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield


class BatchOperator(TupleOperatorV2):
    """
    Base class for batch-oriented operators. A concrete implementation must
    be provided upon using.
    """

    BATCH_SIZE: int = 10  # must be a positive integer

    def __init__(self):
        super().__init__()
        self._validate_batch_size(self.BATCH_SIZE)

    @staticmethod
    @overrides.final
    def _validate_batch_size(value):
        if value is None:
            raise ValueError("BATCH_SIZE cannot be None.")
        if type(value) is not int:
            raise ValueError(f"BATCH_SIZE cannot be {type(value)}.")
        if value <= 0:
            raise ValueError("BATCH_SIZE should be positive.")

    def _get_batch_data(self) -> MutableMapping[int, List[Tuple]]:
        # Created on first use (not in __init__) so a subclass whose __init__
        # skips super().__init__() still works, like _get_template_decoder.
        if not hasattr(self, "_BatchOperator__batch_data"):
            self._validate_batch_size(self.BATCH_SIZE)
            self.__batch_data = defaultdict(list)
        return self.__batch_data

    @overrides.final
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        batch_data = self._get_batch_data()
        batch_data[port].append(tuple_)
        if self.BATCH_SIZE is not None and len(batch_data[port]) >= self.BATCH_SIZE:
            yield from self._process_batch(port)

    @overrides.final
    def _process_batch(self, port: int) -> Iterator[Optional[BatchLike]]:
        batch_data = self._get_batch_data()
        batch = Batch(
            pandas.DataFrame(
                [
                    batch_data[port].pop(0).as_series()
                    for _ in range(min(len(batch_data[port]), self.BATCH_SIZE))
                ]
            )
        )
        for output_batch in require_yielded(
            self.process_batch(batch, port), "process_batch"
        ):
            if output_batch is not None:
                if isinstance(output_batch, pandas.DataFrame):
                    # TODO: integrate into Batch as a helper function.
                    # convert from Batch to Tuple, only supports pandas.DataFrames for
                    # now.
                    for _, output_tuple in output_batch.iterrows():
                        yield output_tuple
                else:
                    yield output_batch

    @overrides.final
    def on_finish(self, port: int) -> Iterator[Optional[BatchLike]]:
        while len(self._get_batch_data()[port]) != 0:
            yield from self._process_batch(port)

    @abstractmethod
    def process_batch(self, batch: Batch, port: int) -> Iterator[Optional[BatchLike]]:
        """
        Process an input Batch from the given link. The Batch is represented as a
        pandas.DataFrame.

        :param batch: Batch, a batch to be processed.
        :param port: int, input port index of the current Batch.
        :return: Iterator[Optional[BatchLike]], producing one BatchLike object at a
            time, or None.
        """
        yield


class TableOperator(TupleOperatorV2):
    """
    Base class for table-oriented operators. A concrete implementation must
    be provided upon using.
    """

    def __init__(self):
        super().__init__()
        self._Operator__internal_is_source: bool = False

    def _get_table_data(self) -> Mapping[int, List[Tuple]]:
        # Created on first use (not in __init__) so a subclass whose __init__
        # skips super().__init__() still works, like _get_template_decoder.
        if not hasattr(self, "_TableOperator__table_data"):
            self.__table_data = defaultdict(list)
        return self.__table_data

    @overrides.final
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        self._get_table_data()[port].append(tuple_)
        yield

    def on_finish(self, port: int) -> Iterator[Optional[TableLike]]:
        table = self._collected_table(port)
        yield from require_yielded(self.process_table(table, port), "process_table")

    def _collected_table(self, port: int) -> Table:
        """The table collected on ``port`` so far."""
        rows = self._get_table_data()[port]
        schema = self.input_schemas.get(port)
        # A port that carried no rows has no tuples to read column names off,
        # and a table of no columns fails every operator that names one.
        return Table(rows) if rows or schema is None else Table.empty_of(schema)

    @abstractmethod
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        """
        Process an input Table from the given link. The Table is represented as a
        pandas.DataFrame.

        :param table: Table, a table to be processed.
        :param port: int, input port index of the current Tuple.
        :return: Iterator[Optional[TableLike]], producing one TableLike object at a
            time, or None.
        """
        yield


# ``table`` is the loop's input table, seeded by the runtime into the eval/exec
# namespaces the loop expressions run in. It is NOT user state: a user loop
# variable of the same name collides with it, so both operators raise on
# collision (see ``_reserved_name_error``) rather than silently dropping the
# user's value. The table itself never rides the State content: the LoopEnd
# runtime reads it from the Loop Start's input-port materialization at consume
# time and injects it via ``attach_loop_table``. The envelope names
# (``loop_counter`` / ``loop_start_id``) never enter user state -- they ride
# the StateFrame envelope (see ``core.models.payload``). The loop bookkeeping
# base URI is setup config, not state (see ``loopStartPortUris`` on the
# ``InitializeExecutorRequest`` proto).
_TABLE_KEY = "table"
# The paper calls the loop's input data D; the primitives may use either name.
_D_KEY = "D"
_RESERVED_STATE_KEYS: frozenset = frozenset({_TABLE_KEY, _D_KEY})

# The name under which a Loop Start's state lists the loop's own variables, the
# names it sends. Body operators may add names to the loop's state, so the Loop
# End reads which names are Loop Start's from this list, to save them for the
# next iteration (MainLoop._next_iteration_state). Like every name that starts
# and ends with two underscores, it belongs to the runtime and is never saved.
LOOP_VARIABLES = "__loop_variables__"


def _reserved_name_error(name: str) -> ValueError:
    return ValueError(
        f"'{name}' is reserved by the loop runtime (it is the loop's input "
        f"table); rename the loop variable."
    )


def _strip_reserved(state: State) -> State:
    """Return ``state`` without the runtime-reserved keys (``_RESERVED_STATE_KEYS``)."""
    return State(
        {key: value for key, value in state.items() if key not in _RESERVED_STATE_KEYS}
    )


# What a cell may define besides its variables: helpers, which no State could
# serialize and no later primitive needs as a value.
_HELPER_TYPES = (
    types.ModuleType,
    types.FunctionType,
    types.BuiltinFunctionType,
    types.MethodType,
    type,
)


def _user_variables(namespace: dict) -> State:
    """The control variables a primitive's namespace holds: every name it bound,
    without the reserved ``table`` / ``D``, Python's own ``__dunder__`` names
    (``__builtins__``, ``__annotations__``) and helpers such as an ``import``ed
    module, a ``def`` or a ``class``."""
    return _strip_reserved(
        State(
            {
                key: value
                for key, value in namespace.items()
                if not (key.startswith("__") and key.endswith("__"))
                and not isinstance(value, _HELPER_TYPES)
            }
        )
    )


def _check_reserved_kept(namespace: dict, table: Optional[Table]) -> None:
    """Raise if user code rebound (or deleted) ``table`` or ``D`` in ``namespace``.

    Both are the runtime's input table; stripping a rebound one would silently
    drop the user's value, so flag the collision instead.
    """
    for key in _RESERVED_STATE_KEYS:
        if namespace.get(key) is not table:
            raise _reserved_name_error(key)


def _compile_cell(code: str, filename: str):
    """Compile a cell into its statements and its trailing expression.

    As in a notebook cell, a last line that is a bare expression is the cell's
    value. Returns ``(statements, expression)``; ``expression`` is ``None`` when
    the cell ends in a statement or is empty. A single expression, such as
    ``table.iloc[[i]]`` or ``None``, is a cell with no statements before it.
    """
    # eval() ignored the leading whitespace of the one-line Outputs written
    # before Output was a cell; dedent keeps those valid.
    module = ast.parse(textwrap.dedent(code), filename, "exec")
    expression = None
    if module.body and isinstance(module.body[-1], ast.Expr):
        last = module.body.pop()
        expression = compile(ast.Expression(body=last.value), filename, "eval")
    return compile(module, filename, "exec"), expression


def _eval_loop_expr(expr: str, state: State, table: Optional[Table]):
    """Evaluate ``expr`` directly against the loop variables plus ``table``.

    Runs in a throwaway namespace seeded with the loop variables and ``table``
    so the seeded ``table`` neither leaks into nor is clobbered out of the
    persistent loop ``state``. Used by LoopEnd's ``condition``; LoopStart's
    ``output`` is a cell (see ``LoopStartOperator._run_output_cell``).

    The namespace is passed as ``eval`` globals (not a locals-only mapping):
    a generator expression / comprehension / lambda in the user's expression
    resolves its free variables against globals, so a locals-only namespace
    would raise ``NameError`` on otherwise-valid expressions like
    ``all(x > threshold for x in items)``. The namespace is discarded, so the
    ``__builtins__`` that ``eval`` injects into it does not matter here.
    """
    namespace = {**state, _TABLE_KEY: table, _D_KEY: table}
    return eval(expr, namespace)


def without_definitions(values: Mapping[str, Any]) -> State:
    """Return ``values`` without the modules, functions and classes among them,
    which an ``import``, a ``def`` or a ``class`` statement in a loop's code
    binds, and without every name that starts and ends with two underscores,
    such as the ``__annotations__`` (a dict of classes) Python binds for an
    annotated assignment and the ``__doc__`` it binds for a docstring. The
    code may use them, but none is a loop variable (and most could not be
    serialized), so neither the state a Loop Start sends nor what a Loop End
    saves for the next iteration carries them."""
    return State(
        {
            name: value
            for name, value in values.items()
            if not (
                (name.startswith("__") and name.endswith("__"))
                or inspect.ismodule(value)
                or inspect.isroutine(value)
                or inspect.isclass(value)
            )
        }
    )


class _RecordingNamespace(dict):
    """The namespace a loop's ``update`` runs in: it records each name a
    top-level statement stores to (an assignment, augmented or annotated, a
    ``for`` or ``with`` target, an import, a ``def`` or a ``class``), which
    ``exec`` hands to ``__setitem__`` on a namespace that is not a plain
    dict."""

    def __init__(self, values: Mapping[str, Any]) -> None:
        super().__init__(values)
        self.stored: set[str] = set()

    def __setitem__(self, name: str, value: Any) -> None:
        self.stored.add(name)
        super().__setitem__(name, value)


_UNBOUND = object()


class LoopStartOperator(TableOperator):
    """Base class for the runtime side of a Loop Start operator.

    The generator in ``LoopStartOpDesc.scala`` emits a thin
    ``ProcessLoopStartOperator(LoopStartOperator)`` subclass that hands the
    user-supplied ``initialization`` and ``output`` cells over in ``open()``
    and yields the output cell's data in ``process_table()``; all substantive
    logic lives here.

    Once the input data D is complete, ``initialization`` seeds
    ``self.state``, the values ``process_state`` merged in (the back edge)
    replace them, and the ``output`` cell sets this iteration's own;
    ``produce_state_on_finish`` emits those variables to the matching LoopEnd.
    The input table does NOT ride the state: the LoopEnd runtime reads it from
    this operator's input-port materialization at consume time
    (``loopStartPortUris``).
    ``loop_counter`` and the nested pass-through are owned by
    ``MainLoop._process_state_frame``, not this operator.

    Subclass contract: the generated subclass overrides ``open()`` and
    ``process_table()`` only; all other methods are ``@overrides.final``. After
    ``open()`` returns ``self.state`` holds only the user's loop variables --
    not the reserved ``table``; see the ``_RESERVED_STATE_KEYS`` module comment
    for the ``table`` vs envelope-borne counter/id split.
    """

    # The output cell handed over in open() and the data it left for the body.
    # Class-level defaults: a subclass that never calls run_output has an
    # empty cell, which sets nothing and sends no data.
    _output_code: str = ""
    _output_data: Optional[TableLike] = None
    # The same for the initialization cell: an empty one sets nothing.
    _initialization_code: str = ""
    _initialized: bool = False
    # The variables a continued loop resumes with (continue_from); None on a
    # loop's first iteration.
    _continuation: Optional[State] = None

    @overrides.final
    def process_state(self, state: State, port: int) -> Optional[State]:
        # First-entry only: merge upstream state into self.state. The nested
        # pass-through (a frame already stamped with a LoopStartId) and all
        # loop_counter bookkeeping are owned by the worker runtime
        # (main_loop._process_state_frame), so this operator never sees the
        # counter and never mutates the State it is handed.
        self.state.update(state)
        return None

    @overrides.final
    def run_initialization(self, initialization_code: str) -> None:
        # init() reads the input data D, which has not arrived when open() runs, so it is
        # kept and run once D is complete (see _initialize).
        self._initialization_code = initialization_code
        self._initialized = False
        self.state = State()

    @overrides.final
    def continue_from(self, variables: State) -> None:
        # A continuation resumes the loop with the variables its checkpoint
        # saved. They replace, rather than merge with, the ones Initialization
        # sets once D is complete (_initialize), so a name the previous Update
        # deleted stays deleted. What Initialization defines for the output
        # cell (a module, a function, a class) is never saved, so it stays.
        self._continuation = State(variables)
        self.state = State(variables)

    @overrides.final
    def run_output(self, output_code: str) -> None:
        # The output cell reads D too, so it is kept and run once D is complete,
        # right after init() and the back-edge values (see _initialize). It is
        # handed over here rather than in process_table: what it assigns are
        # control variables, and the runtime produces the state BEFORE it
        # drains on_finish, so the cell must be known by then.
        self._output_code = output_code

    def _initialize(self, table: Table) -> None:
        # Runs once, whichever of produce_state_on_finish / eval_output comes
        # first: init(), then the back-edge values, then the output cell.
        # Run the user's `initialization` to seed the loop variables, then keep
        # them as self.state. The namespace is passed as exec globals (not a
        # locals-only mapping) so a comprehension / generator expression /
        # lambda in the init resolves its free variables -- a locals-only
        # namespace raises NameError on otherwise-valid init code. exec injects
        # `__builtins__` into that globals dict, so drop it before it reaches
        # the persisted state (it is not JSON-serializable and would break the
        # State materialization on the back-edge). A user variable named
        # `table` is left in place so produce_state_on_finish flags the
        # collision rather than silently dropping it.
        if self._initialized:
            return
        self._initialized = True
        namespace: dict = {_TABLE_KEY: table, _D_KEY: table}
        exec(self._initialization_code, namespace)
        _check_reserved_kept(namespace, table)
        # A module, a function or a class init() defines stays, for the output
        # cell, but is not sent (produce_state_on_finish).
        variables = _strip_reserved(
            State(
                {
                    name: value
                    for name, value in namespace.items()
                    if not (name.startswith("__") and name.endswith("__"))
                }
            )
        )
        if self._continuation is not None:
            # Of what init() set, only its definitions stay (continue_from).
            sent = without_definitions(variables)
            variables = State(
                {
                    **{name: v for name, v in variables.items() if name not in sent},
                    **self._continuation,
                }
            )
        else:
            # A value that arrived before, in an upstream state that seeds the
            # first iteration (process_state), replaces the one init() set.
            variables.update(getattr(self, "state", None) or {})
        self.state = State(variables)
        self._output_data = self._run_output_cell(table)

    def _run_output_cell(self, table: Table) -> Optional[TableLike]:
        # Every name the output cell assigns becomes a control variable of this
        # iteration, replacing one from init() or the back edge; the value of a
        # trailing bare expression is the data sent to the body, and without
        # one the body gets no data, only the state. Statements and expression
        # run against one namespace, passed as globals (as in _initialize) so a
        # lambda / generator expression resolves its free names.
        statements, expression = _compile_cell(self._output_code, "<output>")
        namespace: dict = {**self.state, _TABLE_KEY: table, _D_KEY: table}
        exec(statements, namespace)
        # Checked before the expression runs, so a rebound D is reported as
        # such rather than as whatever the expression then does with it...
        _check_reserved_kept(namespace, table)
        data = None
        if expression is not None:
            # The trailing expression runs on a copy: as when Output was a
            # single eval()ed expression, a walrus in it binds no variable.
            scope = dict(namespace)
            data = eval(expression, scope)
            # ...and after, for a `(D := ...)` in the expression itself.
            _check_reserved_kept(scope, table)
        # Merged rather than replaced, so a `table` that arrived on the back
        # edge is still there for produce_state_on_finish to flag.
        self.state.update(_user_variables(namespace))
        return data

    @overrides.final
    def eval_output(self, table: Table) -> Optional[TableLike]:
        # The data the output cell left. The cell normally ran already, when
        # the state was produced; if on_finish comes first it runs here, once.
        # The data may be None: then the body gets no data, only the state.
        self._initialize(table)
        return self._output_data

    @overrides.final
    def produce_state_on_finish(self, port: int) -> State:
        # Emit the user's loop variables for the matching LoopEnd. The input
        # table does NOT ride the state: the LoopEnd runtime reads it from
        # this operator's input-port materialization at consume time
        # (loopStartPortUris). A user loop variable named `table` would be
        # silently shadowed by that injected table in the LoopEnd's
        # update/condition namespaces, so flag the collision here, and the
        # same for D. _initialize also runs the output cell, so what it
        # assigns is in the state; on_finish, which drains its data, runs after
        # this. A module, a function or a class the initialization defined
        # stays in self.state, for the output cell, but is not sent, and
        # neither is a name that starts and ends with two underscores
        # (without_definitions). The state lists the names it sends under
        # LOOP_VARIABLES, so the Loop End can tell them from the names a body
        # operator adds.
        self._initialize(self._collected_table(port))
        for key in _RESERVED_STATE_KEYS:
            if key in self.state:
                raise _reserved_name_error(key)
        variables = without_definitions(self.state)
        variables[LOOP_VARIABLES] = sorted(variables)
        return variables


class LoopEndOperator(TableOperator):
    """Base class for the runtime side of a Loop End operator.

    The generator in ``LoopEndOpDesc.scala`` emits a thin
    ``ProcessLoopEndOperator(LoopEndOperator)`` subclass that wires the
    user-supplied ``update`` expression into ``process_state(...)`` (via
    ``run_update``) and the ``condition`` expression into ``condition()`` (via
    ``eval_condition``); all substantive logic lives here.

    ``process_table`` yields each input table through as-is; ``process_state``
    runs the user's ``update`` (against the table the runtime attached via
    ``attach_loop_table``) and persists only user variables back into
    ``self.state``; ``condition()`` decides whether the worker takes the back-edge.

    Subclass contract: the generated subclass overrides ``process_state()`` and
    ``condition()`` only; all other methods are ``@overrides.final``.
    ``self.state`` / ``self._loop_table`` start empty and are populated only by
    ``run_update`` on the matching-loop consume, so ``condition()`` returns
    ``False`` until that first consume -- a LoopEnd that never consumed a
    matching state (e.g. an inner LoopEnd that only forwarded outer-loop
    pass-through state) must not fire the back-edge. Reserved names: see
    ``_RESERVED_STATE_KEYS``.
    """

    def __init__(self):
        super().__init__()
        # The runtime calls condition() on every LoopEnd, including one
        # that never consumed a matching state (an inner LoopEnd that only
        # forwarded outer-loop pass-through state, or a loop that completed
        # without a matching-branch consume). run_update is what populates
        # self.state / self._loop_table, so initialize them here to avoid
        # AttributeError; a None _loop_table means "nothing consumed yet" and
        # condition() short-circuits to False (see eval_condition).
        self.state: State = State()
        # Set by the runtime (attach_loop_table) right before the matching
        # consume and taken (cleared) by run_update. The clear is defensive
        # rather than load-bearing today -- a worker instance handles a single
        # iteration (workers are recreated per region execution), so there is
        # no second consume within one instance for a stale table to leak
        # into -- but nothing may run an update against a table it was not
        # explicitly handed. It stays separate from _loop_table because
        # _loop_table doubles as the "consumed" marker that condition()
        # short-circuits on, and only a SUCCESSFUL update may set that.
        self._attached_table: Optional[Table] = None
        self._loop_table: Optional[Table] = None
        # The names the user's `update` bound at top level when it ran,
        # recorded by a successful run_update. Like Loop Start's variables,
        # they are the loop's own variables, so the runtime saves them for the
        # next iteration even when only a name a body operator sent carried
        # them (MainLoop._next_iteration_state).
        self.bound_names: frozenset[str] = frozenset()

    @overrides.final
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        yield table

    @overrides.final
    def attach_loop_table(self, table: Table) -> None:
        # Runtime-only hook: MainLoop reads the loop's input table from the
        # Loop Start's input-port materialization (loopStartPortUris) and
        # attaches it here right before the matching consume, so the table
        # never has to ride inside the State content through the loop body.
        self._attached_table = table

    @overrides.final
    def run_update(self, update_code: str, state: State) -> None:
        # Run the user's `update` in a throwaway namespace seeded with the
        # incoming loop variables and the input table, then persist the user
        # variables back into self.state. The table is attached by the runtime
        # (attach_loop_table) from the Loop Start's input materialization; on
        # a successful update it is kept on self._loop_table so condition()
        # can read it afterwards.
        if self._attached_table is None:
            raise RuntimeError(
                "loop input table was not attached before the update; the "
                "runtime must call attach_loop_table on the matching consume"
            )
        input_table = self._attached_table
        # Take it: a later iteration that never got a table must raise above
        # rather than silently run the update against the previous one.
        self._attached_table = None
        namespace = _RecordingNamespace(
            {**state, _TABLE_KEY: input_table, _D_KEY: input_table}
        )
        before = dict(namespace)
        # Pass the namespace as exec globals (not a locals-only mapping) so a
        # comprehension / generator expression / lambda in the user's `update`
        # resolves its free variables -- a locals-only namespace raises
        # NameError on otherwise-valid update code. exec injects `__builtins__`
        # into that globals dict; drop it so it does not leak into self.state.
        exec(update_code, namespace)
        namespace.pop("__builtins__", None)
        # `table` is runtime-owned; a user `update` that rebinds (or deletes)
        # it (a loop variable named `table`) would be silently dropped by the
        # strip below, so flag the collision instead.
        for key in _RESERVED_STATE_KEYS:
            if namespace.get(key) is not input_table:
                raise _reserved_name_error(key)
        self._loop_table = input_table
        # The names the update bound at top level as it ran: each name a
        # top-level statement stored to, also when it stored the object the
        # name already held (`best = max(best, score)`), and each name that got
        # another object some other way, which Python stores without
        # __setitem__ (a `global` statement in a function the update called, or
        # a walrus target in a comprehension). A name bound only inside a
        # comprehension, a generator expression or a function is none of them.
        self.bound_names = frozenset(
            name
            for name, value in namespace.items()
            if name in namespace.stored or before.get(name, _UNBOUND) is not value
        )
        self.state = _strip_reserved(namespace)

    @overrides.final
    def eval_condition(self, condition_expr: str) -> bool:
        # No matching state was consumed (run_update never ran, so _loop_table
        # is still None): the loop never iterated here, so do not continue.
        # Returning False also avoids evaluating the user's condition against
        # loop variables that don't exist yet (which would raise NameError).
        if self._loop_table is None:
            return False
        return _eval_loop_expr(condition_expr, self.state, self._loop_table)

    @abstractmethod
    def condition(self) -> bool:
        pass
