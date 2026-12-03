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

"""
Route a UDF's output to one of the operator's output ports.

A UDF with one output port yields bare values (a TupleLike, a Tuple, a
TableLike, a Batch or None), which go to port 0. A UDF with two or more output
ports wraps every output, port 0 included: ``yield PortOutput(value, port=1)``.
A bare value there raises a ValueError rather than guessing a port.
"""

from dataclasses import dataclass
from numbers import Integral
from typing import Any


@dataclass(frozen=True)
class PortOutput:
    """
    A value a UDF yields, addressed to one output port.

    :param value: anything a UDF may yield today: a TupleLike, a Tuple, a
        TableLike (pandas.DataFrame, Table, List[TupleLike]), a Batch, or None.
    :param port: the 0-based index of the (external) output port the value is
        sent to.

    Example::

        yield PortOutput(tuple_, port=0)  # port 0
        yield PortOutput(tuple_, port=1)  # port 1
    """

    value: Any
    port: int

    def __post_init__(self) -> None:
        # bool is an int subclass, but PortOutput(x, True) is a mistake.
        if not isinstance(self.port, Integral) or isinstance(self.port, bool):
            raise TypeError(
                f"PortOutput port must be an int, got {type(self.port).__name__} "
                f"{self.port!r}"
            )
        # Accept integer types such as numpy.int64 (a port read from a
        # DataFrame), stored as a plain int.
        object.__setattr__(self, "port", int(self.port))
        if self.port < 0:
            raise ValueError(
                f"PortOutput port must be a non-negative output port index, "
                f"got {self.port}"
            )
        if isinstance(self.value, PortOutput):
            raise TypeError(
                "PortOutput cannot wrap another PortOutput; yield "
                f"PortOutput(value, port) once, got a PortOutput for port "
                f"{self.value.port} wrapped for port {self.port}"
            )
