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

import numpy
import pandas
import pytest

from core.models import PortOutput, Table, Tuple


class TestPortOutput:
    @pytest.mark.parametrize("port", [0, 1, 7])
    def test_accepts_a_non_negative_int_port(self, port):
        output = PortOutput({"a": 1}, port=port)
        assert output.port == port
        assert output.value == {"a": 1}

    def test_port_can_be_given_positionally(self):
        assert PortOutput({"a": 1}, 2).port == 2

    @pytest.mark.parametrize(
        "value",
        [
            None,
            {"a": 1},
            Tuple({"a": 1}),
            [{"a": 1}, {"a": 2}],
            pandas.DataFrame({"a": [1]}),
            Table([{"a": 1}]),
        ],
    )
    def test_wraps_every_value_a_udf_may_yield(self, value):
        assert PortOutput(value, port=1).value is value

    def test_accepts_a_numpy_int_port_as_a_plain_int(self):
        # A port read from a DataFrame column is a numpy integer.
        output = PortOutput({"a": 1}, port=pandas.Series([1])[0])
        assert output.port == 1
        assert type(output.port) is int

    def test_rejects_a_negative_port(self):
        with pytest.raises(ValueError, match="-1"):
            PortOutput({"a": 1}, port=-1)

    @pytest.mark.parametrize("port", ["1", 1.0, None, True, False, numpy.bool_(True)])
    def test_rejects_a_non_int_port(self, port):
        # bool is an int subclass; PortOutput(x, True) is almost certainly a
        # mistake, so it is rejected like any other non-int.
        with pytest.raises(TypeError, match="port"):
            PortOutput({"a": 1}, port=port)

    def test_rejects_a_nested_port_output(self):
        # A nested PortOutput names two ports for one value; refusing it at
        # construction is clearer than silently picking one of them.
        with pytest.raises(TypeError, match="PortOutput"):
            PortOutput(PortOutput({"a": 1}, port=1), port=2)

    def test_is_frozen(self):
        output = PortOutput({"a": 1}, port=1)
        with pytest.raises(AttributeError):
            output.port = 2

    def test_is_exported_from_the_udf_sdk(self):
        import pytexera

        assert pytexera.PortOutput is PortOutput
        assert "PortOutput" in pytexera.__all__
