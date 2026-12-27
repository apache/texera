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

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from core.architecture.handlers.control.initialize_executor_handler import (
    InitializeExecutorHandler,
)
from proto.org.apache.texera.amber.core import OpExecInitInfo, OpExecWithCode
from proto.org.apache.texera.amber.engine.architecture.rpc import (
    EmptyReturn,
    InitializeExecutorRequest,
)


def _initialize(handler, **kwargs) -> EmptyReturn:
    request = InitializeExecutorRequest(
        op_exec_init_info=OpExecInitInfo(
            op_exec_with_code=OpExecWithCode(code="# code", language="python")
        ),
        **kwargs,
    )
    return asyncio.run(handler.initialize_executor(request))


@pytest.fixture
def handler() -> InitializeExecutorHandler:
    context = SimpleNamespace(executor_manager=MagicMock())
    return InitializeExecutorHandler(context)


class TestInitializeExecutorHandler:
    def test_returns_empty_return_and_initializes_executor(self, handler):
        # is_source is set to the non-default value so the assertion tells
        # req.is_source apart from a hard-coded False.
        result = _initialize(handler, is_source=True)
        assert isinstance(result, EmptyReturn)
        handler.context.executor_manager.initialize_executor.assert_called_once_with(
            "# code", True, "python"
        )

    def test_stores_loop_start_port_uris_on_context(self, handler):
        # The loop-back write addresses (LoopStart op id -> its input port's
        # state URI) are per-operator setup config delivered on this RPC; the
        # handler must expose them on the context for a Loop End's
        # _jump_to_loop_start to select by the frame-carried loop_start_id.
        _initialize(handler, loop_start_port_uris={"loop-start-1": "vfs:///x"})
        assert handler.context.loop_start_port_uris == {"loop-start-1": "vfs:///x"}

    def test_defaults_to_empty_map_for_plans_without_loops(self, handler):
        # betterproto defaults an absent map field to {}; the handler must
        # store that default rather than leaving stale config behind (a
        # recreated worker re-runs initialize_executor every region run).
        handler.context.loop_start_port_uris = {"stale": "vfs:///old"}
        _initialize(handler)
        assert handler.context.loop_start_port_uris == {}
