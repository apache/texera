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

from proto.org.apache.texera.amber.engine.architecture.rpc import (
    EmptyRequest,
    EmptyReturn,
)

from core.architecture.handlers.control.control_handler_base import ControlHandler


class OpenExecutorHandler(ControlHandler):
    async def open_executor(self, req: EmptyRequest) -> EmptyReturn:
        # Begin the UDF execution span (issue #9850) before user open() runs, so
        # the whole execution (open -> process -> close) is one span on the run's
        # timeline and an exception thrown in open() is recorded against it.
        from core.util.otel import get_udf_telemetry

        get_udf_telemetry().start_execution(
            worker_id=str(self.context.worker_id),
            operator_id=self.context.executor_manager.operator_module_name,
        )
        self.context.executor_manager.executor.open()
        return EmptyReturn()
