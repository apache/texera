/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.amber.operator.filter

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.operator.{ReconfigurationStub, StatelessReconfigurationBehaviors}
import org.scalatest.flatspec.AnyFlatSpec

class FilterOpDescSpec extends AnyFlatSpec with StatelessReconfigurationBehaviors {

  // Test-only concrete subclass — same shape as the MapOpDesc stub; the
  // two abstract bases share the same `runtimeReconfiguration` contract.
  private class StubFilterDesc extends FilterOpDesc with ReconfigurationStub {
    override def getPhysicalOp(
        workflowId: WorkflowIdentity,
        executionId: ExecutionIdentity
    ): PhysicalOp = recordPhysicalOp(workflowId, executionId)
  }

  statelessReconfiguration("FilterOpDesc", classOf[FilterOpDesc], () => new StubFilterDesc)
}
