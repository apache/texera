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

package org.apache.texera.amber.engine.architecture.coordinator.promisehandlers

import com.twitter.util.Future
import org.apache.texera.amber.engine.architecture.coordinator.CoordinatorAsyncRPCHandlerInitializer
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  AsyncRPCContext,
  JumpToOperatorRegionRequest
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.EmptyReturn
import org.apache.texera.amber.util.VirtualIdentityUtils

trait JumpToOperatorRegionHandler {
  this: CoordinatorAsyncRPCHandlerInitializer =>

  override def jumpToOperatorRegion(
      msg: JumpToOperatorRegionRequest,
      ctx: AsyncRPCContext
  ): Future[EmptyReturn] = {
    val manager = cp.workflowExecutionManager
    manager.schedule.levelSets
      .collectFirst {
        case (level, regions)
            if regions.exists(_.getOperators.exists(_.id.logicalOpId == msg.targetOperatorId)) =>
          level
      }
      .foreach { targetLevel =>
        manager.markLoopContinuation(
          msg.targetOperatorId,
          VirtualIdentityUtils.getPhysicalOpId(ctx.sender).logicalOpId
        )
        manager.schedule = manager.schedule.copy(initialLevelIndex = targetLevel)
      }
    EmptyReturn()
  }
}
