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

import com.twitter.util.Duration
import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.core.workflow.WorkflowContext.{
  DEFAULT_EXECUTION_ID,
  DEFAULT_WORKFLOW_ID
}
import org.apache.texera.amber.core.workflow.{
  GlobalPortIdentity,
  PhysicalOp,
  PhysicalPlan,
  PortIdentity,
  WorkflowContext
}
import org.apache.texera.amber.engine.architecture.RpcHandlerFixture.captureOutput
import org.apache.texera.amber.engine.architecture.coordinator.{
  CoordinatorAsyncRPCHandlerInitializer,
  CoordinatorConfig,
  CoordinatorProcessor
}
import org.apache.texera.amber.engine.architecture.coordinator.execution.RegionExecution
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.ControlInvocation
import org.apache.texera.amber.engine.architecture.scheduling.{Region, RegionIdentity}
import org.apache.texera.amber.engine.common.BarePhysicalPlanFixture
import org.apache.texera.amber.engine.common.ambermessage.WorkflowFIFOMessage
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.amber.util.VirtualIdentityUtils
import org.scalatest.Assertions.assert

import scala.collection.mutable.ArrayBuffer

/** Shared coordinator processor fixture and control-invocation collectors for promise-handler specs. */
trait CoordinatorMessageFixture extends BarePhysicalPlanFixture {

  protected val awaitTimeout: Duration = Duration.fromSeconds(1)

  protected def mkPhysicalOp(logicalOpId: String, layerName: String = "main"): PhysicalOp =
    op(logicalOpId, layerName, DEFAULT_WORKFLOW_ID, DEFAULT_EXECUTION_ID)

  protected def mkWorkerId(physicalOp: PhysicalOp, index: Int): ActorVirtualIdentity =
    VirtualIdentityUtils.createWorkerIdentity(DEFAULT_WORKFLOW_ID, physicalOp.id, index)

  protected def createCoordinatorFixture(
      initialPlan: Option[PhysicalPlan] = None
  ): (CoordinatorAsyncRPCHandlerInitializer, ArrayBuffer[WorkflowFIFOMessage]) =
    captureOutput { outputHandler =>
      val cp = new CoordinatorProcessor(
        new WorkflowContext(),
        CoordinatorConfig(None, None, None, None),
        COORDINATOR,
        outputHandler
      )
      initialPlan.foreach(plan => cp.workflowScheduler.physicalPlan = plan)
      new CoordinatorAsyncRPCHandlerInitializer(cp)
    }

  /** Calls a handler on a fresh coordinator and returns its result with the messages it sent. */
  protected def invokeCoordinator[T](
      invoke: CoordinatorAsyncRPCHandlerInitializer => T
  ): (T, ArrayBuffer[WorkflowFIFOMessage]) = {
    val (init, sent) = createCoordinatorFixture()
    (invoke(init), sent)
  }

  /** A fresh coordinator whose physical plan holds `operators` and no links. */
  protected def coordinatorWithOperators(
      operators: PhysicalOp*
  ): (CoordinatorAsyncRPCHandlerInitializer, ArrayBuffer[WorkflowFIFOMessage]) =
    createCoordinatorFixture(Some(PhysicalPlan(operators.toSet, Set.empty)))

  /**
    * Seed one region execution owning the given operators and workers. A region execution is
    * completed exactly when all of its ports are completed, so declaring one output port per
    * operator gives each test a switch between the running set and the completed set. Every
    * operator needs at least one worker: a port with no worker executions counts as completed,
    * so a running region could not be seeded without one.
    */
  protected def seedOutputRegion(
      init: CoordinatorAsyncRPCHandlerInitializer,
      regionId: Long,
      workersByOp: Seq[(PhysicalOp, Seq[ActorVirtualIdentity])],
      completed: Boolean = false
  ): RegionExecution = {
    val outputPort = PortIdentity()
    val region = Region(
      RegionIdentity(regionId),
      physicalOps = workersByOp.map(_._1).toSet,
      physicalLinks = Set.empty,
      ports = workersByOp.map {
        case (physicalOp, _) => GlobalPortIdentity(physicalOp.id, outputPort, input = false)
      }.toSet
    )
    val regionExecution = init.cp.workflowExecution.initRegionExecution(region)
    workersByOp.foreach {
      case (physicalOp, workerIds) =>
        val operatorExecution = regionExecution.initOperatorExecution(physicalOp.id)
        workerIds.foreach { workerId =>
          val workerExecution = operatorExecution.initWorkerExecution(workerId)
          if (completed) {
            workerExecution.getOutputPortExecution(outputPort).setCompleted()
          }
        }
    }
    assert(regionExecution.isCompleted == completed)
    regionExecution
  }

  protected def controlInvocations(sent: ArrayBuffer[WorkflowFIFOMessage]): Seq[ControlInvocation] =
    sent.toSeq.collect {
      case WorkflowFIFOMessage(_, _, invocation: ControlInvocation) => invocation
    }

  protected def controlInvocationsNamed(
      sent: ArrayBuffer[WorkflowFIFOMessage],
      methodName: String
  ): Seq[ControlInvocation] =
    controlInvocations(sent).filter(_.methodName == methodName)
}
