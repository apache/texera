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

package org.apache.texera.amber.operator

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.scalatest.flatspec.AnyFlatSpecLike

import java.lang.reflect.Modifier
import scala.reflect.{ClassTag, classTag}

/**
  * The base-independent half of a test-only stub for an abstract descriptor: a placeholder
  * operator info, and a `getPhysicalOp` stand-in that records the ids it receives (or throws the
  * configured failure) and returns `null`. Casting `null` to PhysicalOp is acceptable here: the
  * production `runtimeReconfiguration` just wraps the return value in `Success((_, None))`
  * without inspecting it. This trait is not a LogicalOp, so a stub still gets LogicalOp only from
  * the abstract descriptor it extends.
  */
trait ReconfigurationStub {
  var calls: List[(WorkflowIdentity, ExecutionIdentity)] = Nil
  var failure: Option[RuntimeException] = None

  def operatorInfo: OperatorInfo =
    OperatorInfo(
      "Stub",
      "stub",
      OperatorGroupConstants.UTILITY_GROUP,
      inputPorts = List.empty,
      outputPorts = List.empty
    )

  protected def recordPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp = {
    failure.foreach(e => throw e)
    calls = calls :+ ((workflowId, executionId))
    null.asInstanceOf[PhysicalOp]
  }
}

/** The `runtimeReconfiguration` contract that the Filter and Map abstract bases share. */
trait StatelessReconfigurationBehaviors extends AnyFlatSpecLike {

  private val workflowId = WorkflowIdentity(7L)
  private val executionId = ExecutionIdentity(11L)

  /**
    * Registers the abstract-class shape and reconfiguration cases for the abstract descriptor `B`,
    * under its simple name. The stub has to extend `B`, so a spec cannot register another
    * descriptor's stub under that name, and the LogicalOp check stays compile-time enforced: the
    * stub is a LogicalOp only through `B`.
    */
  protected def statelessReconfiguration[B <: LogicalOp: ClassTag](
      newStub: () => B with ReconfigurationStub
  ): Unit = {
    val descriptor = classTag[B].runtimeClass
    val descriptorName = descriptor.getSimpleName

    descriptorName should "be declared abstract (cannot be instantiated directly)" in {
      assert(Modifier.isAbstract(descriptor.getModifiers))
    }

    it should "extend LogicalOp (compile-time enforced)" in {
      val s: LogicalOp = newStub()
      assert(s != null)
    }

    // runtimeReconfiguration delegates to newOpDesc and ignores oldOpDesc.
    s"$descriptorName.runtimeReconfiguration" should
      "delegate to newOpDesc.getPhysicalOp with the supplied workflow/execution ids" in {
      val oldDesc = newStub()
      val newDesc = newStub()
      val result = oldDesc.runtimeReconfiguration(workflowId, executionId, oldDesc, newDesc)
      assert(result.isSuccess)
      assert(newDesc.calls == List((workflowId, executionId)))
    }

    it should "not call oldOpDesc.getPhysicalOp" in {
      val oldDesc = newStub()
      val newDesc = newStub()
      oldDesc.runtimeReconfiguration(workflowId, executionId, oldDesc, newDesc)
      assert(oldDesc.calls == Nil)
    }

    it should "return None for the StateTransferFunc slot" in {
      val oldDesc = newStub()
      val newDesc = newStub()
      val result = oldDesc.runtimeReconfiguration(workflowId, executionId, oldDesc, newDesc)
      val (_, transferOpt) = result.get
      assert(transferOpt.isEmpty)
    }

    it should "propagate exceptions from newOpDesc.getPhysicalOp (not catch them)" in {
      val oldDesc = newStub()
      val throwingDesc = newStub()
      throwingDesc.failure = Some(new RuntimeException("sentinel:newDesc"))
      val ex = intercept[RuntimeException] {
        oldDesc.runtimeReconfiguration(workflowId, executionId, oldDesc, throwingDesc)
      }
      assert(ex.getMessage == "sentinel:newDesc")
    }
  }
}
