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

import org.apache.texera.amber.core.executor.OpExecWithClassName
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.reflect.ClassTag

/** A spec of operator descriptors, building their physical ops in one workflow and execution. */
abstract class OperatorDescSpec extends AnyFlatSpec with Matchers {

  protected val workflowId = WorkflowIdentity(1L)
  protected val executionId = ExecutionIdentity(1L)

  /** Fails unless the op runs the named JVM executor, and returns its serialized descriptor. */
  protected def expectJvmExecutor(physical: PhysicalOp, expectedClassName: String): String =
    physical.opExecInitInfo match {
      case OpExecWithClassName(className, descString) =>
        className shouldBe expectedClassName
        descString
      case other => fail(s"expected OpExecWithClassName, got $other")
    }

  /** Pins the op's port identities, not just their counts, to the ones the descriptor declares. */
  protected def assertDeclaredPorts(op: LogicalOp, physical: PhysicalOp): Unit = {
    physical.inputPorts.keySet shouldBe op.operatorInfo.inputPorts.map(_.id).toSet
    physical.outputPorts.keySet shouldBe op.operatorInfo.outputPorts.map(_.id).toSet
  }

  /** Reads a descriptor from JSON through the polymorphic base, and fails unless it is a `D`. */
  protected def restore[D <: LogicalOp: ClassTag](json: String): D = {
    val restored = objectMapper.readValue(json, classOf[LogicalOp])
    restored shouldBe a[D]
    restored.asInstanceOf[D]
  }

  /** Serializes a descriptor and reads it back through the polymorphic base. */
  protected def roundTrip[D <: LogicalOp: ClassTag](desc: D): D =
    restore[D](objectMapper.writeValueAsString(desc))
}
