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

package org.apache.texera.amber.core.workflow

import org.scalatest.Assertions

/** For the specs of whatever makes a plan: the plan must read back from its text as it was. */
object PhysicalPlanRoundTrip extends Assertions {

  /**
    * Writes the plan, reads it back, and fails unless that gives the same plan again.
    *
    * @return the plan's text
    */
  def assertRoundTrips(execution: ExecutionPlan): String = {
    val json = PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(execution))
    val read = PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(json))
    assertSame(execution, read)
    assert(
      PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(read)) == json,
      "the plan that was read back is written as another text"
    )
    json
  }

  /**
    * Fails unless `read` is `original`, but for what no plan's text holds: the computing unit, and
    * the functions that derived the schemas.
    */
  def assertSame(original: ExecutionPlan, read: ExecutionPlan): Unit = {
    assert(read.context.workflowId == original.context.workflowId)
    assert(read.context.executionId == original.context.executionId)
    assert(read.context.workflowSettings == original.context.workflowSettings)
    assert(read.context.warehouse == original.context.warehouse)
    assert(read.context.costHints == original.context.costHints)
    assert(read.replay == original.replay)
    assert(read.replayLog == original.replayLog)
    assert(read.namespace == original.namespace)
    assert(read.plan.links == original.plan.links)
    assert(read.plan.operators.map(_.id) == original.plan.operators.map(_.id))
    original.plan.operators.foreach { op =>
      val readOp = read.plan.getOperator(op.id)
      assert(readOp.copy(propagateSchema = op.propagateSchema) == op)
      // Maps and attributes also equal those in another order, or with names in another case.
      assert(portsOf(readOp) == portsOf(op))
    }
  }

  private def portsOf(op: PhysicalOp): List[Any] =
    (op.inputPorts.toList ++ op.outputPorts.toList).map {
      case (id, (port, links, schema)) =>
        (id, port, links, schema.map(_.attributes.map(attribute => attribute.getName)))
    }
}
