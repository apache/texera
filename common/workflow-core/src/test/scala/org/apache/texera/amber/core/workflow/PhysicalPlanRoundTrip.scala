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

/**
  * For the specs of whatever makes a plan: the plan must be the same after it is serialized and
  * deserialized.
  */
object PhysicalPlanRoundTrip extends Assertions {

  /**
    * Serializes the plan, deserializes it, and fails unless that gives the same plan again.
    *
    * @return the plan's JSON
    */
  def assertRoundTrips(executionPlan: ExecutionPlan): String = {
    val json = PhysicalPlanSerde.serialize(executionPlan)
    val deserialized = PhysicalPlanSerde.deserialize(json)
    assertSame(executionPlan, deserialized)
    assert(
      PhysicalPlanSerde.serialize(deserialized) == json,
      "the deserialized plan serializes to other JSON"
    )
    json
  }

  /**
    * Fails unless `deserialized` is `original`, but for what is not serialized: the computing unit,
    * and the functions that derived the schemas.
    */
  def assertSame(original: ExecutionPlan, deserialized: ExecutionPlan): Unit = {
    assert(deserialized.context.workflowId == original.context.workflowId)
    assert(deserialized.context.executionId == original.context.executionId)
    assert(deserialized.context.workflowSettings == original.context.workflowSettings)
    assert(deserialized.context.warehouse == original.context.warehouse)
    assert(deserialized.context.matchedResults == original.context.matchedResults)
    assert(deserialized.plan.links == original.plan.links)
    assert(deserialized.plan.operators.map(_.id) == original.plan.operators.map(_.id))
    original.plan.operators.foreach { op =>
      val deserializedOp = deserialized.plan.getOperator(op.id)
      assert(deserializedOp.copy(propagateSchema = op.propagateSchema) == op)
      // Maps and attributes also equal those in another order, or with names in another case.
      assert(portsOf(deserializedOp) == portsOf(op))
    }
  }

  private def portsOf(op: PhysicalOp): List[Any] =
    (op.inputPorts.toList ++ op.outputPorts.toList).map {
      case (id, (port, links, schema)) =>
        (id, port, links, schema.map(_.attributes.map(attribute => attribute.getName)))
    }
}
