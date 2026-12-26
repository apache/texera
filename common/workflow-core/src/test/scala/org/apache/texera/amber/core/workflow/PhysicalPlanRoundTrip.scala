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

import org.apache.texera.amber.core.tuple.Schema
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
  def assertRoundTrips(plan: ExecutablePhysicalPlan): String = {
    val json = PhysicalPlanSerde.serialize(plan)
    val deserialized = PhysicalPlanSerde.deserialize(json)
    assertSame(plan, deserialized)
    assert(
      PhysicalPlanSerde.serialize(deserialized) == json,
      "the deserialized plan serializes to other JSON"
    )
    json
  }

  /**
    * Fails unless `deserialized` is `original`, but for the functions that derived the schemas and
    * the order of an operator's ports and their links, which are not serialized.
    */
  def assertSame(original: ExecutablePhysicalPlan, deserialized: ExecutablePhysicalPlan): Unit = {
    assert(deserialized.copy(physicalPlan = original.physicalPlan) == original)
    val (plan, deserializedPlan) = (original.physicalPlan, deserialized.physicalPlan)
    assert(deserializedPlan.links == plan.links)
    assert(deserializedPlan.operators.map(_.id) == plan.operators.map(_.id))
    plan.operators.foreach { op =>
      val deserializedOp = deserializedPlan.getOperator(op.id)
      assert(
        deserializedOp.copy(
          inputPorts = op.inputPorts,
          outputPorts = op.outputPorts,
          propagateSchema = op.propagateSchema
        ) == op
      )
      assert(comparable(deserializedOp.inputPorts) == comparable(op.inputPorts))
      assert(comparable(deserializedOp.outputPorts) == comparable(op.outputPorts))
    }
  }

  // With the links of each port sorted, and with the attribute names, because an attribute also
  // equals one with its name in another case.
  private def comparable[Port](
      ports: Map[PortIdentity, (Port, List[PhysicalLink], Either[Throwable, Schema])]
  ): Map[PortIdentity, Any] =
    ports.transform {
      case (_, (port, links, schema)) =>
        val names = schema.map(_.attributes.map(_.getName))
        (port, links.sortBy(_.toProtoString), schema, names)
    }
}
