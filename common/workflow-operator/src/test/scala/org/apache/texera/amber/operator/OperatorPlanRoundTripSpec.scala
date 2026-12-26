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

import com.fasterxml.jackson.annotation.JsonSubTypes
import org.apache.texera.amber.core.executor.OpExecWithClassName
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{OperatorIdentity, PhysicalOpIdentity}
import org.apache.texera.amber.core.workflow.PhysicalPlanRoundTrip.assertRoundTrips
import org.apache.texera.amber.core.workflow.{
  ExecutablePhysicalPlan,
  OutputPort,
  PhysicalLink,
  PhysicalOp,
  PhysicalPlan,
  PortIdentity,
  WorkflowContext
}
import org.apache.texera.amber.operator.dummy.DummyOpDesc
import org.apache.texera.amber.operator.hashJoin.HashJoinOpDesc
import org.apache.texera.amber.operator.intervalJoin.IntervalJoinOpDesc
import org.apache.texera.amber.operator.sortPartitions.SortPartitionsOpDesc
import org.scalatest.flatspec.AnyFlatSpec

class OperatorPlanRoundTripSpec extends AnyFlatSpec {

  // DummyOpDesc is only a placeholder on the canvas: it has no physical operator.
  private val operatorTypes = classOf[LogicalOp]
    .getAnnotation(classOf[JsonSubTypes])
    .value
    .filterNot(_.value == classOf[DummyOpDesc])

  private val context = new WorkflowContext()
  private val schema = Schema().add("column", AttributeType.STRING)

  /** Sets what an operator partitions its input on, which has no default. */
  private def configured(operator: LogicalOp): LogicalOp = {
    operator match {
      case join: HashJoinOpDesc[_] =>
        join.buildAttributeName = "column"
        join.probeAttributeName = "column"
      case join: IntervalJoinOpDesc =>
        join.leftAttributeName = "column"
        join.rightAttributeName = "column"
      case sort: SortPartitionsOpDesc => sort.sortAttributeName = "column"
      case _                          =>
    }
    operator
  }

  /**
    * `plan` as it is in a compiled workflow: each input port gets its tuples from another operator,
    * and each port has a schema and lists its links.
    */
  private def completed(plan: PhysicalPlan): PhysicalPlan = {
    val sourcePort = OutputPort(PortIdentity())
    val source = PhysicalOp(
      PhysicalOpIdentity(OperatorIdentity("source"), "main"),
      context.workflowId,
      context.executionId,
      OpExecWithClassName("source")
    ).withOutputPorts(List(sourcePort))
    val unlinked = for {
      op <- plan.operators
      port <- op.inputPorts.keys
      if !plan.links.exists(link => link.toOpId == op.id && link.toPortId == port)
    } yield PhysicalLink(source.id, sourcePort.id, op.id, port)
    val links = plan.links ++ unlinked
    val operators = (plan.operators + source).map { op =>
      op.copy(
        inputPorts = op.inputPorts.map {
          case (id, (port, _, _)) =>
            val ofPort = links.filter(link => link.toOpId == op.id && link.toPortId == id)
            id -> (port, ofPort.toList, Right(schema))
        },
        outputPorts = op.outputPorts.map {
          case (id, (port, _, _)) =>
            val ofPort = links.filter(link => link.fromOpId == op.id && link.fromPortId == id)
            id -> (port, ofPort.toList, Right(schema))
        }
      )
    }
    PhysicalPlan(operators, links)
  }

  private def executable(plan: PhysicalPlan): ExecutablePhysicalPlan =
    ExecutablePhysicalPlan(
      context.workflowId,
      context.executionId,
      context.workflowSettings,
      context.warehouse,
      context.matchedResults,
      plan
    )

  "The physical plan of every operator type" should "round-trip through JSON unchanged" in {
    assert(operatorTypes.length > 100)
    operatorTypes.foreach { operatorType =>
      withClue(s"${operatorType.name}: ") {
        val operator =
          operatorType.value.getDeclaredConstructor().newInstance().asInstanceOf[LogicalOp]
        val plan =
          configured(operator).getPhysicalPlan(context.workflowId, context.executionId)
        assertRoundTrips(executable(completed(plan)))
      }
    }
  }
}
