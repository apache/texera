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

package org.apache.texera.amber.engine.e2e

import org.apache.texera.amber.core.workflow.{PortIdentity, WorkflowContext}
import org.apache.texera.amber.engine.architecture.coordinator.Workflow
import org.apache.texera.amber.engine.e2e.TestUtils.buildWorkflow
import org.apache.texera.amber.operator.aggregate.AggregationFunction
import org.apache.texera.amber.operator.{LogicalOp, TestOperators}
import org.apache.texera.common.compiler.model.LogicalLink

/** Builds the small workflows that the engine specs run or schedule. */
object TestWorkflows {

  /** The link from output port `fromPort` of `from` to input port `toPort` of `to`. */
  def link(from: LogicalOp, to: LogicalOp, fromPort: Int = 0, toPort: Int = 0): LogicalLink =
    LogicalLink(
      from.operatorIdentifier,
      PortIdentity(fromPort),
      to.operatorIdentifier,
      PortIdentity(toPort)
    )

  /** The links of `operators` in a row, each feeding the next. */
  def linearLinks(operators: Seq[LogicalOp]): List[LogicalLink] =
    operators.zip(operators.drop(1)).map { case (from, to) => link(from, to) }.toList

  /** The workflow of `operators` in a row. */
  def buildLinearWorkflow(context: WorkflowContext, operators: LogicalOp*): Workflow =
    buildWorkflow(operators.toList, linearLinks(operators), context)

  /** headerless csv -> keyword. */
  def buildHeaderlessCsvKeywordWorkflow(
      context: WorkflowContext = new WorkflowContext()
  ): Workflow =
    buildLinearWorkflow(
      context,
      TestOperators.headerlessSmallCsvScanOpDesc(),
      TestOperators.keywordSearchOpDesc("column-1", "Asia")
    )

  /** headerless csv1 -> join (build, port 0), headerless csv2 -> join (probe, port 1). */
  def buildJoinWorkflow(context: WorkflowContext = new WorkflowContext()): Workflow = {
    val csv1 = TestOperators.headerlessSmallCsvScanOpDesc()
    val csv2 = TestOperators.headerlessSmallCsvScanOpDesc()
    val join = TestOperators.joinOpDesc("column-1", "column-1")
    buildWorkflow(
      List(csv1, csv2, join),
      List(link(csv1, join), link(csv2, join, toPort = 1)),
      context
    )
  }

  /** csv -> keyword, then the operators of `next` in a row. */
  def buildCsvKeywordWorkflow(context: WorkflowContext, next: LogicalOp*): Workflow =
    buildLinearWorkflow(
      context,
      TestOperators.smallCsvScanOpDesc() +:
        TestOperators.keywordSearchOpDesc("Region", "Asia") +:
        next: _*
    )

  /** csv -> keyword -> count. */
  def buildCsvKeywordCountWorkflow(context: WorkflowContext): Workflow =
    buildCsvKeywordWorkflow(
      context,
      TestOperators.aggregateAndGroupByDesc("Region", AggregationFunction.COUNT, List[String]())
    )

  /** csv -> keyword -> average per country. */
  def buildCsvKeywordAverageWorkflow(context: WorkflowContext): Workflow =
    buildCsvKeywordWorkflow(
      context,
      TestOperators.aggregateAndGroupByDesc(
        "Units Sold",
        AggregationFunction.AVERAGE,
        List[String]("Country")
      )
    )
}
