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

package org.apache.texera.amber.engine.architecture.scheduling

import org.apache.texera.amber.core.workflow.{
  GlobalPortIdentity,
  PhysicalOp,
  PortIdentity,
  WorkflowContext
}
import org.apache.texera.amber.engine.architecture.coordinator.Workflow
import org.apache.texera.amber.engine.architecture.scheduling.DefaultCostEstimator.DEFAULT_OPERATOR_COST
import org.apache.texera.amber.engine.architecture.scheduling.config.{
  OutputPortConfig,
  ResourceConfig
}
import org.apache.texera.amber.engine.architecture.scheduling.resourcePolicies.{
  DefaultResourceAllocator,
  ExecutionClusterInfo
}
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.amber.engine.e2e.TestUtils.buildWorkflow
import org.apache.texera.amber.operator.TestOperators
import org.apache.texera.amber.operator.aggregate.{AggregateOpDesc, AggregationFunction}
import org.apache.texera.amber.operator.keywordSearch.KeywordSearchOpDesc
import org.apache.texera.amber.operator.source.scan.csv.CSVScanSourceOpDesc
import org.apache.texera.common.compiler.model.LogicalLink
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import scala.jdk.CollectionConverters.CollectionHasAsScala

/**
  * The scheduler's cost model. A region costs the seconds that its longest-running operator took in an
  * earlier execution, or the number of its ports whose results are stored when that is not known.
  */
class DefaultCostEstimatorSpec extends AnyFlatSpec with Matchers {

  private val csvOpDesc: CSVScanSourceOpDesc = TestOperators.headerlessSmallCsvScanOpDesc()
  private val keywordOpDesc: KeywordSearchOpDesc =
    TestOperators.keywordSearchOpDesc("column-1", "Asia")
  private val groupByOpDesc: AggregateOpDesc =
    TestOperators.aggregateAndGroupByDesc("column-1", AggregationFunction.COUNT, List[String]())

  private val csvId = csvOpDesc.operatorIdentifier.id
  private val keywordId = keywordOpDesc.operatorIdentifier.id
  private val groupById = groupByOpDesc.operatorIdentifier.id

  /** csv -> keyword, with how many seconds its operators took before. */
  private def csvToKeyword(costHints: (String, Double)*): Workflow =
    buildWorkflow(
      List(csvOpDesc, keywordOpDesc),
      List(
        LogicalLink(
          csvOpDesc.operatorIdentifier,
          PortIdentity(0),
          keywordOpDesc.operatorIdentifier,
          PortIdentity(0)
        )
      ),
      new WorkflowContext(costHints = costHints.toMap)
    )

  private def outputPortsOf(ops: Set[PhysicalOp]): Set[GlobalPortIdentity] =
    ops.flatMap(op => op.outputPorts.keys.map(GlobalPortIdentity(op.id, _)))

  /**
    * A region of `ops` of `workflow`, with every port they have and the links between them, that
    * stores the results of `storedPorts`.
    */
  private def regionOf(
      workflow: Workflow,
      ops: Set[PhysicalOp],
      storedPorts: Set[GlobalPortIdentity] = Set.empty
  ): Region = {
    val opIds = ops.map(_.id)
    Region(
      id = RegionIdentity(0),
      physicalOps = ops,
      physicalLinks = workflow.physicalPlan.links.filter(link =>
        opIds.contains(link.fromOpId) && opIds.contains(link.toOpId)
      ),
      ports = ops.flatMap(op =>
        op.inputPorts.keys.map(GlobalPortIdentity(op.id, _, input = true))
      ) ++ outputPortsOf(ops),
      resourceConfig = Option.when(storedPorts.nonEmpty)(
        ResourceConfig(portConfigs = storedPorts.toSeq.zipWithIndex.map {
          case (port, index) => port -> OutputPortConfig(new URI(s"vfs:///stored/$index"))
        }.toMap)
      )
    )
  }

  /** What the cost model estimates `region` of `workflow` costs. */
  private def costOf(workflow: Workflow, region: Region): Double = {
    val allocator = new DefaultResourceAllocator(
      workflow.physicalPlan,
      new ExecutionClusterInfo(),
      workflow.context.workflowSettings
    )
    new DefaultCostEstimator(workflow.context, allocator, COORDINATOR)
      .allocateResourcesAndEstimateCost(region, 1)
      ._2
  }

  "DefaultCostEstimator" should "count the ports whose results are stored when past times are not known" in {
    val workflow = csvToKeyword()
    val ops = workflow.physicalPlan.operators
    val outputs = outputPortsOf(ops)
    outputs should have size 2

    costOf(workflow, regionOf(workflow, ops)) shouldBe 0.0
    costOf(workflow, regionOf(workflow, ops, storedPorts = outputs)) shouldBe 2.0
    costOf(workflow, regionOf(workflow, ops, storedPorts = outputs.take(1))) shouldBe 1.0
  }

  it should "take the time of the longest-running operator when it is known, whatever is stored" in {
    val workflow = csvToKeyword(csvId -> 0.5, keywordId -> 2.25)
    val ops = workflow.physicalPlan.operators
    val csv = ops.filter(_.id.logicalOpId.id == csvId)
    csv should have size 1

    costOf(workflow, regionOf(workflow, ops)) shouldBe 2.25
    costOf(workflow, regionOf(workflow, ops, storedPorts = outputPortsOf(ops))) shouldBe 2.25
    costOf(workflow, regionOf(workflow, csv)) shouldBe 0.5
    costOf(workflow, regionOf(workflow, csv, storedPorts = outputPortsOf(csv))) shouldBe 0.5
  }

  it should "take a default for an operator that the workflow did not have before" in {
    val workflow = csvToKeyword(csvId -> 0.25, "gone" -> 9.0)
    val ops = workflow.physicalPlan.operators
    val csv = ops.filter(_.id.logicalOpId.id == csvId)
    val keyword = ops.filter(_.id.logicalOpId.id == keywordId)

    costOf(workflow, regionOf(workflow, ops)) shouldBe DEFAULT_OPERATOR_COST
    costOf(workflow, regionOf(workflow, keyword)) shouldBe DEFAULT_OPERATOR_COST
    costOf(workflow, regionOf(workflow, csv)) shouldBe 0.25
  }

  it should "add up the costs of the regions that a search finds" in {
    val workflow = buildWorkflow(
      List(csvOpDesc, groupByOpDesc, keywordOpDesc),
      List(
        LogicalLink(
          csvOpDesc.operatorIdentifier,
          PortIdentity(0),
          groupByOpDesc.operatorIdentifier,
          PortIdentity(0)
        ),
        LogicalLink(
          groupByOpDesc.operatorIdentifier,
          PortIdentity(0),
          keywordOpDesc.operatorIdentifier,
          PortIdentity(0)
        )
      ),
      new WorkflowContext(
        costHints = Map(csvId -> 0.25, groupById -> 2.5, keywordId -> 0.75)
      )
    )

    val searchResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).bottomUpSearch()

    // Two regions: CSV -> local aggregate -> global aggregate, then the keyword search.
    val regions = searchResult.regionDAG.vertexSet().asScala.toSeq
    regions.map(_.physicalOps.size).sorted shouldBe Seq(1, 3)
    val groupByRegion = regions.find(_.physicalOps.size == 3).get
    val keywordRegion = regions.find(_.physicalOps.size == 1).get

    // Both physical operators of the aggregate cost what its logical operator took, the longest
    // in the first region.
    costOf(workflow, groupByRegion) shouldBe 2.5
    costOf(workflow, keywordRegion) shouldBe 0.75
    searchResult.cost shouldBe 2.5 + 0.75
  }
}
