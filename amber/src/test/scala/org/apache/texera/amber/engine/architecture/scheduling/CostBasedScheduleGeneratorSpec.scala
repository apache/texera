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
  ExecutionMode,
  PhysicalOp,
  PortIdentity,
  WorkflowContext,
  WorkflowSettings
}
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.amber.engine.e2e.TestUtils.buildWorkflow
import org.apache.texera.amber.operator.{LogicalOp, TestOperators}
import org.apache.texera.amber.operator.distinct.DistinctOpDesc
import org.apache.texera.amber.operator.limit.LimitOpDesc
import org.apache.texera.amber.operator.loop.{LoopEndOpDesc, LoopStartOpDesc}
import org.apache.texera.amber.operator.source.scan.text.TextInputSourceOpDesc
import org.apache.texera.amber.operator.union.UnionOpDesc
import org.apache.texera.common.compiler.model.LogicalLink
import org.scalatest.flatspec.AnyFlatSpec

import scala.jdk.CollectionConverters._
import scala.util.Try

class CostBasedScheduleGeneratorSpec extends AnyFlatSpec {

  "CostBasedRegionPlanGenerator" should "finish bottom-up search using different pruning techniques with correct number of states explored in csv->->filter->join->filter2 workflow" in {
    val headerlessCsvOpDesc1 = TestOperators.headerlessSmallCsvScanOpDesc()
    val keywordOpDesc = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val joinOpDesc = TestOperators.joinOpDesc("column-1", "column-1")
    val keywordOpDesc2 = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val workflow = buildWorkflow(
      List(
        headerlessCsvOpDesc1,
        keywordOpDesc,
        joinOpDesc,
        keywordOpDesc2
      ),
      List(
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          keywordOpDesc.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity(1)
        ),
        LogicalLink(
          joinOpDesc.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc2.operatorIdentifier,
          PortIdentity()
        )
      ),
      new WorkflowContext()
    )

    val globalSearchNoPruningResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).bottomUpSearch(globalSearch = true, oChains = false, oCleanEdges = false, oEarlyStop = false)

    // Should have explored all possible states (2^4 states)
    assert(globalSearchNoPruningResult.numStatesExplored == 16)

    val globalSearchOChainsResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).bottomUpSearch(globalSearch = true, oCleanEdges = false, oEarlyStop = false)

    // By applying pruning based on Chains alone, it should skip 10 (8 + 2) states. 8 states where CSV->Build is
    // materialized should be skipped because this edge is in the same chain as another blocking edge.
    // Of the remaining states, 2 more states where both CSV->KeywordFilter and KeywordFilter->Probe are materialized
    // should be skipped because these two edges are in the same chain.
    assert(globalSearchOChainsResult.numStatesExplored == 6)

    val globalSearchOCleanEdgesResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).bottomUpSearch(globalSearch = true, oChains = false, oEarlyStop = false)

    // By applying pruning based on Clean edges (bridges) alone, it should skip 8 states. There is one clean edge
    // in the DAG (Probe->Keyword2) and the 8 states where this edge is materialized should be skipped.
    assert(globalSearchOCleanEdgesResult.numStatesExplored == 8)

    val globalSearchOEarlyStopResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).bottomUpSearch(globalSearch = true, oChains = false, oCleanEdges = false)

    // By applying pruning based on Early Stop alone, only 6 states that are not descendants of a schedulable states
    // should be explored.
    assert(globalSearchOEarlyStopResult.numStatesExplored == 6)

    val globalSearchAllPruningEnabledResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).bottomUpSearch(globalSearch = true)

    // By combining all pruning techniques, only 3 states should be visited (1 state where both CSV->KeywordFilter and
    // KeywordFilter->Probe are pipelined, and two states where only one of CSV->KeywordFilter or KeywordFilter->Probe
    // is materialized. The other two edges should always be pipelined.)
    assert(globalSearchAllPruningEnabledResult.numStatesExplored == 3)

  }

  "CostBasedRegionPlanGenerator" should "finish top-down search using different pruning techniques with correct number of states explored in csv->->filter->join->filter2 workflow" in {
    val headerlessCsvOpDesc1 = TestOperators.headerlessSmallCsvScanOpDesc()
    val keywordOpDesc = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val joinOpDesc = TestOperators.joinOpDesc("column-1", "column-1")
    val keywordOpDesc2 = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val workflow = buildWorkflow(
      List(
        headerlessCsvOpDesc1,
        keywordOpDesc,
        joinOpDesc,
        keywordOpDesc2
      ),
      List(
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          keywordOpDesc.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity(1)
        ),
        LogicalLink(
          joinOpDesc.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc2.operatorIdentifier,
          PortIdentity()
        )
      ),
      new WorkflowContext()
    )

    val globalSearchNoPruningResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).topDownSearch(globalSearch = true, oChains = false, oCleanEdges = false)

    // Should have explored all possible states (2^4 states)
    assert(globalSearchNoPruningResult.numStatesExplored == 16)

    val globalSearchOChainsResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).topDownSearch(globalSearch = true, oCleanEdges = false)

    // By applying pruning based on Chains alone, it should start with a state where CSV->Build is pipelined because
    // this edge is in the same chain as another blocking edge. That reduces the search space to 8 states.
    assert(globalSearchOChainsResult.numStatesExplored == 8)

    val globalSearchOCleanEdgesResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).topDownSearch(globalSearch = true, oChains = false)

    // By applying pruning based on Clean Edges (bridges) alone, it should start with a state where Probe->Keyword2 is
    // pipelined because this edge is a clean edge. That reduces the search space to 8 states.
    assert(globalSearchOCleanEdgesResult.numStatesExplored == 8)

    val globalSearchAllPruningEnabledResult = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    ).topDownSearch(globalSearch = true)

    // By combining both pruning techniques, the search should start with a state where both CSV->Build and
    // Probe->Keyword2 are pipelined, reducing the search space to 4 states.
    assert(globalSearchAllPruningEnabledResult.numStatesExplored == 4)

  }

  // MATERIALIZED ExecutionMode tests - each operator should be a separate region
  "CostBasedRegionPlanGenerator" should "create separate region for each operator in MATERIALIZED mode for simple csv workflow" in {
    val csvOpDesc = TestOperators.smallCsvScanOpDesc()
    val materializedContext = new WorkflowContext(
      workflowSettings = WorkflowSettings(
        dataTransferBatchSize = 400,
        executionMode = ExecutionMode.MATERIALIZED
      )
    )
    val workflow = buildWorkflow(
      List(csvOpDesc),
      List(),
      materializedContext
    )

    val scheduleGenerator = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    )
    val result = scheduleGenerator.getFullyMaterializedSearchState

    // Should only explore 1 state (fully materialized)
    assert(result.numStatesExplored == 1)

    // Each physical operator should be in its own region
    val regions = result.regionDAG.vertexSet().asScala
    val numPhysicalOps = workflow.physicalPlan.operators.size
    assert(regions.size == numPhysicalOps, s"Expected $numPhysicalOps regions, got ${regions.size}")

    // Each region should contain exactly 1 operator
    regions.foreach { region =>
      assert(
        region.getOperators.size == 1,
        s"Expected region to have 1 operator, got ${region.getOperators.size}"
      )
    }
  }

  "CostBasedRegionPlanGenerator" should "create separate region for each operator in MATERIALIZED mode for csv->keyword workflow" in {
    val csvOpDesc = TestOperators.smallCsvScanOpDesc()
    val keywordOpDesc = TestOperators.keywordSearchOpDesc("Region", "Asia")
    val materializedContext = new WorkflowContext(
      workflowSettings = WorkflowSettings(
        dataTransferBatchSize = 400,
        executionMode = ExecutionMode.MATERIALIZED
      )
    )
    val workflow = buildWorkflow(
      List(csvOpDesc, keywordOpDesc),
      List(
        LogicalLink(
          csvOpDesc.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc.operatorIdentifier,
          PortIdentity()
        )
      ),
      materializedContext
    )

    val scheduleGenerator = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    )
    val result = scheduleGenerator.getFullyMaterializedSearchState

    // Should only explore 1 state (fully materialized)
    assert(result.numStatesExplored == 1)

    // Each physical operator should be in its own region
    val regions = result.regionDAG.vertexSet().asScala
    val numPhysicalOps = workflow.physicalPlan.operators.size
    assert(regions.size == numPhysicalOps, s"Expected $numPhysicalOps regions, got ${regions.size}")

    // Each region should contain exactly 1 operator
    regions.foreach { region =>
      assert(
        region.getOperators.size == 1,
        s"Expected region to have 1 operator, got ${region.getOperators.size}"
      )
    }

    // All links should be materialized (represented as region links)
    val numRegionLinks = result.regionDAG.edgeSet().asScala.size
    val numPhysicalLinks = workflow.physicalPlan.links.size
    assert(
      numRegionLinks == numPhysicalLinks,
      s"Expected $numPhysicalLinks region links, got $numRegionLinks"
    )
  }

  "CostBasedRegionPlanGenerator" should "create separate region for each operator in MATERIALIZED mode for csv->keyword->count workflow" in {
    val csvOpDesc = TestOperators.smallCsvScanOpDesc()
    val keywordOpDesc = TestOperators.keywordSearchOpDesc("Region", "Asia")
    val countOpDesc = TestOperators.aggregateAndGroupByDesc(
      "Region",
      org.apache.texera.amber.operator.aggregate.AggregationFunction.COUNT,
      List[String]()
    )
    val materializedContext = new WorkflowContext(
      workflowSettings = WorkflowSettings(
        dataTransferBatchSize = 400,
        executionMode = ExecutionMode.MATERIALIZED
      )
    )
    val workflow = buildWorkflow(
      List(csvOpDesc, keywordOpDesc, countOpDesc),
      List(
        LogicalLink(
          csvOpDesc.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          keywordOpDesc.operatorIdentifier,
          PortIdentity(),
          countOpDesc.operatorIdentifier,
          PortIdentity()
        )
      ),
      materializedContext
    )

    val scheduleGenerator = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    )
    val result = scheduleGenerator.getFullyMaterializedSearchState

    // Should only explore 1 state (fully materialized)
    assert(result.numStatesExplored == 1)

    // Each physical operator should be in its own region
    val regions = result.regionDAG.vertexSet().asScala
    val numPhysicalOps = workflow.physicalPlan.operators.size
    assert(regions.size == numPhysicalOps, s"Expected $numPhysicalOps regions, got ${regions.size}")

    // Each region should contain exactly 1 operator
    regions.foreach { region =>
      assert(
        region.getOperators.size == 1,
        s"Expected region to have 1 operator, got ${region.getOperators.size}"
      )
    }

    // All links should be materialized (represented as region links)
    val numRegionLinks = result.regionDAG.edgeSet().asScala.size
    val numPhysicalLinks = workflow.physicalPlan.links.size
    assert(
      numRegionLinks == numPhysicalLinks,
      s"Expected $numPhysicalLinks region links, got $numRegionLinks"
    )
  }

  "CostBasedRegionPlanGenerator" should "create separate region for each operator in MATERIALIZED mode for join workflow" in {
    val headerlessCsvOpDesc1 = TestOperators.headerlessSmallCsvScanOpDesc()
    val headerlessCsvOpDesc2 = TestOperators.headerlessSmallCsvScanOpDesc()
    val joinOpDesc = TestOperators.joinOpDesc("column-1", "column-1")
    val materializedContext = new WorkflowContext(
      workflowSettings = WorkflowSettings(
        dataTransferBatchSize = 400,
        executionMode = ExecutionMode.MATERIALIZED
      )
    )
    val workflow = buildWorkflow(
      List(
        headerlessCsvOpDesc1,
        headerlessCsvOpDesc2,
        joinOpDesc
      ),
      List(
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          headerlessCsvOpDesc2.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity(1)
        )
      ),
      materializedContext
    )

    val scheduleGenerator = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    )
    val result = scheduleGenerator.getFullyMaterializedSearchState

    // Should only explore 1 state (fully materialized)
    assert(result.numStatesExplored == 1)

    // Each physical operator should be in its own region
    val regions = result.regionDAG.vertexSet().asScala
    val numPhysicalOps = workflow.physicalPlan.operators.size
    assert(regions.size == numPhysicalOps, s"Expected $numPhysicalOps regions, got ${regions.size}")

    // Each region should contain exactly 1 operator
    regions.foreach { region =>
      assert(
        region.getOperators.size == 1,
        s"Expected region to have 1 operator, got ${region.getOperators.size}"
      )
    }

    // All links should be materialized (represented as region links)
    val numRegionLinks = result.regionDAG.edgeSet().asScala.size
    val numPhysicalLinks = workflow.physicalPlan.links.size
    assert(
      numRegionLinks == numPhysicalLinks,
      s"Expected $numPhysicalLinks region links, got $numRegionLinks"
    )
  }

  "CostBasedRegionPlanGenerator" should "create separate region for each operator in MATERIALIZED mode for complex csv->->filter->join->filter2 workflow" in {
    val headerlessCsvOpDesc1 = TestOperators.headerlessSmallCsvScanOpDesc()
    val keywordOpDesc = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val joinOpDesc = TestOperators.joinOpDesc("column-1", "column-1")
    val keywordOpDesc2 = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val materializedContext = new WorkflowContext(
      workflowSettings = WorkflowSettings(
        dataTransferBatchSize = 400,
        executionMode = ExecutionMode.MATERIALIZED
      )
    )
    val workflow = buildWorkflow(
      List(
        headerlessCsvOpDesc1,
        keywordOpDesc,
        joinOpDesc,
        keywordOpDesc2
      ),
      List(
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          keywordOpDesc.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity(1)
        ),
        LogicalLink(
          joinOpDesc.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc2.operatorIdentifier,
          PortIdentity()
        )
      ),
      materializedContext
    )

    val scheduleGenerator = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    )
    val result = scheduleGenerator.getFullyMaterializedSearchState

    // Should only explore 1 state (fully materialized)
    assert(result.numStatesExplored == 1)

    // Each physical operator should be in its own region
    val regions = result.regionDAG.vertexSet().asScala
    val numPhysicalOps = workflow.physicalPlan.operators.size
    assert(regions.size == numPhysicalOps, s"Expected $numPhysicalOps regions, got ${regions.size}")

    // Each region should contain exactly 1 operator
    regions.foreach { region =>
      assert(
        region.getOperators.size == 1,
        s"Expected region to have 1 operator, got ${region.getOperators.size}"
      )
    }

    // All links should be materialized (represented as region links)
    val numRegionLinks = result.regionDAG.edgeSet().asScala.size
    val numPhysicalLinks = workflow.physicalPlan.links.size
    assert(
      numRegionLinks == numPhysicalLinks,
      s"Expected $numPhysicalLinks region links, got $numRegionLinks"
    )
  }

  private def textInputOp(text: String) = {
    val source = new TextInputSourceOpDesc()
    source.textInput = text
    source
  }

  private def limitOp() = {
    val op = new LimitOpDesc()
    op.limit = 10
    op
  }

  /** A Loop Start and its Loop End, which run one iteration for each row of the loop's input. */
  private def loopOps() = {
    val start = new LoopStartOpDesc()
    start.initialization = "i = 0"
    start.output = "table.iloc[i]"
    val end = new LoopEndOpDesc()
    end.update = "i += 1"
    end.condition = "i < len(table)"
    (start, end)
  }

  private def linkOf(from: LogicalOp, to: LogicalOp) =
    LogicalLink(from.operatorIdentifier, PortIdentity(), to.operatorIdentifier, PortIdentity())

  private def contextOf(mode: ExecutionMode) =
    new WorkflowContext(
      workflowSettings = WorkflowSettings(dataTransferBatchSize = 400, executionMode = mode)
    )

  /** TextInput -> Loop Start -> Limit -> Loop End -> Limit, scheduled under `mode`. */
  private def loopWorkflow(mode: ExecutionMode) = {
    val (start, end) = loopOps()
    val operators = List(textInputOp("1\n2"), start, limitOp(), end, limitOp())
    buildWorkflow(
      operators,
      operators.sliding(2).map(pair => linkOf(pair.head, pair.last)).toList,
      contextOf(mode)
    )
  }

  "CostBasedScheduleGenerator" should
    "pipeline a loop's body under PIPELINED, materializing only the link into Loop Start and Loop End's output" in {
    val workflow = loopWorkflow(ExecutionMode.PIPELINED)
    val plan = workflow.physicalPlan
    val Seq(source, start, body, end, report) =
      plan.topologicalIterator().map(plan.getOperator).toSeq
    assert(start.isLoopStart && end.isLoopEnd)

    Seq(
      "bottom-up" -> new CostBasedScheduleGenerator(workflow.context, plan, COORDINATOR)
        .bottomUpSearch(),
      "top-down" -> new CostBasedScheduleGenerator(workflow.context, plan, COORDINATOR)
        .topDownSearch()
    ).foreach {
      case (search, result) =>
        val regions = result.regionDAG.vertexSet().asScala
        def regionOf(op: PhysicalOp): Region = regions.find(_.getOperators.contains(op)).get
        assert(
          regionOf(start).getOperators.map(_.id) == Set(start.id, body.id, end.id),
          s"$search: Loop Start, the body and Loop End share one region"
        )
        assert(regionOf(source) != regionOf(start), s"$search: the link into Loop Start is cut")
        assert(regionOf(report) != regionOf(end), s"$search: Loop End's output is cut")
    }
  }

  it should "keep one operator per region for a loop under MATERIALIZED" in {
    val workflow = loopWorkflow(ExecutionMode.MATERIALIZED)
    val result =
      new CostBasedScheduleGenerator(
        workflow.context,
        workflow.physicalPlan,
        COORDINATOR
      ).getFullyMaterializedSearchState

    val regions = result.regionDAG.vertexSet().asScala
    assert(regions.size == workflow.physicalPlan.operators.size)
    assert(regions.forall(_.getOperators.size == 1))
  }

  it should "schedule a loop through generate() in both execution modes" in {
    Seq(ExecutionMode.PIPELINED, ExecutionMode.MATERIALIZED).foreach { mode =>
      val workflow = loopWorkflow(mode)
      val plan = workflow.physicalPlan
      val (schedule, _) =
        new CostBasedScheduleGenerator(workflow.context, plan, COORDINATOR).generate()
      val regions = schedule.levelSets.values.flatten.toList
      val Seq(_, start, body, end, _) = plan.topologicalIterator().toSeq
      val loopRegion = regions.find(_.getOperators.exists(_.id == start))
      if (mode == ExecutionMode.PIPELINED) {
        assert(loopRegion.map(_.getOperators.map(_.id)).contains(Set(start, body, end)))
        assert(regions.size == 3)
      } else {
        assert(regions.size == plan.operators.size)
        assert(regions.forall(_.getOperators.size == 1))
      }
    }
  }

  /**
    * A loop whose body feeds a side branch that ends in `sink2`, and whose Loop End feeds
    * `report`; a source outside the loop, `params`, feeds both the side branch's `logger` and
    * `report`. With `blockingSideBranch`, a Distinct sits between the body and `logger`.
    */
  private def sideBranchWorkflow(blockingSideBranch: Boolean) = {
    val (source, params) = (textInputOp("1\n2"), textInputOp("3"))
    val (start, end) = loopOps()
    val body = limitOp()
    val (report, sink1) = (new UnionOpDesc(), limitOp())
    val (logger, sink2) = (new UnionOpDesc(), limitOp())
    val sideBranch = if (blockingSideBranch) List(new DistinctOpDesc()) else Nil
    val chain = (source :: start :: body :: end :: report :: sink1 :: Nil).sliding(2) ++
      ((body :: sideBranch) ++ (logger :: sink2 :: Nil)).sliding(2)
    buildWorkflow(
      List(source, params, start, body, end, report, sink1, logger, sink2) ++ sideBranch,
      chain.map(pair => linkOf(pair.head, pair.last)).toList ++
        List(linkOf(params, report), linkOf(params, logger)),
      contextOf(ExecutionMode.PIPELINED)
    )
  }

  it should "not choose a plan in which holding Loop End's consumers back closes a cycle" in {
    // In a plan that pipelines params, report and sink1 into one region, that region feeds the
    // side branch through logger, and the side branch's last region has to finish before report.
    Seq(false, true).foreach { blockingSideBranch =>
      val workflow = sideBranchWorkflow(blockingSideBranch)
      val plan = workflow.physicalPlan
      def generator = new CostBasedScheduleGenerator(workflow.context, plan, COORDINATOR)
      Seq("bottom-up" -> generator.bottomUpSearch(), "top-down" -> generator.topDownSearch())
        .foreach {
          case (search, result) =>
            val regionPlan = RegionPlan(
              result.regionDAG.vertexSet().asScala.toSet,
              result.regionDAG.edgeSet().asScala.toSet
            )
            assert(regionPlan.regions.nonEmpty, s"$search found a plan")
            assert(
              Try(regionPlan.withLoopBarriers(regionPlan.loopIterations(plan.loops)).dag).isSuccess,
              s"$search: the regions stay acyclic with the loop barriers"
            )
        }
      generator.generate()
    }
  }

  /**
    * Two loops, source -> Loop Start -> body -> Loop End -> result each, whose side branches each
    * take the other loop's result too: body1 -> side1 <- result2, and body2 -> side2 <- result1.
    */
  private def crossFeedingLoops(mode: ExecutionMode) = {
    val (start1, end1) = loopOps()
    val (start2, end2) = loopOps()
    val (body1, result1, side1) = (limitOp(), limitOp(), new UnionOpDesc())
    val (body2, result2, side2) = (limitOp(), limitOp(), new UnionOpDesc())
    val chains = List(
      List(textInputOp("1\n2"), start1, body1, end1, result1),
      List(textInputOp("1\n2"), start2, body2, end2, result2)
    )
    buildWorkflow(
      chains.flatten ++ List(side1, side2),
      chains.flatMap(_.sliding(2).map(pair => linkOf(pair.head, pair.last))) ++ List(
        linkOf(body1, side1),
        linkOf(result2, side1),
        linkOf(body2, side2),
        linkOf(result1, side2)
      ),
      contextOf(mode)
    )
  }

  it should "report a workflow whose loops' results and side branches wait on each other" in {
    // Each loop's result waits for its side branch, which waits for the other loop's result: no
    // plan, the fully materialized one included, has an order to run them in.
    Seq(ExecutionMode.PIPELINED, ExecutionMode.MATERIALIZED).foreach { mode =>
      val workflow = crossFeedingLoops(mode)
      val error = intercept[IllegalStateException] {
        new CostBasedScheduleGenerator(workflow.context, workflow.physicalPlan, COORDINATOR)
          .generate()
      }
      assert(error.getMessage.startsWith("No schedulable region plan"), s"$mode: $error")
    }
  }

  "CostBasedRegionPlanGenerator" should "finish bottom-up greedy search (globalSearch=false) in csv->->filter->join->filter2 workflow" in {
    val headerlessCsvOpDesc1 = TestOperators.headerlessSmallCsvScanOpDesc()
    val keywordOpDesc = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val joinOpDesc = TestOperators.joinOpDesc("column-1", "column-1")
    val keywordOpDesc2 = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val workflow = buildWorkflow(
      List(
        headerlessCsvOpDesc1,
        keywordOpDesc,
        joinOpDesc,
        keywordOpDesc2
      ),
      List(
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          keywordOpDesc.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity(1)
        ),
        LogicalLink(
          joinOpDesc.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc2.operatorIdentifier,
          PortIdentity()
        )
      ),
      new WorkflowContext()
    )

    val scheduleGenerator = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    )

    // Greedy search (globalSearch = false): at each schedulable/unschedulable state the frontier keeps only
    // the single lowest-cost neighbor, driving the greedy branch (filteredNeighborStates.nonEmpty + minBy).
    val greedyResult = scheduleGenerator.bottomUpSearch(globalSearch = false)

    // A schedulable plan should have been found: the region DAG is non-empty and the cost is finite.
    assert(greedyResult.regionDAG.vertexSet().asScala.nonEmpty)
    assert(greedyResult.cost < Double.PositiveInfinity)

    // The greedy search enqueues at most one neighbor per explored state, and each bottom-up transition materializes
    // one more edge, so the number of states it explores is bounded linearly by the number of physical links. This is
    // a guaranteed property of greedy search, unlike a comparison against global search whose explored count depends on
    // early-stop pruning and queue ordering.
    assert(greedyResult.numStatesExplored <= scheduleGenerator.physicalPlan.links.size + 1)

    // The chosen state is a set of materialized non-blocking edges, all of which must be links of the physical plan.
    assert(greedyResult.state.subsetOf(scheduleGenerator.physicalPlan.links))
  }

  "CostBasedRegionPlanGenerator" should "finish top-down greedy search (globalSearch=false) in csv->->filter->join->filter2 workflow" in {
    val headerlessCsvOpDesc1 = TestOperators.headerlessSmallCsvScanOpDesc()
    val keywordOpDesc = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val joinOpDesc = TestOperators.joinOpDesc("column-1", "column-1")
    val keywordOpDesc2 = TestOperators.keywordSearchOpDesc("column-1", "Asia")
    val workflow = buildWorkflow(
      List(
        headerlessCsvOpDesc1,
        keywordOpDesc,
        joinOpDesc,
        keywordOpDesc2
      ),
      List(
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          headerlessCsvOpDesc1.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc.operatorIdentifier,
          PortIdentity()
        ),
        LogicalLink(
          keywordOpDesc.operatorIdentifier,
          PortIdentity(),
          joinOpDesc.operatorIdentifier,
          PortIdentity(1)
        ),
        LogicalLink(
          joinOpDesc.operatorIdentifier,
          PortIdentity(),
          keywordOpDesc2.operatorIdentifier,
          PortIdentity()
        )
      ),
      new WorkflowContext()
    )

    val scheduleGenerator = new CostBasedScheduleGenerator(
      workflow.context,
      workflow.physicalPlan,
      COORDINATOR
    )

    // Greedy search (globalSearch = false): starting from the fully materialized seed state, each transition
    // keeps only the single lowest-cost neighbor, driving the greedy branch (unvisitedNeighborStates.nonEmpty + minBy)
    // over both the schedulable (Left) and unschedulable-intermediate (Right) legs.
    val greedyResult = scheduleGenerator.topDownSearch(globalSearch = false)

    // A schedulable plan should have been found: the region DAG is non-empty and the cost is finite.
    assert(greedyResult.regionDAG.vertexSet().asScala.nonEmpty)
    assert(greedyResult.cost < Double.PositiveInfinity)

    // The chosen state is a set of materialized non-blocking edges, all of which must be links of the physical plan.
    assert(greedyResult.state.subsetOf(scheduleGenerator.physicalPlan.links))
  }

}
