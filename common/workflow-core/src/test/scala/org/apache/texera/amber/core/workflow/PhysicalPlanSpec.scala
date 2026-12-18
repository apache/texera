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

import org.apache.texera.amber.core.executor.{OpExecInitInfo, OpExecWithCode}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.util.VirtualIdentityUtils
import org.scalatest.flatspec.AnyFlatSpec

class PhysicalPlanSpec extends AnyFlatSpec {

  private val workflowId = WorkflowIdentity(0L)
  private val executionId = ExecutionIdentity(0L)
  private def opId(name: String): PhysicalOpIdentity =
    PhysicalOpIdentity(OperatorIdentity(name), "main")
  private val intSchema: Schema = Schema().add(new Attribute("v", AttributeType.INTEGER))
  private def newPhysicalOp(name: String): PhysicalOp =
    PhysicalOp.oneToOnePhysicalOp(opId(name), workflowId, executionId, OpExecInitInfo.Empty)
  private def physicalOp(name: String): PhysicalOp =
    newPhysicalOp(name)
      .withInputPorts(List(InputPort(PortIdentity(0))))
      .withOutputPorts(List(OutputPort(PortIdentity(0))))
  private def link(from: String, to: String): PhysicalLink =
    PhysicalLink(opId(from), PortIdentity(0), opId(to), PortIdentity(0))

  // ----- addOperator / addLink -----

  "PhysicalPlan.addLink" should "register the link on both endpoint operators" in {
    val emptyPlan = PhysicalPlan(Set.empty, Set.empty)
    val plan =
      emptyPlan.addOperator(physicalOp("a")).addOperator(physicalOp("b")).addLink(link("a", "b"))
    assert(plan.links == Set(link("a", "b")))
    assert(plan.getOperator(opId("a")).getOutputLinks(PortIdentity(0)) == List(link("a", "b")))
    assert(plan.getOperator(opId("b")).getInputLinks(Some(PortIdentity(0))) == List(link("a", "b")))
    assert(emptyPlan.operators.isEmpty && emptyPlan.links.isEmpty) // immutability
  }

  it should "propagate a known upstream output schema to the downstream input port" in {
    val src = newPhysicalOp("src")
      .withOutputPorts(List(OutputPort(PortIdentity(0))))
      .withPropagateSchema(SchemaPropagationFunc(_ => Map(PortIdentity(0) -> intSchema)))
      .propagateSchema()
    val downstream = physicalOp("b")
    val plan = PhysicalPlan(Set(src, downstream), Set.empty)
      .addLink(PhysicalLink(src.id, PortIdentity(0), downstream.id, PortIdentity(0)))
    assert(plan.getOperator(downstream.id).inputPorts(PortIdentity(0))._3 == Right(intSchema))
  }

  it should "reject a link from an undeclared output port" in {
    val plan = PhysicalPlan(Set(physicalOp("a"), physicalOp("b")), Set.empty)
    assertThrows[NoSuchElementException] {
      plan.addLink(PhysicalLink(opId("a"), PortIdentity(99), opId("b"), PortIdentity(0)))
    }
  }

  // ----- removeLink / setOperator -----

  "PhysicalPlan.removeLink" should "unregister the link from both endpoint operators" in {
    val plan =
      PhysicalPlan(Set(physicalOp("a"), physicalOp("b")), Set.empty).addLink(link("a", "b"))
    val removed = plan.removeLink(link("a", "b"))
    assert(removed.links.isEmpty)
    assert(removed.getOperator(opId("a")).getOutputLinks(PortIdentity(0)).isEmpty)
    assert(removed.getOperator(opId("b")).getInputLinks().isEmpty)
  }

  "PhysicalPlan.setOperator" should "replace an existing operator and insert a new one" in {
    val plan = PhysicalPlan(Set(physicalOp("a")), Set.empty)
    val replacement = physicalOp("a").withParallelizable(false)
    val updated = plan.setOperator(replacement)
    assert(!updated.getOperator(opId("a")).parallelizable)
    assert(updated.operators.size == 1)
    assert(plan.setOperator(physicalOp("b")).operators.size == 2)
  }

  // ----- lookups -----

  "PhysicalPlan.getPhysicalOpByWorkerId" should "resolve the operator from a worker identity" in {
    val op = physicalOp("a")
    val plan = PhysicalPlan(Set(op), Set.empty)
    val workerId = VirtualIdentityUtils.createWorkerIdentity(WorkflowIdentity(0L), "a", "main", 0)
    assert(plan.getPhysicalOpByWorkerId(workerId) == op)
  }

  "PhysicalPlan.getLinksBetween" should "return only links in the requested direction" in {
    val plan = PhysicalPlan(
      Set(physicalOp("a"), physicalOp("b"), physicalOp("c")),
      Set(link("a", "b"), link("a", "c"))
    )
    assert(plan.getLinksBetween(opId("a"), opId("b")) == Set(link("a", "b")))
    assert(plan.getLinksBetween(opId("b"), opId("a")).isEmpty)
  }

  // ----- getOutputPartitionInfo -----

  "PhysicalPlan.getOutputPartitionInfo" should
    "keep the upstream partition when it satisfies the requirement and worker counts match" in {
    val plan =
      PhysicalPlan(Set(physicalOp("a"), physicalOp("b")), Set.empty).addLink(link("a", "b"))
    val result = plan.getOutputPartitionInfo(link("a", "b"), HashPartition(List("k")), Map.empty)
    assert(result == HashPartition(List("k")))
  }

  it should "fall back to the required partition when the upstream does not satisfy it" in {
    val demanding = physicalOp("b").withPartitionRequirement(List(Option(SinglePartition())))
    val plan = PhysicalPlan(Set(physicalOp("a"), demanding), Set.empty).addLink(link("a", "b"))
    val result = plan.getOutputPartitionInfo(link("a", "b"), HashPartition(List("k")), Map.empty)
    assert(result == SinglePartition())
  }

  it should "fall back to the required partition when worker counts differ" in {
    val plan =
      PhysicalPlan(Set(physicalOp("a"), physicalOp("b")), Set.empty).addLink(link("a", "b"))
    val result = plan.getOutputPartitionInfo(
      link("a", "b"),
      HashPartition(List("k")),
      Map(opId("a") -> 2, opId("b") -> 1)
    )
    assert(result == UnknownPartition())
  }

  // ----- blocking and dependee links -----

  "PhysicalPlan.getBlockingAndDependeeLinks" should "detect links out of blocking ports" in {
    val blockingSource =
      newPhysicalOp("a").withOutputPorts(List(OutputPort(PortIdentity(0), blocking = true)))
    val plan =
      PhysicalPlan(Set(blockingSource, physicalOp("b")), Set.empty).addLink(link("a", "b"))
    assert(plan.getBlockingAndDependeeLinks == Set(link("a", "b")))
    val plainPlan =
      PhysicalPlan(Set(physicalOp("a"), physicalOp("b")), Set.empty).addLink(link("a", "b"))
    assert(plainPlan.getBlockingAndDependeeLinks.isEmpty)
  }

  private def dependeePlan(): (PhysicalPlan, PhysicalLink, PhysicalLink) = {
    val join = newPhysicalOp("j")
      .withInputPorts(
        List(
          InputPort(PortIdentity(0)),
          InputPort(PortIdentity(1), dependencies = Seq(PortIdentity(0)))
        )
      )
      .withOutputPorts(List(OutputPort(PortIdentity(0))))
    val s1 = physicalOp("s1")
    val s2 = physicalOp("s2")
    val dependeeLink = PhysicalLink(s1.id, PortIdentity(0), join.id, PortIdentity(0))
    val dependerLink = PhysicalLink(s2.id, PortIdentity(0), join.id, PortIdentity(1))
    val plan =
      PhysicalPlan(Set(s1, s2, join), Set.empty).addLink(dependeeLink).addLink(dependerLink)
    (plan, dependeeLink, dependerLink)
  }

  "PhysicalPlan.getDependeeLinks" should "detect links into dependee input ports" in {
    val (plan, dependeeLink, _) = dependeePlan()
    assert(plan.getDependeeLinks == Set(dependeeLink))
    assert(plan.getBlockingAndDependeeLinks == Set(dependeeLink))
  }

  "PhysicalPlan.getDependeeLinksRemovedDAG" should "drop only the dependee links" in {
    val (plan, _, dependerLink) = dependeePlan()
    val trimmed = plan.getDependeeLinksRemovedDAG
    assert(trimmed.links == Set(dependerLink))
    assert(trimmed.operators == plan.operators)
  }

  // ----- getNonBridgeNonBlockingLinks -----

  "PhysicalPlan.getNonBridgeNonBlockingLinks" should "keep all links of a diamond (no bridges)" in {
    val diamondLinks =
      Set(link("a", "b"), link("a", "c"), link("b", "d"), link("c", "d"))
    val plan = PhysicalPlan(
      Set(physicalOp("a"), physicalOp("b"), physicalOp("c"), physicalOp("d")),
      diamondLinks
    )
    assert(plan.getNonBridgeNonBlockingLinks == diamondLinks)
  }

  it should "drop bridge links of a straight chain" in {
    val plan = PhysicalPlan(Set(physicalOp("a"), physicalOp("b")), Set(link("a", "b")))
    assert(plan.getNonBridgeNonBlockingLinks.isEmpty)
  }

  // ----- maxChains -----

  "PhysicalPlan.maxChains" should "keep only the maximal chain of a straight pipeline" in {
    val plan = PhysicalPlan(
      Set(physicalOp("a"), physicalOp("b"), physicalOp("c"), physicalOp("d")),
      Set(link("a", "b"), link("b", "c"), link("c", "d"))
    )
    assert(plan.maxChains == Set(Set(link("a", "b"), link("b", "c"), link("c", "d"))))
  }

  it should "be empty when no path is longer than one link" in {
    val plan = PhysicalPlan(Set(physicalOp("a"), physicalOp("b")), Set(link("a", "b")))
    assert(plan.maxChains.isEmpty)
  }

  // ----- layeredReversedTopologicalOrder -----

  "PhysicalPlan.layeredReversedTopologicalOrder" should "layer a diamond sink-to-source" in {
    val plan = PhysicalPlan(
      Set(physicalOp("a"), physicalOp("b"), physicalOp("c"), physicalOp("d")),
      Set(link("a", "b"), link("a", "c"), link("b", "d"), link("c", "d"))
    )
    assert(
      plan.layeredReversedTopologicalOrder ==
        Seq(Set(opId("d")), Set(opId("b"), opId("c")), Set(opId("a")))
    )
  }

  it should "not promote an operator until all its parallel edges are consumed" in {
    val upstream = newPhysicalOp("a")
      .withOutputPorts(List(OutputPort(PortIdentity(0)), OutputPort(PortIdentity(1))))
    val downstream = newPhysicalOp("b")
      .withInputPorts(List(InputPort(PortIdentity(0)), InputPort(PortIdentity(1))))
    val plan = PhysicalPlan(
      Set(upstream, downstream),
      Set(
        PhysicalLink(upstream.id, PortIdentity(0), downstream.id, PortIdentity(0)),
        PhysicalLink(upstream.id, PortIdentity(1), downstream.id, PortIdentity(1))
      )
    )
    assert(plan.layeredReversedTopologicalOrder == Seq(Set(downstream.id), Set(upstream.id)))
  }

  it should "be empty for an empty plan" in {
    assert(PhysicalPlan(Set.empty, Set.empty).layeredReversedTopologicalOrder == Seq.empty)
  }

  // ----- plan-level propagateSchema -----

  "PhysicalPlan.propagateSchema" should "flow schemas through the plan's links" in {
    val src = newPhysicalOp("src")
      .withOutputPorts(List(OutputPort(PortIdentity(0))))
      .withPropagateSchema(SchemaPropagationFunc(_ => Map(PortIdentity(0) -> intSchema)))
    val mid = physicalOp("mid").withPropagateSchema(
      SchemaPropagationFunc(inputs => Map(PortIdentity(0) -> inputs(PortIdentity(0))))
    )
    val planLink = PhysicalLink(src.id, PortIdentity(0), mid.id, PortIdentity(0))
    val result = PhysicalPlan(Set(src, mid), Set(planLink)).propagateSchema(Map.empty)
    assert(result.operators.map(_.id) == Set(src.id, mid.id))
    assert(result.links == Set(planLink))
    assert(result.getOperator(src.id).outputPorts(PortIdentity(0))._3.toOption.contains(intSchema))
    assert(result.getOperator(mid.id).outputPorts(PortIdentity(0))._3.toOption.contains(intSchema))
  }

  it should "seed input ports from the provided schema map" in {
    val op = physicalOp("mid").withPropagateSchema(
      SchemaPropagationFunc(inputs => Map(PortIdentity(0) -> inputs(PortIdentity(0))))
    )
    val result =
      PhysicalPlan(Set(op), Set.empty).propagateSchema(Map(PortIdentity(0) -> intSchema))
    assert(result.getOperator(op.id).outputPorts(PortIdentity(0))._3.toOption.contains(intSchema))
  }

  // ----- structural equality -----

  "PhysicalPlan" should "compare structurally" in {
    assert(PhysicalPlan(Set.empty, Set.empty) == PhysicalPlan(Set.empty, Set.empty))
  }

  // ----- loops -----

  private def loopStart(name: String): PhysicalOp = physicalOp(name).copy(isLoopStart = true)

  private def loopEnd(name: String): PhysicalOp = physicalOp(name).copy(isLoopEnd = true)

  private def planOf(operators: PhysicalOp*)(links: (String, String)*): PhysicalPlan =
    links.foldLeft(PhysicalPlan(operators.toSet, Set.empty)) {
      case (plan, (from, to)) => plan.addLink(link(from, to))
    }

  "PhysicalPlan.loops" should "count a side branch inside its loop and a consumer past Loop End outside" in {
    // src -> S -> a -> E -> join, and a -> side -> join.
    val plan = planOf(
      physicalOp("src"),
      loopStart("S"),
      physicalOp("a"),
      loopEnd("E"),
      physicalOp("side"),
      physicalOp("join")
    )("src" -> "S", "S" -> "a", "a" -> "E", "E" -> "join", "a" -> "side", "side" -> "join")

    assert(
      plan.loops == List(
        PhysicalLoop(opId("S"), Set(opId("E")), Set(opId("S"), opId("a"), opId("E"), opId("side")))
      )
    )
  }

  it should "give a Loop Start that no Loop End closes no loop" in {
    val plan = planOf(physicalOp("src"), loopStart("S"), physicalOp("a"))("src" -> "S", "S" -> "a")

    assert(plan.loops.isEmpty)
    assert(plan.getBlockingAndDependeeLinks == Set(link("src", "S")))
  }

  "PhysicalPlan.getBlockingAndDependeeLinks" should "materialize a loop's boundary and leave its body free" in {
    // src -> S -> a -> E -> out: Loop End's own blocking port is not set here, so the cut past
    // it comes from the loop alone.
    val plan = planOf(
      physicalOp("src"),
      loopStart("S"),
      physicalOp("a"),
      loopEnd("E"),
      physicalOp("out")
    )("src" -> "S", "S" -> "a", "a" -> "E", "E" -> "out")

    assert(plan.getBlockingAndDependeeLinks == Set(link("src", "S"), link("E", "out")))
  }

  it should "materialize every input and the outputs of a body operator that a link from outside its loop also feeds" in {
    // src -> S -> u -> E, and other -> u: other runs once, u reads both inputs through storage, as
    // in a materialized run, rather than other's rows while Loop Start is still reading src, and
    // u's consumers replay the loop state ahead of other's rows.
    val plan = planOf(
      physicalOp("src"),
      physicalOp("other"),
      loopStart("S"),
      physicalOp("u"),
      loopEnd("E")
    )("src" -> "S", "S" -> "u", "other" -> "u", "u" -> "E")

    assert(
      plan.getBlockingAndDependeeLinks ==
        Set(link("src", "S"), link("other", "u"), link("S", "u"), link("u", "E"))
    )
  }

  it should "materialize only the outputs of a body operator whose outside input is the one it reads first" in {
    // src -> S -> the join's probe port, other -> its build port, and the join -> E: the join
    // reads other's rows to the end before Loop Start's state and rows reach its probe port, as
    // in a materialized run.
    val join = physicalOp("join").withInputPorts(
      List(
        InputPort(PortIdentity(0)),
        InputPort(PortIdentity(1), dependencies = List(PortIdentity(0)))
      )
    )
    val plan = PhysicalPlan(
      Set(physicalOp("src"), physicalOp("other"), loopStart("S"), join, loopEnd("E")),
      Set.empty
    ).addLink(link("src", "S"))
      .addLink(link("other", "join"))
      .addLink(PhysicalLink(opId("S"), PortIdentity(0), opId("join"), PortIdentity(1)))
      .addLink(link("join", "E"))

    assert(
      plan.getBlockingAndDependeeLinks ==
        Set(link("src", "S"), link("other", "join"), link("join", "E"))
    )
  }

  it should "materialize the outputs of a body operator that sends a state when its input ends" in {
    // src -> S -> udf -> f -> E: the UDF's code sends a state from produce_state_on_finish, after
    // the rows it has sent, so f reads them through storage, which replays the state first.
    val udf = physicalOp("udf").copy(opExecInitInfo =
      OpExecWithCode("def produce_state_on_finish(self, port):\n    return State({})", "python")
    )
    val plan = planOf(physicalOp("src"), loopStart("S"), udf, physicalOp("f"), loopEnd("E"))(
      "src" -> "S",
      "S" -> "udf",
      "udf" -> "f",
      "f" -> "E"
    )

    assert(plan.getBlockingAndDependeeLinks == Set(link("src", "S"), link("udf", "f")))
  }

  it should "materialize every input and the outputs of a body operator that merges two links from inside its loop" in {
    // src -> S -> a -> m -> E, and S -> b -> m: a state that only a sends can reach m after rows
    // from b, so m reads both inputs through storage, as in a materialized run, and m's consumers
    // read through storage too, which replays the state first.
    val plan = planOf(
      physicalOp("src"),
      loopStart("S"),
      physicalOp("a"),
      physicalOp("b"),
      physicalOp("m"),
      loopEnd("E")
    )("src" -> "S", "S" -> "a", "S" -> "b", "a" -> "m", "b" -> "m", "m" -> "E")

    assert(
      plan.getBlockingAndDependeeLinks ==
        Set(link("src", "S"), link("a", "m"), link("b", "m"), link("m", "E"))
    )
  }

  it should "leave the outputs of a body operator that reads one input before the other pipelined" in {
    // src -> S -> a -> join -> E, and S -> b -> join: the join reads its build input, from a,
    // to the end before its first probe row from b.
    val join = physicalOp("join").withInputPorts(
      List(
        InputPort(PortIdentity(0)),
        InputPort(PortIdentity(1), dependencies = List(PortIdentity(0)))
      )
    )
    val plan = PhysicalPlan(
      Set(physicalOp("src"), loopStart("S"), physicalOp("a"), physicalOp("b"), join, loopEnd("E")),
      Set.empty
    ).addLink(link("src", "S"))
      .addLink(link("S", "a"))
      .addLink(link("S", "b"))
      .addLink(link("a", "join"))
      .addLink(PhysicalLink(opId("b"), PortIdentity(0), opId("join"), PortIdentity(1)))
      .addLink(link("join", "E"))

    assert(plan.getBlockingAndDependeeLinks == Set(link("src", "S"), link("a", "join")))
  }

  it should "materialize the links between an outer loop's operators and an inner loop's" in {
    // src -> S1 -> S2 -> a -> E2 -> b -> E1
    val plan = planOf(
      physicalOp("src"),
      loopStart("S1"),
      loopStart("S2"),
      physicalOp("a"),
      loopEnd("E2"),
      physicalOp("b"),
      loopEnd("E1")
    )("src" -> "S1", "S1" -> "S2", "S2" -> "a", "a" -> "E2", "E2" -> "b", "b" -> "E1")

    assert(
      plan.loops.toSet == Set(
        PhysicalLoop(opId("S2"), Set(opId("E2")), Set(opId("S2"), opId("a"), opId("E2"))),
        PhysicalLoop(
          opId("S1"),
          Set(opId("E1")),
          Set(opId("S1"), opId("S2"), opId("a"), opId("E2"), opId("b"), opId("E1"))
        )
      )
    )
    assert(
      plan.getBlockingAndDependeeLinks ==
        Set(link("src", "S1"), link("S1", "S2"), link("E2", "b"))
    )
  }
}
