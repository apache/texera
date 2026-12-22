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

import org.apache.texera.amber.core.workflow.{PhysicalOp, PhysicalPlan}
import org.apache.texera.amber.engine.common.BarePhysicalPlanFixture
import org.scalatest.flatspec.AnyFlatSpec

class RegionPlanSpec extends AnyFlatSpec with BarePhysicalPlanFixture {

  "RegionPlan.getRegion" should "return the region with the given id" in {
    val r0 = Region(RegionIdentity(0), Set(op("a")), Set.empty)
    val r1 = Region(RegionIdentity(1), Set(op("b")), Set.empty)
    val plan = RegionPlan(Set(r0, r1), Set.empty)

    assert(plan.getRegion(RegionIdentity(0)) == r0)
    assert(plan.getRegion(RegionIdentity(1)) == r1)
  }

  it should "throw NoSuchElementException for an unknown region id" in {
    val plan = RegionPlan(Set(Region(RegionIdentity(0), Set(op("a")), Set.empty)), Set.empty)
    assertThrows[NoSuchElementException] {
      plan.getRegion(RegionIdentity(99))
    }
  }

  "RegionPlan.getRegionOfLink" should "return the region whose physicalLinks include the link" in {
    val ab = link("a", "b")
    val r0 = Region(RegionIdentity(0), Set(op("a"), op("b")), Set(ab))
    val r1 = Region(RegionIdentity(1), Set(op("c")), Set.empty)
    val plan = RegionPlan(Set(r0, r1), Set.empty)

    assert(plan.getRegionOfLink(ab) == r0)
  }

  it should "throw NoSuchElementException when no region claims the link" in {
    val r0 = Region(RegionIdentity(0), Set(op("a")), Set.empty)
    val plan = RegionPlan(Set(r0), Set.empty)
    assertThrows[NoSuchElementException] {
      plan.getRegionOfLink(link("a", "missing"))
    }
  }

  "RegionPlan.getRegionOfPortId" should "find the region whose ports contain the global port id" in {
    val portA = globalPort("a")
    val r0 = Region(RegionIdentity(0), Set(op("a")), Set.empty, ports = Set(portA))
    val r1 = Region(RegionIdentity(1), Set(op("b")), Set.empty)
    val plan = RegionPlan(Set(r0, r1), Set.empty)

    assert(plan.getRegionOfPortId(portA).contains(r0))
  }

  it should "return None when no region claims the port" in {
    val r0 = Region(RegionIdentity(0), Set(op("a")), Set.empty)
    val plan = RegionPlan(Set(r0), Set.empty)

    assert(plan.getRegionOfPortId(globalPort("missing")).isEmpty)
  }

  "RegionPlan.topologicalIterator" should "yield region ids in topological order based on regionLinks" in {
    val r0 = Region(RegionIdentity(0), Set(op("a")), Set.empty)
    val r1 = Region(RegionIdentity(1), Set(op("b")), Set.empty)
    val r2 = Region(RegionIdentity(2), Set(op("c")), Set.empty)
    val plan = RegionPlan(
      regions = Set(r0, r1, r2),
      regionLinks = Set(
        RegionLink(r0.id, r1.id),
        RegionLink(r1.id, r2.id)
      )
    )

    assert(plan.topologicalIterator().toList == List(r0.id, r1.id, r2.id))
  }

  // ---------------------------------------------------------------------------
  // Larger / more complex region plan exercises
  // ---------------------------------------------------------------------------

  /**
    * Build a "diamond" of regions:
    *
    *         src
    *        /   \
    *      mid1  mid2  mid3 (all parallel siblings of src)
    *        \   /
    *         sink
    *
    * src fans out to three middle regions; all three middle regions feed a
    * single sink. Each region carries multiple operators and multiple links.
    */
  private def buildDiamondPlan(): RegionPlan = {
    val src = Region(
      RegionIdentity(0),
      physicalOps = Set(op("src-1"), op("src-2"), op("src-3")),
      physicalLinks = Set(link("src-1", "src-2"), link("src-2", "src-3"))
    )
    val mid1 = Region(
      RegionIdentity(1),
      physicalOps = Set(op("mid1-1"), op("mid1-2")),
      physicalLinks = Set(link("mid1-1", "mid1-2")),
      ports = Set(globalPort("mid1-1"))
    )
    val mid2 = Region(
      RegionIdentity(2),
      physicalOps = Set(op("mid2-1")),
      physicalLinks = Set.empty,
      ports = Set(globalPort("mid2-1"))
    )
    val mid3 = Region(
      RegionIdentity(3),
      physicalOps = Set(op("mid3-1"), op("mid3-2"), op("mid3-3"), op("mid3-4")),
      physicalLinks = Set(
        link("mid3-1", "mid3-2"),
        link("mid3-2", "mid3-3"),
        link("mid3-3", "mid3-4")
      )
    )
    val sink = Region(
      RegionIdentity(4),
      physicalOps = Set(op("sink-1"), op("sink-2")),
      physicalLinks = Set(link("sink-1", "sink-2")),
      ports = Set(globalPort("sink-1"))
    )
    RegionPlan(
      regions = Set(src, mid1, mid2, mid3, sink),
      regionLinks = Set(
        RegionLink(src.id, mid1.id),
        RegionLink(src.id, mid2.id),
        RegionLink(src.id, mid3.id),
        RegionLink(mid1.id, sink.id),
        RegionLink(mid2.id, sink.id),
        RegionLink(mid3.id, sink.id)
      )
    )
  }

  "RegionPlan (diamond fan-out / fan-in)" should "look up every region by id" in {
    val plan = buildDiamondPlan()
    val ids = (0L to 4L).map(RegionIdentity).toList
    ids.foreach(id => assert(plan.getRegion(id).id == id))
  }

  it should "find the region containing each physical link across multiple regions" in {
    val plan = buildDiamondPlan()
    // src has 2 internal links, mid1 has 1, mid3 has 3, sink has 1 → 7 internal links total.
    val internalLinks = Seq(
      ("src-1", "src-2", RegionIdentity(0)),
      ("src-2", "src-3", RegionIdentity(0)),
      ("mid1-1", "mid1-2", RegionIdentity(1)),
      ("mid3-1", "mid3-2", RegionIdentity(3)),
      ("mid3-2", "mid3-3", RegionIdentity(3)),
      ("mid3-3", "mid3-4", RegionIdentity(3)),
      ("sink-1", "sink-2", RegionIdentity(4))
    )
    internalLinks.foreach {
      case (from, to, expectedRegion) =>
        assert(plan.getRegionOfLink(link(from, to)).id == expectedRegion)
    }
  }

  it should "find each port-bearing region by its global port id" in {
    val plan = buildDiamondPlan()
    assert(plan.getRegionOfPortId(globalPort("mid1-1")).map(_.id).contains(RegionIdentity(1)))
    assert(plan.getRegionOfPortId(globalPort("mid2-1")).map(_.id).contains(RegionIdentity(2)))
    assert(plan.getRegionOfPortId(globalPort("sink-1")).map(_.id).contains(RegionIdentity(4)))
    // Unknown port → None.
    assert(plan.getRegionOfPortId(globalPort("not-in-plan")).isEmpty)
  }

  it should "produce a topological ordering with src first, sink last, and middles in the middle" in {
    val plan = buildDiamondPlan()
    val order = plan.topologicalIterator().toList
    assert(order.size == 5)
    assert(order.head == RegionIdentity(0), "src must come first")
    assert(order.last == RegionIdentity(4), "sink must come last")
    assert(order.slice(1, 4).toSet == Set(RegionIdentity(1), RegionIdentity(2), RegionIdentity(3)))
  }

  "RegionPlan.topologicalIterator" should
    "respect a wide DAG with multiple parallel branches and joins" in {
    // Construct a 9-region DAG:
    //
    //     0 ──┬──► 1 ──┬──► 4 ──┐
    //         │        │        │
    //         │        ├──► 5 ──┤
    //         │        │        ├──► 7 ──► 8
    //         ├──► 2 ──┤        │
    //         │        ├──► 6 ──┘
    //         └──► 3 ──┘
    //
    // 0 is the only source, 8 is the only sink. Multiple intermediate
    // joins/forks make the test more meaningful than a linked list.
    val ids = (0L to 8L).map(RegionIdentity)
    val regs = ids.map(rid => Region(rid, Set(op(s"r${rid.id}-x")), Set.empty)).toSet
    val edges = Set(
      RegionLink(ids(0), ids(1)),
      RegionLink(ids(0), ids(2)),
      RegionLink(ids(0), ids(3)),
      RegionLink(ids(1), ids(4)),
      RegionLink(ids(1), ids(5)),
      RegionLink(ids(2), ids(5)),
      RegionLink(ids(2), ids(6)),
      RegionLink(ids(3), ids(6)),
      RegionLink(ids(4), ids(7)),
      RegionLink(ids(5), ids(7)),
      RegionLink(ids(6), ids(7)),
      RegionLink(ids(7), ids(8))
    )
    val plan = RegionPlan(regs, edges)
    val order = plan.topologicalIterator().toList
    val pos = order.zipWithIndex.toMap
    edges.foreach { e =>
      assert(
        pos(e.fromRegionId) < pos(e.toRegionId),
        s"topological order violates edge $e: " +
          s"${e.fromRegionId}@${pos(e.fromRegionId)} should come before " +
          s"${e.toRegionId}@${pos(e.toRegionId)}"
      )
    }
    assert(order.head == ids(0))
    assert(order.last == ids(8))
  }

  private def loopStartOp(name: String): PhysicalOp = op(name).copy(isLoopStart = true)

  private def loopEndOp(name: String): PhysicalOp = op(name).copy(isLoopEnd = true)

  private def loopStart(regionId: Long, name: String): Region =
    region(regionId, name).copy(physicalOps = Set(loopStartOp(name)))

  private def loopEnd(regionId: Long, name: String): Region =
    region(regionId, name).copy(physicalOps = Set(loopEndOp(name)))

  /** One operator per region: the region plan and a physical plan whose links mirror its links. */
  private def plansOf(links: (Region, Region)*): (RegionPlan, PhysicalPlan) = {
    val regions = links.flatMap { case (from, to) => Seq(from, to) }.toSet
    val physicalLinks = links.map {
      case (from, to) =>
        link(from.getOperators.head.id.logicalOpId.id, to.getOperators.head.id.logicalOpId.id)
    }
    (
      RegionPlan(regions, links.map { case (from, to) => RegionLink(from.id, to.id) }.toSet),
      PhysicalPlan(regions.flatMap(_.getOperators), physicalLinks.toSet)
    )
  }

  private def iteration(start: Region, ends: Set[Region], members: Set[Region]): LoopIteration =
    iterationOf(start.getOperators.find(_.isLoopStart).get, ends, members)

  private def iterationOf(
      start: PhysicalOp,
      ends: Set[Region],
      members: Set[Region]
  ): LoopIteration =
    LoopIteration(start.id.logicalOpId, ends.map(_.id), members.map(_.id))

  "RegionPlan.loopIterations" should "keep a join fed by a side branch and Loop End outside the loop" in {
    val start = loopStart(0, "start")
    val body = region(1, "body")
    val end = loopEnd(2, "end")
    val side = region(3, "side")
    val join = region(4, "join")
    val sink = region(5, "sink")
    val (plan, physical) =
      plansOf(start -> body, body -> end, body -> side, end -> join, side -> join, join -> sink)

    assert(
      plan.loopIterations(physical.loops) ==
        List(iteration(start, Set(end), Set(start, body, end, side)))
    )
  }

  it should "nest a loop whose Loop End feeds the outer Loop End" in {
    val outer = loopStart(0, "outer")
    val inner = loopStart(1, "inner")
    val body = region(2, "body")
    val innerEnd = loopEnd(3, "innerEnd")
    val outerEnd = loopEnd(4, "outerEnd")
    val report = region(5, "report")
    val (plan, physical) = plansOf(
      outer -> inner,
      inner -> body,
      body -> innerEnd,
      innerEnd -> outerEnd,
      outerEnd -> report
    )

    assert(
      plan.loopIterations(physical.loops).toSet == Set(
        iteration(inner, Set(innerEnd), Set(inner, body, innerEnd)),
        iteration(outer, Set(outerEnd), Set(outer, inner, body, innerEnd, outerEnd))
      )
    )
  }

  it should "keep a consumer past the outer Loop End outside both loops" in {
    // The inner side branch reaches the consumer with no path through the inner Loop End.
    val outer = loopStart(0, "outer")
    val inner = loopStart(1, "inner")
    val innerEnd = loopEnd(2, "innerEnd")
    val outerEnd = loopEnd(3, "outerEnd")
    val side = region(4, "side")
    val report = region(5, "report")
    val (plan, physical) = plansOf(
      outer -> outerEnd,
      outer -> inner,
      inner -> innerEnd,
      inner -> side,
      side -> report,
      outerEnd -> report
    )

    assert(
      plan.loopIterations(physical.loops).toSet == Set(
        iteration(inner, Set(innerEnd), Set(inner, innerEnd, side)),
        iteration(outer, Set(outerEnd), Set(outer, inner, innerEnd, side, outerEnd))
      )
    )
  }

  it should "make one pipelined region both the start and the end of the loop it holds" in {
    // source -> [Loop Start -> body -> Loop End] -> report: the loop and its body in one region.
    val (start, body, end) = (loopStartOp("start"), op("body"), loopEndOp("end"))
    val source = region(0, "source")
    val loop = Region(
      RegionIdentity(1),
      Set(start, body, end),
      Set(link("start", "body"), link("body", "end"))
    )
    val report = region(2, "report")
    val plan = RegionPlan(
      Set(source, loop, report),
      Set(RegionLink(source.id, loop.id), RegionLink(loop.id, report.id))
    )
    val physical = PhysicalPlan(
      Set(source.getOperators.head, start, body, end, report.getOperators.head),
      Set(
        link("source", "start"),
        link("start", "body"),
        link("body", "end"),
        link("end", "report")
      )
    )

    assert(plan.loopIterations(physical.loops) == List(iterationOf(start, Set(loop), Set(loop))))
  }

  it should "lift nested loops whose inner loop is one region" in {
    // [outer Loop Start -> a] -> [inner Loop Start -> b -> inner Loop End] -> [c -> outer Loop End]
    val (outerStart, a) = (loopStartOp("outerStart"), op("a"))
    val (innerStart, b, innerEnd) = (loopStartOp("innerStart"), op("b"), loopEndOp("innerEnd"))
    val (c, outerEnd) = (op("c"), loopEndOp("outerEnd"))
    val first = Region(RegionIdentity(0), Set(outerStart, a), Set(link("outerStart", "a")))
    val inner = Region(
      RegionIdentity(1),
      Set(innerStart, b, innerEnd),
      Set(link("innerStart", "b"), link("b", "innerEnd"))
    )
    val last = Region(RegionIdentity(2), Set(c, outerEnd), Set(link("c", "outerEnd")))
    val plan = RegionPlan(
      Set(first, inner, last),
      Set(RegionLink(first.id, inner.id), RegionLink(inner.id, last.id))
    )
    val physical = PhysicalPlan(
      Set(outerStart, a, innerStart, b, innerEnd, c, outerEnd),
      Set(
        link("outerStart", "a"),
        link("a", "innerStart"),
        link("innerStart", "b"),
        link("b", "innerEnd"),
        link("innerEnd", "c"),
        link("c", "outerEnd")
      )
    )

    assert(
      plan.loopIterations(physical.loops).toSet == Set(
        iterationOf(innerStart, Set(inner), Set(inner)),
        iterationOf(outerStart, Set(last), Set(first, inner, last))
      )
    )
  }

  "RegionPlan.withLoopBarriers" should "hold Loop End's consumers behind the tail of each side branch" in {
    val start = loopStart(0, "start")
    val body = region(1, "body")
    val end = loopEnd(2, "end")
    val sideA = region(3, "sideA")
    val sideB = region(4, "sideB")
    val report = region(5, "report")
    val (plan, physical) =
      plansOf(start -> body, body -> end, body -> sideA, sideA -> sideB, end -> report)

    val barriers =
      plan.withLoopBarriers(plan.loopIterations(physical.loops)).regionLinks -- plan.regionLinks
    assert(barriers == Set(RegionLink(sideB.id, report.id)))
  }

  it should "hold the consumers of a pipelined loop region behind its side branch, not the side branch" in {
    // [Loop Start -> body -> Loop End] -> report, and body -> side in a region of its own: the loop
    // region feeds both, and only the report is past the loop.
    val (start, body, end) = (loopStartOp("start"), op("body"), loopEndOp("end"))
    val loop = Region(
      RegionIdentity(0),
      Set(start, body, end),
      Set(link("start", "body"), link("body", "end"))
    )
    val side = region(1, "side")
    val report = region(2, "report")
    val plan = RegionPlan(
      Set(loop, side, report),
      Set(RegionLink(loop.id, side.id), RegionLink(loop.id, report.id))
    )
    val physical = PhysicalPlan(
      Set(start, body, end, side.getOperators.head, report.getOperators.head),
      Set(link("start", "body"), link("body", "end"), link("body", "side"), link("end", "report"))
    )

    val loops = plan.loopIterations(physical.loops)
    assert(loops == List(iterationOf(start, Set(loop), Set(loop, side))))
    assert(
      plan.withLoopBarriers(loops).regionLinks -- plan.regionLinks == Set(
        RegionLink(side.id, report.id)
      )
    )
  }

  "RegionPlan with skip regions" should "hold active and skipped regions together and resolve lookups across both" in {
    val active = buildDiamondPlan()
    val skippedInternalLink = link("skip-a", "skip-b")
    val skippedPort = globalPort("skip-b")
    val skipRegion = Region(
      RegionIdentity(10),
      physicalOps = Set(op("skip-a"), op("skip-b")),
      physicalLinks = Set(skippedInternalLink),
      ports = Set(skippedPort),
      skipped = true
    )
    val plan = RegionPlan(
      regions = active.regions + skipRegion,
      regionLinks = active.regionLinks
    )

    assert(plan.getRegion(RegionIdentity(10)) == skipRegion)
    assert(plan.getRegionOfLink(skippedInternalLink) == skipRegion)
    assert(plan.getRegionOfPortId(skippedPort).contains(skipRegion))
    val order = plan.topologicalIterator().toList
    assert(order.toSet == active.regions.map(_.id) + skipRegion.id)
    val pos = order.zipWithIndex.toMap
    active.regionLinks.foreach { edge =>
      assert(pos(edge.fromRegionId) < pos(edge.toRegionId))
    }
  }

  it should "leave a skip region out of a loop's iteration, so no barrier starts at it" in {
    // Loop Start -> body -> Loop End -> report, and body -> side, whose saved result is reused: the
    // skip region holding side has no region links, and Loop End's consumer waits on nothing in it.
    val start = loopStart(0, "start")
    val body = region(1, "body")
    val end = loopEnd(2, "end")
    val report = region(3, "report")
    val side = region(4, "side").copy(skipped = true)
    val plan = RegionPlan(
      Set(start, body, end, report, side),
      Seq(start -> body, body -> end, end -> report).map {
        case (from, to) => RegionLink(from.id, to.id)
      }.toSet
    )
    val physical = PhysicalPlan(
      plan.regions.flatMap(_.getOperators),
      Set(link("start", "body"), link("body", "end"), link("end", "report"), link("body", "side"))
    )

    val loops = plan.loopIterations(physical.loops)
    assert(loops == List(iteration(start, Set(end), Set(start, body, end))))
    assert(plan.withLoopBarriers(loops) == plan)
  }
}
