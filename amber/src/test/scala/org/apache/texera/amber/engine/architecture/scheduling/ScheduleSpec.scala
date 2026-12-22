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

import org.apache.texera.amber.core.workflow.{PhysicalPlan, WorkflowContext}
import org.apache.texera.amber.engine.common.BarePhysicalPlanFixture
import org.apache.texera.common.config.ApplicationConfig
import org.scalatest.flatspec.AnyFlatSpec

class ScheduleSpec extends AnyFlatSpec with BarePhysicalPlanFixture {

  /** One operator per region: a physical plan whose links mirror the region plan's links. */
  private def physicalPlanOf(plan: RegionPlan): PhysicalPlan = {
    val opOf = plan.regions.map(r => r.id -> r.getOperators.head.id.logicalOpId.id).toMap
    PhysicalPlan(
      plan.regions.flatMap(_.getOperators),
      plan.regionLinks.map(l => link(opOf(l.fromRegionId), opOf(l.toRegionId)))
    )
  }

  "Schedule.getRegions" should "return all regions across all levels" in {
    val r0 = region(0, "a")
    val r1a = region(1, "b")
    val r1b = region(2, "c")
    val schedule = Schedule(Map(0 -> Set(r0), 1 -> Set(r1a, r1b)))

    assert(schedule.getRegions.toSet == Set(r0, r1a, r1b))
  }

  it should "return an empty list when the schedule is empty" in {
    assert(Schedule(Map.empty).getRegions.isEmpty)
  }

  "Schedule" should "iterate level sets in ascending key order starting from the minimum level" in {
    val r0 = region(0, "a")
    val r1 = region(1, "b")
    val r2 = region(2, "c")
    val schedule = Schedule(Map(1 -> Set(r1), 0 -> Set(r0), 2 -> Set(r2)))

    assert(schedule.toList == List(Set(r0), Set(r1), Set(r2)))
  }

  it should "report hasNext as false for an empty schedule" in {
    assert(!Schedule(Map.empty).hasNext)
  }

  it should "report hasNext as false after the last contiguous level is consumed" in {
    val schedule = Schedule(Map(0 -> Set(region(0, "a")), 1 -> Set(region(1, "b"))))
    schedule.next()
    schedule.next()
    assert(!schedule.hasNext)
  }

  it should "reject construction when level keys contain a gap" in {
    assertThrows[IllegalArgumentException] {
      Schedule(Map(0 -> Set(region(0, "a")), 2 -> Set(region(2, "b"))))
    }
  }

  it should "reject construction when level keys do not start at zero" in {
    assertThrows[IllegalArgumentException] {
      Schedule(Map(3 -> Set(region(3, "a")), 4 -> Set(region(4, "b"))))
    }
  }

  "ScheduleGenerator.generateScheduleFromRegionPlan" should "return an empty schedule for an empty region plan" in {
    val generator = new ScheduleGenerator(
      new WorkflowContext(),
      PhysicalPlan(Set.empty, Set.empty)
    ) {
      override def generate(): (Schedule, PhysicalPlan) = (Schedule(Map.empty), physicalPlan)
    }

    val schedule = generator.generateScheduleFromRegionPlan(RegionPlan(Set.empty, Set.empty))
    assert(schedule.getRegions.isEmpty)
    assert(!schedule.hasNext)
  }

  it should "schedule a DAG of regions in topological batches capped by maxConcurrentRegions" in {
    val r0 = region(0, "a")
    val r1 = region(1, "b")
    val r2 = region(2, "c")
    val r3 = region(3, "d")
    val plan = RegionPlan(
      Set(r0, r1, r2, r3),
      Set(
        RegionLink(r0.id, r1.id),
        RegionLink(r0.id, r2.id),
        RegionLink(r1.id, r3.id),
        RegionLink(r2.id, r3.id)
      )
    )
    val generator = new ScheduleGenerator(
      new WorkflowContext(),
      PhysicalPlan(Set.empty, Set.empty)
    ) {
      override def generate(): (Schedule, PhysicalPlan) = (Schedule(Map.empty), physicalPlan)
    }

    val levels = generator.generateScheduleFromRegionPlan(plan).toList
    val order = levels.flatten
    assert(levels.forall(_.size <= ApplicationConfig.maxConcurrentRegions))
    assert(order.toSet == Set(r0, r1, r2, r3))
    assert(order.indexOf(r0) < order.indexOf(r1))
    assert(order.indexOf(r0) < order.indexOf(r2))
    assert(order.indexOf(r1) < order.indexOf(r3))
    assert(order.indexOf(r2) < order.indexOf(r3))
  }

  it should "drain an inner side branch before applying a pending outer repeat" in {
    val outer = region(0, "outer").copy(physicalOps = Set(op("outer").copy(isLoopStart = true)))
    val inner = region(1, "inner").copy(physicalOps = Set(op("inner").copy(isLoopStart = true)))
    val outerEnd =
      region(2, "outerEnd").copy(physicalOps = Set(op("outerEnd").copy(isLoopEnd = true)))
    val innerEnd =
      region(3, "innerEnd").copy(physicalOps = Set(op("innerEnd").copy(isLoopEnd = true)))
    val side = region(4, "side")
    val report = region(5, "report")
    val plan = RegionPlan(
      Set(outer, inner, outerEnd, innerEnd, side, report),
      Seq(
        outer -> outerEnd,
        outer -> inner,
        inner -> innerEnd,
        inner -> side,
        side -> report,
        outerEnd -> report
      ).map { case (from, to) => RegionLink(from.id, to.id) }.toSet
    )
    val members =
      plan.loopIterations(physicalPlanOf(plan).loops).map(loop => loop.start -> loop.members).toMap
    val outId = outer.getOperators.head.id.logicalOpId
    val inId = inner.getOperators.head.id.logicalOpId
    assert(members(inId) == Set(inner.id, innerEnd.id, side.id))
    assert(members(outId) == Set(outer.id, outerEnd.id, inner.id, innerEnd.id, side.id))

    // Both ends can decide in parallel before the last side region finishes.
    val levels = List(Set(outer), Set(inner), Set(outerEnd, innerEnd), Set(side), Set(report))
    val schedule = Schedule(levels.indices.map(i => i -> levels(i)).toMap, loopMembers = members)
    assert(schedule.next() == Set(outer))
    assert(schedule.next() == Set(inner))
    assert(schedule.next() == Set(outerEnd, innerEnd))
    schedule.jumpTo(outId)
    schedule.jumpTo(inId)
    assert(schedule.toList == List(Set(side), Set(inner), Set(innerEnd), Set(side)) ++ levels)
  }

  it should "repeat at a terminal barrier when there is no downstream consumer" in {
    val start = region(0, "start")
    val end = region(1, "end")
    val sink = region(2, "sink")
    val target = start.getOperators.head.id.logicalOpId
    val batches = List(Set(start), Set(end), Set(sink))
    val schedule = Schedule(
      batches.indices.map(i => i -> batches(i)).toMap,
      loopMembers = Map(target -> Set(start.id, end.id, sink.id))
    )
    assert(schedule.next() == Set(start))
    assert(schedule.next() == Set(end))
    schedule.jumpTo(target)
    assert(schedule.next() == Set(sink))
    assert(schedule.hasNext)
    assert(schedule.toList == batches)
  }

  it should "drop a pending loop repeat when a jump goes to an ordinary operator" in {
    val source = region(0, "source")
    val start = region(1, "start")
    val end = region(2, "end")
    val side = region(3, "side")
    val report = region(4, "report")
    val levels = List(Set(source), Set(start), Set(end), Set(side), Set(report))
    val target = start.getOperators.head.id.logicalOpId
    val schedule = Schedule(
      levels.indices.map(i => i -> levels(i)).toMap,
      loopMembers = Map(target -> Set(start.id, end.id, side.id))
    )
    assert(schedule.next() == Set(source))
    assert(schedule.next() == Set(start))
    assert(schedule.next() == Set(end))
    // Loop End asks for another iteration, but a jump to an ordinary operator comes first: the
    // schedule resumes at that operator's batch, and the barrier no longer repeats the loop.
    schedule.jumpTo(target)
    schedule.jumpTo(source.getOperators.head.id.logicalOpId)
    assert(schedule.toList == levels)
  }

  it should "hold a repeat and Loop End's consumer behind a side branch when regions run concurrently" in {
    val source = region(0, "source")
    val start = region(1, "start").copy(physicalOps = Set(op("start").copy(isLoopStart = true)))
    val evaluate = region(2, "evaluate")
    val end = region(3, "end").copy(physicalOps = Set(op("end").copy(isLoopEnd = true)))
    val sideA = region(4, "sideA")
    val sideB = region(5, "sideB")
    val report = region(6, "report")
    val independent = region(7, "independent")
    val plan = RegionPlan(
      Set(source, start, evaluate, end, sideA, sideB, report, independent),
      Seq(
        source -> start,
        start -> evaluate,
        evaluate -> end,
        evaluate -> sideA,
        sideA -> sideB,
        end -> report,
        source -> independent
      ).map { case (from, to) => RegionLink(from.id, to.id) }.toSet
    )
    val generator = new ScheduleGenerator(new WorkflowContext(), physicalPlanOf(plan)) {
      override def generate(): (Schedule, PhysicalPlan) = (Schedule(Map.empty), physicalPlan)
    }
    val schedule = generator.generateScheduleFromRegionPlan(plan, maxConcurrentRegions = 3)
    val batches = List.newBuilder[Set[Region]]
    var repeats = 1
    while (schedule.hasNext) {
      val batch = schedule.next()
      batches += batch
      if (batch.contains(end) && repeats > 0) {
        repeats -= 1
        schedule.jumpTo(start.getOperators.head.id.logicalOpId)
      }
    }
    val observed = batches.result()
    def positions(r: Region): List[Int] =
      observed.indices.filter(i => observed(i).contains(r)).toList
    assert(observed.forall(_.size <= 3) && observed.exists(_.size > 1))
    assert(positions(start).size == 2 && positions(end).size == 2 && positions(sideB).size == 2)
    // The side branch's tail finishes before the loop repeats and before Loop End's consumer.
    assert(positions(sideB).head < positions(start).last)
    assert(positions(sideB).last < positions(report).head)
    Seq(source, independent, report).foreach(r => assert(positions(r).size == 1))
  }

  it should "place all skip regions at level 0 with no extra empty level when nothing else runs" in {
    val skip0 = region(10, "s0").copy(skipped = true)
    val skip1 = region(11, "s1").copy(skipped = true)
    val plan = RegionPlan(Set(skip0, skip1), Set.empty)
    val generator = new ScheduleGenerator(
      new WorkflowContext(),
      PhysicalPlan(Set.empty, Set.empty)
    ) {
      override def generate(): (Schedule, PhysicalPlan) = (Schedule(Map.empty), physicalPlan)
    }

    val schedule = generator.generateScheduleFromRegionPlan(plan)
    assert(schedule.levelSets == Map(0 -> Set(skip0, skip1)))
  }

  it should "place all skip regions at level 0 ahead of topological active batches" in {
    val r0 = region(0, "a")
    val r1 = region(1, "b")
    val r2 = region(2, "c")
    val r3 = region(3, "d")
    val skip0 = region(4, "s0").copy(skipped = true)
    val skip1 = region(5, "s1").copy(skipped = true)
    val plan = RegionPlan(
      Set(r0, r1, r2, r3, skip0, skip1),
      Set(
        RegionLink(r0.id, r1.id),
        RegionLink(r0.id, r2.id),
        RegionLink(r1.id, r3.id),
        RegionLink(r2.id, r3.id)
      )
    )
    val generator = new ScheduleGenerator(
      new WorkflowContext(),
      PhysicalPlan(Set.empty, Set.empty)
    ) {
      override def generate(): (Schedule, PhysicalPlan) = (Schedule(Map.empty), physicalPlan)
    }

    val levels = generator.generateScheduleFromRegionPlan(plan).toList
    assert(levels.head == Set(skip0, skip1))
    val activeLevels = levels.tail
    assert(activeLevels.forall(_.size <= ApplicationConfig.maxConcurrentRegions))
    val activeOrder = activeLevels.flatten
    assert(activeOrder.toSet == Set(r0, r1, r2, r3))
    assert(activeOrder.indexOf(r0) < activeOrder.indexOf(r1))
    assert(activeOrder.indexOf(r0) < activeOrder.indexOf(r2))
    assert(activeOrder.indexOf(r1) < activeOrder.indexOf(r3))
    assert(activeOrder.indexOf(r2) < activeOrder.indexOf(r3))
  }

  it should "reject a region plan whose regionLinks reference a skipped region" in {
    val skipRegion = region(0, "s").copy(skipped = true)
    val activeRegion = region(1, "a")
    val generator = new ScheduleGenerator(
      new WorkflowContext(),
      PhysicalPlan(Set.empty, Set.empty)
    ) {
      override def generate(): (Schedule, PhysicalPlan) = (Schedule(Map.empty), physicalPlan)
    }

    assertThrows[IllegalArgumentException] {
      generator.generateScheduleFromRegionPlan(
        RegionPlan(Set(skipRegion, activeRegion), Set(RegionLink(skipRegion.id, activeRegion.id)))
      )
    }
    assertThrows[IllegalArgumentException] {
      generator.generateScheduleFromRegionPlan(
        RegionPlan(Set(skipRegion, activeRegion), Set(RegionLink(activeRegion.id, skipRegion.id)))
      )
    }
  }

  it should "schedule Loop End's consumer when a skip region holds a side branch of the loop" in {
    val start = region(0, "start").copy(physicalOps = Set(op("start").copy(isLoopStart = true)))
    val body = region(1, "body")
    val end = region(2, "end").copy(physicalOps = Set(op("end").copy(isLoopEnd = true)))
    val report = region(3, "report")
    val side = region(4, "side").copy(skipped = true)
    val plan = RegionPlan(
      Set(start, body, end, report, side),
      Seq(start -> body, body -> end, end -> report).map {
        case (from, to) => RegionLink(from.id, to.id)
      }.toSet
    )
    // The skip region has no region links, but the physical plan still links body to side.
    val physical = PhysicalPlan(
      plan.regions.flatMap(_.getOperators),
      Set(link("start", "body"), link("body", "end"), link("end", "report"), link("body", "side"))
    )
    val generator = new ScheduleGenerator(new WorkflowContext(), physical) {
      override def generate(): (Schedule, PhysicalPlan) = (Schedule(Map.empty), physicalPlan)
    }

    val schedule = generator.generateScheduleFromRegionPlan(plan)
    assert(schedule.levelSets(0) == Set(side))
    assert(schedule.getRegions.toSet == plan.regions)
    assert(schedule.loopMembers.values.flatten.toSet == Set(start.id, body.id, end.id))
  }
}
