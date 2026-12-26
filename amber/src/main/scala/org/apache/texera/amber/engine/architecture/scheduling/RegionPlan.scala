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

import org.apache.texera.amber.core.virtualidentity.OperatorIdentity
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PhysicalLink, PhysicalLoop}
import org.jgrapht.graph.DirectedAcyclicGraph
import org.jgrapht.traverse.TopologicalOrderIterator

import scala.jdk.CollectionConverters._

private[scheduling] case class LoopIteration(
    start: OperatorIdentity,
    ends: Set[RegionIdentity],
    members: Set[RegionIdentity]
)

/**
  * Region-level execution plan of a workflow. `regions` holds both active regions
  * (`skipped = false`) and skip regions (`skipped = true`); `regionLinks` captures materialized
  * dependencies among active regions.
  */
case class RegionPlan(
    regions: Set[Region],
    regionLinks: Set[RegionLink]
) {

  @transient lazy val dag: DirectedAcyclicGraph[RegionIdentity, RegionLink] = {
    val jgraphtDag = new DirectedAcyclicGraph[RegionIdentity, RegionLink](classOf[RegionLink])
    regionMapping.keys.foreach(regionId => jgraphtDag.addVertex(regionId))
    regionLinks.foreach(l => jgraphtDag.addEdge(l.fromRegionId, l.toRegionId, l))
    jgraphtDag
  }
  @transient private lazy val regionMapping: Map[RegionIdentity, Region] =
    regions.map(region => region.id -> region).toMap

  def getRegionOfLink(link: PhysicalLink): Region = {
    regions.find(region => region.getLinks.contains(link)).get
  }

  def getRegionOfPortId(portId: GlobalPortIdentity): Option[Region] = {
    regions.find(region => region.getPorts.contains(portId))
  }

  /**
    * Each loop's iteration in regions: the regions holding its operators (`PhysicalPlan.loops`).
    * A region holds the operators of one set of loops (`PhysicalPlan.getBlockingAndDependeeLinks`),
    * and a pipelined region can hold a loop's Loop Start and Loop End together, so one region can
    * be both a loop's start and its end. A skip region joins no iteration: it sits at level 0 with
    * no region links, so nothing in a loop waits on it and a repeat does not run it again.
    */
  private[scheduling] def loopIterations(loops: List[PhysicalLoop]): List[LoopIteration] = {
    val regionOf = regions
      .filterNot(_.skipped)
      .flatMap(region => region.getOperators.map(_.id -> region.id))
      .toMap
    loops.collect {
      case loop if regionOf.contains(loop.start) =>
        LoopIteration(
          loop.start.logicalOpId,
          loop.ends.flatMap(regionOf.get),
          loop.members.flatMap(regionOf.get)
        )
    }
  }

  // These dependencies constrain dispatch only. Data and resource allocation use the original links.
  private[scheduling] def withLoopBarriers(loops: List[LoopIteration]): RegionPlan = {
    lazy val children =
      regionLinks.groupMap(_.fromRegionId)(_.toRegionId).withDefaultValue(Set.empty)
    val barriers = for {
      loop <- loops
      tail <- loop.members -- loop.ends
      if children(tail).intersect(loop.members).isEmpty
      end <- loop.ends
      consumer <- children(end) -- loop.members
    } yield RegionLink(tail, consumer)
    if (barriers.isEmpty) this else copy(regionLinks = regionLinks ++ barriers)
  }

  def topologicalIterator(): Iterator[RegionIdentity] = {
    new TopologicalOrderIterator(dag).asScala
  }

  def getRegion(regionId: RegionIdentity): Region = {
    regionMapping(regionId)
  }
}
