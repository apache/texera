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

import com.fasterxml.jackson.annotation.JsonIgnore
import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.core.virtualidentity.{
  ActorVirtualIdentity,
  OperatorIdentity,
  PhysicalOpIdentity
}
import org.apache.texera.amber.util.VirtualIdentityUtils
import org.jgrapht.alg.connectivity.BiconnectivityInspector
import org.jgrapht.alg.shortestpath.AllDirectedPaths
import org.jgrapht.graph.DirectedAcyclicGraph
import org.jgrapht.traverse.TopologicalOrderIterator
import org.jgrapht.util.SupplierUtil

import scala.collection.mutable
import scala.jdk.CollectionConverters.{CollectionHasAsScala, IteratorHasAsScala}

/**
  * One loop of a physical plan: its Loop Start, the Loop Ends that close it, and the operators of
  * one iteration, the Loop Start and Loop Ends included.
  */
case class PhysicalLoop(
    start: PhysicalOpIdentity,
    ends: Set[PhysicalOpIdentity],
    members: Set[PhysicalOpIdentity]
)

case class PhysicalPlan(
    operators: Set[PhysicalOp],
    links: Set[PhysicalLink]
) extends LazyLogging {

  @transient private lazy val operatorMap: Map[PhysicalOpIdentity, PhysicalOp] =
    operators.map(o => (o.id, o)).toMap

  // the dag will be re-computed again once it reaches the coordinator.
  @transient lazy val dag: DirectedAcyclicGraph[PhysicalOpIdentity, PhysicalLink] = {
    val jgraphtDag = new DirectedAcyclicGraph[PhysicalOpIdentity, PhysicalLink](
      null, // vertexSupplier
      SupplierUtil.createSupplier(classOf[PhysicalLink]), // edgeSupplier
      false, // weighted
      true // allowMultipleEdges
    )
    operatorMap.foreach(op => jgraphtDag.addVertex(op._1))
    links.foreach(l => jgraphtDag.addEdge(l.fromOpId, l.toOpId, l))
    jgraphtDag
  }

  @transient lazy val maxChains: Set[Set[PhysicalLink]] = this.getMaxChains

  @JsonIgnore
  def getSourceOperatorIds: Set[PhysicalOpIdentity] =
    operatorMap.keys.filter(op => dag.inDegreeOf(op) == 0).toSet

  def getPhysicalOpsOfLogicalOp(logicalOpId: OperatorIdentity): List[PhysicalOp] = {
    topologicalIterator()
      .filter(physicalOpId => physicalOpId.logicalOpId == logicalOpId)
      .map(physicalOpId => getOperator(physicalOpId))
      .toList
  }

  def getOperator(physicalOpId: PhysicalOpIdentity): PhysicalOp = operatorMap(physicalOpId)

  /**
    * returns a sub-plan that contains the specified operators and the links connected within these operators
    */
  def getSubPlan(subOperators: Set[PhysicalOpIdentity]): PhysicalPlan = {
    val newOps = operators.filter(op => subOperators.contains(op.id))
    val newLinks =
      links.filter(link =>
        subOperators.contains(link.fromOpId) && subOperators.contains(link.toOpId)
      )
    PhysicalPlan(newOps, newLinks)
  }

  /**
    * Returns the sub-plan made up of the given operator and all of its transitive
    * upstream operators (the connected component feeding it), with the links among them.
    */
  def getTransitiveUpstreamSubPlan(physicalOpId: PhysicalOpIdentity): PhysicalPlan = {
    @scala.annotation.tailrec
    def upstreamClosure(
        frontier: Set[PhysicalOpIdentity],
        collected: Set[PhysicalOpIdentity]
    ): Set[PhysicalOpIdentity] = {
      val next = frontier.flatMap(getUpstreamPhysicalOpIds) -- collected
      if (next.isEmpty) collected else upstreamClosure(next, collected ++ next)
    }
    getSubPlan(upstreamClosure(Set(physicalOpId), Set(physicalOpId)))
  }

  def getUpstreamPhysicalOpIds(physicalOpId: PhysicalOpIdentity): Set[PhysicalOpIdentity] = {
    dag.incomingEdgesOf(physicalOpId).asScala.map(e => dag.getEdgeSource(e)).toSet
  }

  def getUpstreamPhysicalLinks(physicalOpId: PhysicalOpIdentity): Set[PhysicalLink] = {
    links.filter(l => l.toOpId == physicalOpId)
  }

  def getDownstreamPhysicalLinks(physicalOpId: PhysicalOpIdentity): Set[PhysicalLink] = {
    links.filter(l => l.fromOpId == physicalOpId)
  }

  def topologicalIterator(): Iterator[PhysicalOpIdentity] = {
    new TopologicalOrderIterator(dag).asScala
  }

  /**
    * Computes the reverse topological layering of the DAG.
    * Each layer contains a set of operators with the same "distance" from the sinks.
    * This version correctly handles cases where multiple edges exist between nodes.
    */
  lazy val layeredReversedTopologicalOrder: Seq[Set[PhysicalOpIdentity]] = {
    // Track the number of remaining outgoing edges for each node
    val remainingSuccessors = scala.collection.mutable.Map[PhysicalOpIdentity, Int]()
    dag.vertexSet().forEach { v =>
      remainingSuccessors(v) = dag.outgoingEdgesOf(v).size()
    }

    // Initialize with sink nodes (those with zero outgoing edges)
    var currentLayer = remainingSuccessors.collect {
      case (v, 0) => v
    }.toSet
    currentLayer.foreach(remainingSuccessors.remove)

    // Accumulate layers from sink to source
    val layers = scala.collection.mutable.ArrayBuffer.empty[Set[PhysicalOpIdentity]]

    while (currentLayer.nonEmpty) {
      layers.append(currentLayer)
      val nextLayer = scala.collection.mutable.Set[PhysicalOpIdentity]()

      for (node <- currentLayer) {
        val incomingEdges = dag.incomingEdgesOf(node)
        incomingEdges.forEach { edge =>
          val pred = dag.getEdgeSource(edge)
          if (remainingSuccessors.contains(pred)) {
            remainingSuccessors(pred) -= 1
            if (remainingSuccessors(pred) == 0) {
              nextLayer += pred
              remainingSuccessors.remove(pred)
            }
          }
        }
      }

      currentLayer = nextLayer.toSet
    }

    layers.toSeq
  }

  def addOperator(physicalOp: PhysicalOp): PhysicalPlan = {
    this.copy(operators = Set(physicalOp) ++ operators)
  }

  def addLink(link: PhysicalLink): PhysicalPlan = {
    val formOp = operatorMap(link.fromOpId)
    val (_, _, outputSchema) = formOp.outputPorts(link.fromPortId)
    val newFromOp = formOp.addOutputLink(link)
    val newToOp = getOperator(link.toOpId)
      .addInputLink(link)
      .propagateSchema(outputSchema.toOption.map(schema => (link.toPortId, schema)))

    val newOperators = operatorMap +
      (link.fromOpId -> newFromOp) +
      (link.toOpId -> newToOp)
    this.copy(newOperators.values.toSet, links ++ Set(link))
  }

  def removeLink(
      link: PhysicalLink
  ): PhysicalPlan = {
    val fromOpId = link.fromOpId
    val toOpId = link.toOpId
    val newOperators = operatorMap +
      (fromOpId -> getOperator(fromOpId).removeOutputLink(link)) +
      (toOpId -> getOperator(toOpId).removeInputLink(link))
    this.copy(operators = newOperators.values.toSet, links.filter(l => l != link))
  }

  def setOperator(physicalOp: PhysicalOp): PhysicalPlan = {
    this.copy(operators = (operatorMap + (physicalOp.id -> physicalOp)).values.toSet)
  }

  @JsonIgnore
  def getPhysicalOpByWorkerId(workerId: ActorVirtualIdentity): PhysicalOp =
    getOperator(VirtualIdentityUtils.getPhysicalOpId(workerId))

  @JsonIgnore
  def getLinksBetween(
      from: PhysicalOpIdentity,
      to: PhysicalOpIdentity
  ): Set[PhysicalLink] = {
    links.filter(link => link.fromOpId == from && link.toOpId == to)

  }

  @JsonIgnore
  def getOutputPartitionInfo(
      link: PhysicalLink,
      upstreamPartitionInfo: PartitionInfo,
      opToWorkerNumberMapping: Map[PhysicalOpIdentity, Int]
  ): PartitionInfo = {
    val fromPhysicalOp = getOperator(link.fromOpId)
    val toPhysicalOp = getOperator(link.toOpId)

    // make sure this input is connected to this port
    assert(
      toPhysicalOp
        .getInputLinks(Some(link.toPortId))
        .map(link => link.fromOpId)
        .contains(fromPhysicalOp.id)
    )

    // partition requirement of this PhysicalOp on this input port
    val requiredPartitionInfo =
      toPhysicalOp.partitionRequirement
        .lift(link.toPortId.id)
        .flatten
        .getOrElse(UnknownPartition())

    // the upstream partition info satisfies the requirement, and number of worker match
    if (
      upstreamPartitionInfo.satisfies(requiredPartitionInfo) && opToWorkerNumberMapping.getOrElse(
        fromPhysicalOp.id,
        0
      ) == opToWorkerNumberMapping.getOrElse(toPhysicalOp.id, 0)
    ) {
      upstreamPartitionInfo
    } else {
      // we must re-distribute the input partitions
      requiredPartitionInfo

    }
  }

  @JsonIgnore
  def getBlockingAndDependeeLinks: Set[PhysicalLink] = {
    operators
      .flatMap { physicalOp =>
        {
          getUpstreamPhysicalOpIds(physicalOp.id)
            .flatMap { upstreamPhysicalOpId =>
              links
                .filter(link =>
                  link.fromOpId == upstreamPhysicalOpId && link.toOpId == physicalOp.id
                )
                .filter(link =>
                  getOperator(physicalOp.id).isInputLinkDependee(
                    link
                  ) || getOperator(upstreamPhysicalOpId).isOutputLinkBlocking(link)
                )
            }
        }
      } ++ loopBoundaryLinks
  }

  /**
    * The loops of this plan, each with the operators of one iteration. Walking the operators in
    * topological order from a Loop Start, an operator is inside the loop when a path from the Loop
    * Start reaches it before the matching Loop End, a side branch that never rejoins Loop End
    * included. A consumer that any path reaches through the Loop End is outside, and an inner loop
    * keeps only the operators that are also inside every loop around it. A Loop Start that no Loop
    * End closes has no loop.
    */
  @JsonIgnore
  @transient lazy val loops: List[PhysicalLoop] = {
    val starts = operators.filter(_.isLoopStart).map(_.id)
    if (starts.isEmpty) Nil
    else {
      val order = topologicalIterator().toVector
      val parents = links.groupMap(_.toOpId)(_.fromOpId)
      val ends = operators.filter(_.isLoopEnd).map(_.id)
      val blocks = starts.toList.flatMap { start =>
        val depth = mutable.Map(start -> 1)
        val exits = mutable.Set.empty[PhysicalOpIdentity]
        order.dropWhile(_ != start).tail.foreach { id =>
          val incoming = parents.getOrElse(id, Set.empty).flatMap(depth.get)
          // Once a path has passed the matching end, its consumers stay outside, even if
          // another path reaches the same consumer directly from a body operator.
          if (incoming.contains(0)) depth(id) = 0
          else if (incoming.nonEmpty) {
            val delta = if (starts(id)) 1 else if (ends(id)) -1 else 0
            depth(id) = incoming.max + delta
            if (depth(id) == 0) exits += id
          }
        }
        Option.when(exits.nonEmpty) {
          val members = depth.collect { case (id, d) if d > 0 => id }.toSet ++ exits
          PhysicalLoop(start, exits.toSet, members)
        }
      }
      // A side path in an inner loop may join a consumer beyond the outer end. That consumer
      // is outside both iterations, even when it has no input from the inner end.
      blocks
        .map { block =>
          val enclosing =
            blocks.filter(parent => parent.start != block.start && parent.members(block.start))
          val members =
            enclosing.foldLeft(block.members)((inside, parent) => inside.intersect(parent.members))
          block.copy(members = members, ends = block.ends.intersect(members))
        }
        .filter(_.ends.nonEmpty)
    }
  }

  /** The Loop Starts of the loops each operator is inside. */
  @transient private lazy val loopsAround: Map[PhysicalOpIdentity, Set[PhysicalOpIdentity]] =
    loops
      .flatMap(loop => loop.members.map(_ -> loop.start))
      .groupMap(_._1)(_._2)
      .map { case (op, loopStarts) => op -> loopStarts.toSet }
      .withDefaultValue(Set.empty)

  /**
    * The links a loop needs materialized in any execution mode. Loop Start reads its loop's input
    * table, and finds its checkpoint, through the storage of the link into it. A region holds the
    * operators of one set of loops, because the schedule re-runs a whole region for each iteration
    * of its loops: a link between operators inside different loops, such as one from a source
    * outside the loop to a body operator, or from a side branch to a consumer past the loop, is
    * materialized, and the operator outside runs once. Three kinds of body operator could send
    * rows ahead of a loop state their consumers bind at their first row, so their outputs are
    * materialized too, and the readers replay the state ahead of the rows: one with an input that
    * carries none of its loop's state; one whose code sends a state when its input ends
    * (`produce_state_on_finish`), after the rows it has already sent; and one with several input
    * links that no port dependency orders, which can get one link's rows before a state another
    * carries. That last kind reads every input through storage as well, as in a materialized run,
    * where each link's reader replays its states first.
    */
  @transient private lazy val loopBoundaryLinks: Set[PhysicalLink] = {
    val intoLoopStart = links.filter(link => getOperator(link.toOpId).isLoopStart)
    val betweenLoops = links.filter(link => loopsAround(link.fromOpId) != loopsAround(link.toOpId))
    val fedFromOutside = links
      .filter(link => !loopsAround(link.toOpId).subsetOf(loopsAround(link.fromOpId)))
      .map(_.toOpId)
      .filterNot(getOperator(_).isLoopStart)
    val body = loops.flatMap(_.members).toSet.filter { id =>
      val op = getOperator(id)
      !op.isLoopStart && !op.isLoopEnd
    }
    val stateOnFinish = body.filter { id =>
      getOperator(id).opExecInitInfo match {
        case OpExecWithCode(code, _) =>
          code.contains("produce_state_on_finish") || code.contains("produceStateOnFinish")
        case _ => false
      }
    }
    val merging = body.filter { id =>
      val op = getOperator(id)
      links.count(link => link.toOpId == id && !op.isInputLinkDependee(link)) > 1
    }
    intoLoopStart ++ betweenLoops ++ links.filter(link =>
      fedFromOutside(link.fromOpId) || stateOnFinish(link.fromOpId) || merging(link.fromOpId) ||
        merging(link.toOpId)
    )
  }

  @JsonIgnore
  def getDependeeLinks: Set[PhysicalLink] = {
    operators
      .flatMap { physicalOp =>
        {
          getUpstreamPhysicalOpIds(physicalOp.id)
            .flatMap { upstreamPhysicalOpId =>
              links
                .filter(link =>
                  link.fromOpId == upstreamPhysicalOpId && link.toOpId == physicalOp.id
                )
                .filter(link => getOperator(physicalOp.id).isInputLinkDependee(link))
            }
        }
      }
  }

  /**
    * create a DAG similar to the physical DAG but with all dependee links removed.
    */
  @JsonIgnore // this is needed to prevent the serialization issue
  def getDependeeLinksRemovedDAG: PhysicalPlan = {
    this.copy(operators, links.diff(getDependeeLinks))
  }

  /**
    * A link is a bridge if removal of that link would increase the number of (weakly) connected components in the DAG.
    * Assuming pipelining a link is more desirable than materializing it, and optimal physical plan always pipelines
    * a bridge. We can thus use bridges to optimize the process of searching for an optimal physical plan.
    *
    * @return All non-blocking links that are not bridges.
    */
  @JsonIgnore
  def getNonBridgeNonBlockingLinks: Set[PhysicalLink] = {
    val bridges =
      new BiconnectivityInspector[PhysicalOpIdentity, PhysicalLink](this.dag).getBridges.asScala
        .map { edge =>
          {
            val fromOpId = this.dag.getEdgeSource(edge)
            val toOpId = this.dag.getEdgeTarget(edge)
            links.find(l => l.fromOpId == fromOpId && l.toOpId == toOpId)
          }
        }
        .flatMap(_.toList)
    this.links.diff(getBlockingAndDependeeLinks).diff(bridges.toSet)
  }

  /**
    * A chain in a physical plan is a path such that each of its operators (except the first and the last operators)
    * is connected only to operators on the path. Assuming pipelining a link is more desirable than materializations,
    * and optimal physical plan has at most one link on each chain. We can thus use chains to optimize the process of
    * searching for an optimal physical plan. A maximal chain is a chain that is not a sub-path of any other chain.
    * A maximal chain can cover the optimizations of all its sub-chains, so finding only maximal chains is adequate for
    * optimization purposes. Note the definition of a chain has nothing to do with that of a connected component.
    *
    * @return All the maximal chains of this physical plan, where each chain is represented as a set of links.
    */
  private def getMaxChains: Set[Set[PhysicalLink]] = {
    val dijkstra = new AllDirectedPaths[PhysicalOpIdentity, PhysicalLink](this.dag)
    val chains = this.dag
      .vertexSet()
      .asScala
      .flatMap { ancestor =>
        {
          this.dag.getDescendants(ancestor).asScala.flatMap { descendant =>
            {
              dijkstra
                .getAllPaths(ancestor, descendant, true, Integer.MAX_VALUE)
                .asScala
                .filter(path =>
                  path.getLength > 1 &&
                    path.getVertexList.asScala
                      .filter(v => v != path.getStartVertex && v != path.getEndVertex)
                      .forall(v => this.dag.inDegreeOf(v) == 1 && this.dag.outDegreeOf(v) == 1)
                )
                .map(path =>
                  path.getEdgeList.asScala
                    .map { edge =>
                      {
                        val fromOpId = this.dag.getEdgeSource(edge)
                        val toOpId = this.dag.getEdgeTarget(edge)
                        links.find(l => l.fromOpId == fromOpId && l.toOpId == toOpId)
                      }
                    }
                    .flatMap(_.toList)
                    .toSet
                )
                .toSet
            }
          }
        }
      }
    chains.filter(s1 => chains.forall(s2 => s1 == s2 || !s1.subsetOf(s2))).toSet
  }

  def propagateSchema(inputSchemas: Map[PortIdentity, Schema]): PhysicalPlan = {
    var physicalPlan = PhysicalPlan(operators = Set.empty, links = Set.empty)
    this
      .topologicalIterator()
      .map(this.getOperator)
      .foreach({ physicalOp =>
        {
          val propagatedPhysicalOp = physicalOp.inputPorts.keys.foldLeft(physicalOp) {
            (op, inputPortId) =>
              op.propagateSchema(inputSchemas.get(inputPortId).map(schema => (inputPortId, schema)))
          }

          // Add the operator to the physical plan
          physicalPlan = physicalPlan.addOperator(propagatedPhysicalOp.propagateSchema())

          // Add internal links to the physical plan
          physicalPlan = getUpstreamPhysicalLinks(physicalOp.id).foldLeft(physicalPlan) {
            (plan, link) =>
              plan.addLink(link)
          }
        }
      })
    physicalPlan
  }
}
