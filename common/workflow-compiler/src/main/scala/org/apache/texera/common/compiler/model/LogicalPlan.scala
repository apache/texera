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

package org.apache.texera.common.compiler.model

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.state.StateReferencing
import org.apache.texera.amber.core.storage.ScanFileResolver
import org.apache.texera.amber.core.virtualidentity.OperatorIdentity
import org.apache.texera.amber.core.workflow.ControlVariablePort
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.loop.{LoopEndOpDesc, LoopStartOpDesc}
import org.apache.texera.amber.operator.source.scan.ScanSourceOpDesc
import org.jgrapht.graph.DirectedAcyclicGraph
import org.jgrapht.util.SupplierUtil

import java.util
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.IteratorHasAsScala
import scala.util.{Failure, Success, Try}

object LogicalPlan {

  private def toJgraphtDAG(
      operatorList: List[LogicalOp],
      links: List[LogicalLink]
  ): DirectedAcyclicGraph[OperatorIdentity, LogicalLink] = {
    val workflowDag =
      new DirectedAcyclicGraph[OperatorIdentity, LogicalLink](
        null, // vertexSupplier
        SupplierUtil.createSupplier(classOf[LogicalLink]), // edgeSupplier
        false, // weighted
        true // allowMultipleEdges
      )
    operatorList.foreach(op => workflowDag.addVertex(op.operatorIdentifier))
    links.foreach(l =>
      workflowDag.addEdge(
        l.fromOpId,
        l.toOpId,
        l
      )
    )
    workflowDag
  }

  def apply(
      pojo: LogicalPlanPojo
  ): LogicalPlan = {
    LogicalPlan(pojo.operators, pojo.links)
  }
}

case class LogicalPlan(
    operators: List[LogicalOp],
    links: List[LogicalLink]
) extends LazyLogging {

  private lazy val operatorMap: Map[OperatorIdentity, LogicalOp] =
    operators.map(op => (op.operatorIdentifier, op)).toMap

  private lazy val jgraphtDag: DirectedAcyclicGraph[OperatorIdentity, LogicalLink] =
    LogicalPlan.toJgraphtDAG(operators, links)

  def getTopologicalOpIds: util.Iterator[OperatorIdentity] = jgraphtDag.iterator()

  def getOperator(opId: OperatorIdentity): LogicalOp = operatorMap(opId)

  def getTerminalOperatorIds: List[OperatorIdentity] =
    operatorMap.keys
      .filter(op => jgraphtDag.outDegreeOf(op) == 0)
      .toList

  def getUpstreamLinks(opId: OperatorIdentity): List[LogicalLink] = {
    links.filter(l => l.toOpId == opId)
  }

  /**
    * The operators inside some loop block, on a path LoopStart -> ... -> operator -> ... -> LoopEnd
    * whose two ends match, each with the LoopStarts of the blocks it is inside: those with a path
    * to it on which no LoopEnd closes their block (a LoopEnd closes the innermost block the path
    * opened). A control operator is not inside its own block, but an inner block's are inside the
    * outer one. The property panel decides where it offers `$K` with a port of this
    * (`enclosingLoopStarts`, loop-block.util.ts); `LogicalPlanSpec` and the port's spec run the same
    * cases (loop-blocks.json), so the two agree.
    */
  lazy val enclosingLoopStarts: Map[OperatorIdentity, Set[OperatorIdentity]] = {
    val order = getTopologicalOpIds.asScala.toList
    // 1 for a LoopStart, which opens a block, -1 for a LoopEnd, which closes one, 0 otherwise.
    val change = operatorMap.map {
      case (id, _: LoopStartOpDesc) => id -> 1
      case (id, _: LoopEndOpDesc)   => id -> -1
      case (id, _)                  => id -> 0
    }
    val upstream = links.groupMap(_.toOpId)(_.fromOpId).withDefaultValue(Nil)
    val downstream = links.groupMap(_.fromOpId)(_.toOpId).withDefaultValue(Nil)
    // The most blocks a path from each operator closes that it did not open, the operator
    // included; a block closed below is one besides a LoopEnd's own.
    val closing = order.reverse.foldLeft(Map.empty[OperatorIdentity, Int]) { (closing, id) =>
      closing.updated(id, (0 :: downstream(id).map(closing)).max - change(id))
    }
    val closedBelow = order.filter(id => closing(id) > (if (change(id) < 0) 1 else 0)).toSet
    order
      .filter(change(_) > 0)
      .flatMap { start =>
        // The most blocks a path from `start` leaves open at each operator, its own still open.
        val open = order.dropWhile(_ != start).tail.foldLeft(Map(start -> 1)) { (open, id) =>
          upstream(id).flatMap(open.get).maxOption.map(_ + change(id)) match {
            case Some(blocks) if blocks > 0 => open.updated(id, blocks)
            case _                          => open
          }
        }
        (open.keySet - start).intersect(closedBelow).map(_ -> start)
      }
      .groupMap(_._1)(_._2)
      .map { case (id, starts) => id -> starts.toSet }
  }

  def operatorsInsideLoopBlocks: Set[OperatorIdentity] = enclosingLoopStarts.keySet

  /**
    * The operators that receive control variables: those inside a loop block, whose links carry
    * the block's state, and those with a link into their control-variable port.
    */
  lazy val operatorsReceivingControlVariables: Set[OperatorIdentity] =
    operatorsInsideLoopBlocks ++
      links.filter(link => ControlVariablePort.is(link.toPortId)).map(_.toOpId)

  /**
    * The operators where a side path that left a loop block without passing its LoopEnd first
    * meets a path through that LoopEnd, the two bringing different blocks' states at one nesting
    * level. On a path, a block is open from its LoopStart until a LoopEnd closes the innermost
    * block the path opened, and the innermost open block's state travels at the deepest level.
    * The side path still has the block open, while past the LoopEnd a block around it, or one
    * opened after it, travels at that level, so the operator would get two loops' states at once.
    * Outside every block, the LoopEnd's output carries no loop's state, and the side path's meets
    * nothing. Operators downstream of a meeting are not listed again.
    */
  lazy val loopSidePathMeetings: Set[OperatorIdentity] = {
    // One path to an operator: the blocks it leaves open after it, the innermost last, and the
    // blocks it closed.
    type Path = (List[OperatorIdentity], Set[OperatorIdentity])
    val upstream = links.groupMap(_.toOpId)(_.fromOpId).withDefaultValue(Nil)
    // One path has a block open that the other closed, and counted from the innermost block
    // outward the two have different blocks open at a level both have.
    def meet(paths: Set[Path]): Boolean =
      paths.exists {
        case (open, _) =>
          paths.exists {
            case (otherOpen, closed) =>
              open.exists(closed) &&
                open.reverseIterator.zip(otherOpen.reverseIterator).exists { case (a, b) => a != b }
          }
      }
    val none =
      (
        Map.empty[OperatorIdentity, Set[Path]],
        Set.empty[OperatorIdentity],
        Set.empty[OperatorIdentity]
      )
    getTopologicalOpIds.asScala
      .foldLeft(none) {
        case ((paths, pastAMeeting, meetings), id) =>
          val arriving: Set[Path] =
            if (upstream(id).isEmpty) Set((Nil, Set.empty))
            else upstream(id).flatMap(paths).toSet
          val leaving = operatorMap(id) match {
            case _: LoopStartOpDesc => arriving.map { case (open, closed) => (open :+ id, closed) }
            case _: LoopEndOpDesc =>
              arriving.map {
                case (open, closed) => (open.dropRight(1), closed ++ open.lastOption)
              }
            case _ => arriving
          }
          val downstream = upstream(id).exists(pastAMeeting)
          val meetsHere = !downstream && meet(arriving)
          (
            paths.updated(id, leaving),
            if (downstream || meetsHere) pastAMeeting + id else pastAMeeting,
            if (meetsHere) meetings + id else meetings
          )
      }
      ._3
  }

  /**
    * Resolves each scan source operator's user-given file name to a URI and sets it on the
    * operator via `setResolvedFileName`.
    *
    * @param fileResolver resolves scan source file names to URIs
    * @param errorList if given, errors encountered during resolution are appended to it;
    *                  otherwise the first error is thrown
    */
  def resolveScanSourceOpFileName(
      fileResolver: ScanFileResolver,
      errorList: Option[ArrayBuffer[(OperatorIdentity, Throwable)]]
  ): Unit = {
    operators.foreach {
      case operator @ (scanOp: ScanSourceOpDesc) =>
        Try {
          // Resolve file path for ScanSourceOpDesc
          val fileName = scanOp.fileName.getOrElse(
            throw new RuntimeException(
              "No file selected. Please select a file from the 'File' dropdown in the right panel."
            )
          )
          // A file name such as "$file" that a control variable supplies is resolved by the
          // executor once the variable is bound.
          val boundAtRunTime =
            StateReferencing.referencedVariable(fileName).isDefined &&
              operatorsReceivingControlVariables.contains(operator.operatorIdentifier)
          if (!boundAtRunTime) {
            val fileUri = fileResolver.resolve(fileName) // Convert to URI

            // Set the URI in the ScanSourceOpDesc
            scanOp.setResolvedFileName(fileUri)
          }
        } match {
          case Success(_) => // Successfully resolved and set the file URI

          case Failure(err) =>
            logger.error("Error resolving file path for ScanSourceOpDesc", err)
            errorList match {
              case Some(errList) =>
                errList.append((operator.operatorIdentifier, err))
              case None =>
                // Throw the error if no errorList is provided
                throw err
            }
        }

      case _ => // Skip non-ScanSourceOpDesc operators
    }
  }
}
