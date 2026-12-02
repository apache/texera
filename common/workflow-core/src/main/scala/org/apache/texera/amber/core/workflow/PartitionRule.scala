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

/**
  * How an operator's output is partitioned, given how its inputs are. The scheduler applies the
  * rule while it plans a region. It is data rather than a function, so that a plan can be written
  * as text ([[PhysicalPlanCodec]]).
  */
sealed trait PartitionRule {

  /**
    * @param inputs the partitioning of each input port, one entry per port, in the order the
    *               scheduler hands them over. That is not port order: ResourceAllocator groups
    *               the inputs by port id in a hash map, so for ports 0 and 1 the head is port 1.
    */
  def outputPartition(inputs: List[PartitionInfo]): PartitionInfo
}

object PartitionRule {

  /** Partitioned like the head of the inputs. An operator has this rule by default. */
  case object FirstInput extends PartitionRule {
    override def outputPartition(inputs: List[PartitionInfo]): PartitionInfo = inputs.head
  }

  /** Partitioned this way, whatever the inputs are. */
  final case class Fixed(partition: PartitionInfo) extends PartitionRule {
    override def outputPartition(inputs: List[PartitionInfo]): PartitionInfo = partition
  }

  /**
    * Like [[FirstInput]], but a hash or range partitioning that names no column becomes unknown.
    * Projection, which has one input port, has this rule.
    */
  case object KeepKeyedInput extends PartitionRule {
    override def outputPartition(inputs: List[PartitionInfo]): PartitionInfo =
      inputs.head match {
        case HashPartition(names) if names.isEmpty        => UnknownPartition()
        case RangePartition(names, _, _) if names.isEmpty => UnknownPartition()
        case input                                        => input
      }
  }
}
