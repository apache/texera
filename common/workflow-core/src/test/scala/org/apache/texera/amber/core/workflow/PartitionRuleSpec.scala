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

import org.apache.texera.amber.core.workflow.PartitionRule.{Fixed, FirstInput, KeepKeyedInput}
import org.scalatest.flatspec.AnyFlatSpec

class PartitionRuleSpec extends AnyFlatSpec {

  private val hashOnK = HashPartition(List("k"))
  private val rangeOnK = new RangePartition(List("k"), 0L, 100L)
  private val emptyHash = HashPartition(List.empty)
  // RangePartition.apply turns an empty key list into UnknownPartition, so `new` is the only
  // way to build the empty range a rule can still be handed.
  private val emptyRange = new RangePartition(List.empty, 0L, 100L)
  private val unkeyed: List[PartitionInfo] =
    List(SinglePartition(), OneToOnePartition(), BroadcastPartition(), UnknownPartition())
  private val everyKind: List[PartitionInfo] =
    hashOnK :: rangeOnK :: emptyHash :: emptyRange :: unkeyed

  "PartitionRule.FirstInput" should "partition the output like the head of its inputs" in {
    everyKind.foreach { input =>
      assert(FirstInput.outputPartition(List(input)) == input)
      assert(FirstInput.outputPartition(List(input, SinglePartition())) == input)
    }
  }

  "PartitionRule.Fixed" should "give its own partitioning whatever the inputs are" in {
    everyKind.foreach { fixed =>
      everyKind.foreach(input => assert(Fixed(fixed).outputPartition(List(input)) == fixed))
      assert(Fixed(fixed).outputPartition(List.empty) == fixed)
    }
  }

  "PartitionRule.KeepKeyedInput" should "keep a hash or range partitioning that names columns" in {
    assert(KeepKeyedInput.outputPartition(List(hashOnK)) == hashOnK)
    assert(KeepKeyedInput.outputPartition(List(rangeOnK)) == rangeOnK)
  }

  it should "make a hash or range partitioning that names no column unknown" in {
    assert(KeepKeyedInput.outputPartition(List(emptyHash)) == UnknownPartition())
    assert(KeepKeyedInput.outputPartition(List(emptyRange)) == UnknownPartition())
  }

  it should "pass on any partitioning that is neither hash nor range" in {
    unkeyed.foreach(input => assert(KeepKeyedInput.outputPartition(List(input)) == input))
  }

  it should "look at the head of its inputs only" in {
    assert(KeepKeyedInput.outputPartition(List(SinglePartition(), emptyHash)) == SinglePartition())
    assert(KeepKeyedInput.outputPartition(List(emptyHash, hashOnK)) == UnknownPartition())
  }

  "PartitionRule" should "derive nothing from no inputs, unless the rule is fixed" in {
    assertThrows[NoSuchElementException](FirstInput.outputPartition(List.empty))
    assertThrows[NoSuchElementException](KeepKeyedInput.outputPartition(List.empty))
  }

  it should "compare by value, so two compiles of an operator give equal rules" in {
    assert(Fixed(HashPartition(List("k"))) == Fixed(HashPartition(List("k"))))
    assert(Fixed(HashPartition(List("k"))) != Fixed(HashPartition(List("j"))))
  }
}
