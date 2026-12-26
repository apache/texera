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

import org.apache.texera.amber.core.workflow.PartitionRule.{Fixed, SameAsInput}
import org.scalatest.flatspec.AnyFlatSpec

class PartitionRuleSpec extends AnyFlatSpec {

  private val everyKind: List[PartitionInfo] = List(
    HashPartition(List("k")),
    HashPartition(),
    new RangePartition(List("k"), 0L, 100L),
    SinglePartition(),
    OneToOnePartition(),
    BroadcastPartition(),
    UnknownPartition()
  )

  "PartitionRule.SameAsInput" should "partition the output like the one input" in {
    everyKind.foreach(input => assert(SameAsInput.outputPartition(List(input)) == input))
  }

  it should "not say how the output of several inputs is partitioned, whatever their order is" in {
    for {
      first <- everyKind
      second <- everyKind
    } {
      assert(SameAsInput.outputPartition(List(first, second)) == UnknownPartition())
      assert(SameAsInput.outputPartition(List(first, second, first)) == UnknownPartition())
    }
  }

  it should "not say how the output of no input is partitioned" in {
    assert(SameAsInput.outputPartition(List.empty) == UnknownPartition())
  }

  "PartitionRule.Fixed" should "give its own partitioning whatever the inputs are" in {
    everyKind.foreach { fixed =>
      everyKind.foreach(input => assert(Fixed(fixed).outputPartition(List(input)) == fixed))
      assert(Fixed(fixed).outputPartition(List.empty) == fixed)
    }
  }

  "PartitionRule" should "compare by value, so two compiles of an operator give equal rules" in {
    assert(Fixed(HashPartition(List("k"))) == Fixed(HashPartition(List("k"))))
    assert(Fixed(HashPartition(List("k"))) != Fixed(HashPartition(List("j"))))
  }
}
