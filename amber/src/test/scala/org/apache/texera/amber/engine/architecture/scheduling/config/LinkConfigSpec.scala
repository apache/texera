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

package org.apache.texera.amber.engine.architecture.scheduling.config

import org.apache.texera.amber.core.workflow.{
  BroadcastPartition,
  HashPartition,
  OneToOnePartition,
  RangePartition,
  SinglePartition,
  UnknownPartition
}
import org.apache.texera.amber.engine.architecture.sendsemantics.partitionings.{
  BroadcastPartitioning,
  HashBasedShufflePartitioning,
  OneToOnePartitioning,
  RangeBasedShufflePartitioning,
  RoundRobinPartitioning
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class LinkConfigSpec extends AnyFlatSpec with Matchers {
  import ChannelConfigSpec._

  private val batch = 64

  // ----- HashPartition -----

  "toPartitioning" should "produce a HashBasedShufflePartitioning with full cross product channels" in {
    val out = LinkConfig.toPartitioning(
      twoSenders,
      receivers,
      HashPartition(List("k1", "k2")),
      batch
    )
    out shouldBe a[HashBasedShufflePartitioning]
    val hp = out.asInstanceOf[HashBasedShufflePartitioning]
    hp.batchSize shouldBe batch
    hp.hashAttributeNames shouldBe Seq("k1", "k2")
    endpoints(hp.channels) shouldBe expectedCrossProduct(twoSenders, receivers)
    hp.channels.foreach(_.isControl shouldBe false)
  }

  // ----- RangePartition -----

  "RangePartition" should "produce a RangeBasedShufflePartitioning carrying the range bounds and cross-product channels" in {
    val out = LinkConfig.toPartitioning(
      oneSender,
      twoReceivers,
      RangePartition(List("k"), 0L, 100L),
      batch
    )
    out shouldBe a[RangeBasedShufflePartitioning]
    val rp = out.asInstanceOf[RangeBasedShufflePartitioning]
    rp.batchSize shouldBe batch
    rp.rangeAttributeNames shouldBe Seq("k")
    rp.rangeMin shouldBe 0L
    rp.rangeMax shouldBe 100L
    endpoints(rp.channels) shouldBe expectedCrossProduct(oneSender, twoReceivers)
  }

  // ----- SinglePartition -----

  "SinglePartition" should "produce a OneToOnePartitioning with one channel per from-worker to the single to-worker" in {
    val out = LinkConfig.toPartitioning(
      senders,
      oneReceiver,
      SinglePartition(),
      batch
    )
    out shouldBe a[OneToOnePartitioning]
    val op = out.asInstanceOf[OneToOnePartitioning]
    op.batchSize shouldBe batch
    endpoints(op.channels) shouldBe Seq(("w1", "u1"), ("w2", "u1"), ("w3", "u1"))
  }

  it should "raise an AssertionError when more than one to-worker is supplied" in {
    assertThrows[AssertionError] {
      LinkConfig.toPartitioning(twoSenders, twoReceivers, SinglePartition(), batch)
    }
  }

  // ----- OneToOnePartition -----

  "OneToOnePartition" should "produce a OneToOnePartitioning with zip pairing for equal-length inputs" in {
    val out = LinkConfig.toPartitioning(
      senders,
      receivers,
      OneToOnePartition(),
      batch
    )
    out shouldBe a[OneToOnePartitioning]
    val op = out.asInstanceOf[OneToOnePartitioning]
    endpoints(op.channels) shouldBe Seq(("w1", "u1"), ("w2", "u2"), ("w3", "u3"))
  }

  it should "silently truncate when from and to lengths differ (current behavior)" in {
    // Pin: same `List.zip` truncation hazard as ChannelConfig (Bug #4799).
    // Documenting the parallel here so a fix that aligns the two helpers
    // surfaces this spec at the same time.
    val out = LinkConfig.toPartitioning(
      senders,
      twoReceivers,
      OneToOnePartition(),
      batch
    )
    val op = out.asInstanceOf[OneToOnePartitioning]
    endpoints(op.channels) shouldBe Seq(("w1", "u1"), ("w2", "u2"))
  }

  // ----- BroadcastPartition -----

  "BroadcastPartition" should "produce a BroadcastPartitioning with the full sender x receiver cross product" in {
    val out = LinkConfig.toPartitioning(
      senders,
      receivers,
      BroadcastPartition(),
      batch
    )
    out shouldBe a[BroadcastPartitioning]
    val bp = out.asInstanceOf[BroadcastPartitioning]
    bp.batchSize shouldBe batch
    endpoints(bp.channels) shouldBe expectedCrossProduct(senders, receivers)
  }

  it should "emit the full cross product even when sender and receiver counts differ" in {
    val out = LinkConfig.toPartitioning(
      senders,
      twoReceivers,
      BroadcastPartition(),
      batch
    )
    val bp = out.asInstanceOf[BroadcastPartitioning]
    endpoints(bp.channels) shouldBe expectedCrossProduct(senders, twoReceivers)
  }

  // ----- UnknownPartition -----

  "UnknownPartition" should "produce a RoundRobinPartitioning with the full cross product" in {
    val out = LinkConfig.toPartitioning(
      twoSenders,
      twoReceivers,
      UnknownPartition(),
      batch
    )
    out shouldBe a[RoundRobinPartitioning]
    val rr = out.asInstanceOf[RoundRobinPartitioning]
    rr.batchSize shouldBe batch
    endpoints(rr.channels) shouldBe expectedCrossProduct(twoSenders, twoReceivers)
  }

  // ----- empty inputs -----

  // The previous block ended with a `"UnknownPartition" should ...` subject.
  // Switch back to "toPartitioning" so test reports for the empty-input,
  // batch-propagation, and unsupported-branch cases below don't get
  // misattributed to UnknownPartition.
  "toPartitioning" should "return empty channels when fromWorkerIds is empty (cross-product arm)" in {
    val out = LinkConfig.toPartitioning(
      Nil,
      twoReceivers,
      HashPartition(),
      batch
    )
    out.asInstanceOf[HashBasedShufflePartitioning].channels shouldBe empty
  }

  it should "return empty channels when toWorkerIds is empty (cross-product arm)" in {
    val out = LinkConfig.toPartitioning(
      twoSenders,
      Nil,
      HashPartition(),
      batch
    )
    out.asInstanceOf[HashBasedShufflePartitioning].channels shouldBe empty
  }

  // ----- batch size propagation -----

  it should "propagate dataTransferBatchSize verbatim regardless of partitioning arm" in {
    val customBatch = 1024
    val out = LinkConfig.toPartitioning(
      oneSender,
      oneReceiver,
      OneToOnePartition(),
      customBatch
    )
    out.asInstanceOf[OneToOnePartitioning].batchSize shouldBe customBatch
  }

  // ----- unsupported branch -----

  it should "throw UnsupportedOperationException when partitionInfo is unrecognized" in {
    // PartitionInfo is sealed, so the only way to reach the catch-all
    // `case _` branch from a test is to pass an off-domain value such as
    // null. This pins the contract that an unknown PartitionInfo subtype
    // results in UnsupportedOperationException rather than silently
    // dropping into a default partitioning.
    assertThrows[UnsupportedOperationException] {
      LinkConfig.toPartitioning(
        oneSender,
        oneReceiver,
        null,
        batch
      )
    }
  }
}
