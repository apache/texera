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

import org.apache.texera.amber.core.virtualidentity.{ActorVirtualIdentity, ChannelIdentity}
import org.apache.texera.amber.core.workflow.{
  BroadcastPartition,
  HashPartition,
  OneToOnePartition,
  PortIdentity,
  RangePartition,
  SinglePartition,
  UnknownPartition
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ChannelConfigSpec extends AnyFlatSpec with Matchers {
  import ChannelConfigSpec._

  private val port = PortIdentity(id = 0, internal = false)

  private def endpointsOf(configs: List[ChannelConfig]): List[(String, String)] =
    endpoints(configs.map(_.channelId))

  // ----- cross-product partition arms -----

  "generateChannelConfigs" should "produce the full from*to cross product for HashPartition" in {
    val out = ChannelConfig.generateChannelConfigs(
      twoSenders,
      receivers,
      port,
      HashPartition()
    )
    endpointsOf(out) shouldBe expectedCrossProduct(twoSenders, receivers)
    out.foreach(_.channelId.isControl shouldBe false)
    out.foreach(_.toPortId shouldBe port)
  }

  it should "produce the full from*to cross product for BroadcastPartition" in {
    val out = ChannelConfig.generateChannelConfigs(
      twoSenders,
      twoReceivers,
      port,
      BroadcastPartition()
    )
    endpointsOf(out) shouldBe expectedCrossProduct(twoSenders, twoReceivers)
  }

  it should "produce the full from*to cross product for RangePartition" in {
    val out = ChannelConfig.generateChannelConfigs(
      oneSender,
      twoReceivers,
      port,
      RangePartition(List("k"), 0L, 100L)
    )
    endpointsOf(out) shouldBe expectedCrossProduct(oneSender, twoReceivers)
  }

  it should "produce the full from*to cross product for UnknownPartition" in {
    val out = ChannelConfig.generateChannelConfigs(
      twoSenders,
      oneReceiver,
      port,
      UnknownPartition()
    )
    endpointsOf(out) shouldBe expectedCrossProduct(twoSenders, oneReceiver)
  }

  // ----- SinglePartition arm -----

  "SinglePartition" should "produce one channel per from-worker to the single to-worker" in {
    val out = ChannelConfig.generateChannelConfigs(
      senders,
      oneReceiver,
      port,
      SinglePartition()
    )
    endpointsOf(out) shouldBe List(("w1", "u1"), ("w2", "u1"), ("w3", "u1"))
  }

  it should "raise an AssertionError when more than one to-worker is supplied" in {
    // Pin: SinglePartition is only valid when collapsing onto exactly one
    // downstream worker; passing more violates the assertion in the source.
    assertThrows[AssertionError] {
      ChannelConfig.generateChannelConfigs(
        twoSenders,
        twoReceivers,
        port,
        SinglePartition()
      )
    }
  }

  // ----- OneToOnePartition arm -----

  "OneToOnePartition" should "zip equal-length from and to lists pairwise" in {
    val out = ChannelConfig.generateChannelConfigs(
      senders,
      receivers,
      port,
      OneToOnePartition()
    )
    endpointsOf(out) shouldBe List(("w1", "u1"), ("w2", "u2"), ("w3", "u3"))
  }

  it should "raise an AssertionError when from and to lengths differ" in {
    // OneToOnePartition contractually pairs each sender with exactly one
    // receiver, so mismatched lengths must fail loudly rather than silently
    // truncating to the shorter side (which is what `List.zip` would do).
    assertThrows[AssertionError] {
      ChannelConfig.generateChannelConfigs(
        senders,
        twoReceivers,
        port,
        OneToOnePartition()
      )
    }
    assertThrows[AssertionError] {
      ChannelConfig.generateChannelConfigs(
        oneSender,
        receivers,
        port,
        OneToOnePartition()
      )
    }
  }

  // ----- empty inputs -----

  // The previous block ended with `"OneToOnePartition" should ...`, so switch
  // back to `generateChannelConfigs` here. Otherwise the empty-input cases
  // (which exercise Hash/Broadcast arms too) and the toPortId test below
  // would be reported as `"OneToOnePartition" should ...`.
  "generateChannelConfigs" should "return an empty list when fromWorkerIds is empty (cross-product arm)" in {
    val out = ChannelConfig.generateChannelConfigs(
      Nil,
      twoReceivers,
      port,
      HashPartition()
    )
    out shouldBe empty
  }

  it should "return an empty list when toWorkerIds is empty (cross-product arm)" in {
    val out = ChannelConfig.generateChannelConfigs(
      twoSenders,
      Nil,
      port,
      HashPartition()
    )
    out shouldBe empty
  }

  it should "return an empty list when both inputs are empty (OneToOne)" in {
    val out = ChannelConfig.generateChannelConfigs(
      Nil,
      Nil,
      port,
      OneToOnePartition()
    )
    out shouldBe empty
  }

  // ----- toPortId propagation -----

  it should "propagate the same toPortId onto every produced ChannelConfig" in {
    val customPort = PortIdentity(id = 7, internal = true)
    val out = ChannelConfig.generateChannelConfigs(
      twoSenders,
      twoReceivers,
      customPort,
      BroadcastPartition()
    )
    out.foreach(_.toPortId shouldBe customPort)
  }
}

/** Workers and expected endpoints shared with LinkConfigSpec. */
object ChannelConfigSpec {
  val senders: List[ActorVirtualIdentity] = List("w1", "w2", "w3").map(ActorVirtualIdentity(_))
  val receivers: List[ActorVirtualIdentity] = List("u1", "u2", "u3").map(ActorVirtualIdentity(_))
  val oneSender: List[ActorVirtualIdentity] = senders.take(1)
  val oneReceiver: List[ActorVirtualIdentity] = receivers.take(1)
  val twoSenders: List[ActorVirtualIdentity] = senders.take(2)
  val twoReceivers: List[ActorVirtualIdentity] = receivers.take(2)

  /** The (sender, receiver) names of `channels`, in order. */
  def endpoints(channels: Seq[ChannelIdentity]): List[(String, String)] =
    channels.iterator.map(c => (c.fromWorkerId.name, c.toWorkerId.name)).toList

  /** Every sender paired with every receiver, sender-major. */
  def expectedCrossProduct(
      senders: List[ActorVirtualIdentity],
      receivers: List[ActorVirtualIdentity]
  ): List[(String, String)] =
    for (from <- senders; to <- receivers) yield (from.name, to.name)
}
