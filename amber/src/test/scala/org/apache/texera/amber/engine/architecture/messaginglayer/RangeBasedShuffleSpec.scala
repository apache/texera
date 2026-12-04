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

package org.apache.texera.amber.engine.architecture.messaginglayer

import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{ActorVirtualIdentity, ChannelIdentity}
import org.apache.texera.amber.engine.architecture.sendsemantics.partitioners.RangeBasedShufflePartitioner
import org.apache.texera.amber.engine.architecture.sendsemantics.partitionings.RangeBasedShufflePartitioning
import org.scalatest.flatspec.AnyFlatSpec

class RangeBasedShuffleSpec extends AnyFlatSpec {
  private val sender = ActorVirtualIdentity("batch producer mock")
  private val receivers = (1 to 5).map(i => ActorVirtualIdentity(s"rec$i")).toList
  private val intAttr = new Attribute("Attr1", AttributeType.INTEGER)
  private val intSchema = Schema().add(intAttr)

  /** A partitioner over [-400, 600] with one channel to each of `destinations`, in order. */
  private def range(
      keys: Seq[String] = Seq("Attr1"),
      destinations: Seq[ActorVirtualIdentity] = receivers
  ): RangeBasedShufflePartitioner =
    RangeBasedShufflePartitioner(
      RangeBasedShufflePartitioning(
        400,
        destinations.map(to => ChannelIdentity(sender, to, isControl = false)),
        keys,
        -400L,
        600L
      )
    )

  private val partitioner = range()
  private def intTuple(value: Int): Tuple = Tuple.builder(intSchema).add(intAttr, value).build()

  "RangeBasedShuffleSpec" should "return 0 when value is less than rangeMin" in {
    // `toList`, not `next()`: range partitioning routes each tuple to exactly one bucket. The
    // `Iterator[Int]` return type is shared with BroadcastPartitioner, which legitimately yields
    // many, so "exactly one" is this partitioner's contract and not the type's.
    //
    // -600 sits in the one window where the clamp and the raw arithmetic agree: Long division
    // truncates toward zero, so (-600 - -400) / 201 is 0 with or without the guard. -1000 is
    // outside it -- unclamped the arithmetic yields -2, and `OutputManager.passTupleToDownstream`
    // feeds the bucket index straight into `partitioner.allReceivers(...)`.
    Seq(-600, -1000).foreach { value =>
      withClue(s"value $value: ") {
        assert(partitioner.getBucketIndex(intTuple(value)).toList == List(0))
      }
    }
  }

  "RangeBasedShuffleSpec" should "return last receiver when value is more than rangeMax" in {
    assert(partitioner.getBucketIndex(intTuple(800)).toList == List(4))
  }

  "RangeBasedShuffleSpec" should "find index correctly" in {
    Seq(-400 -> 0, -200 -> 0, -199 -> 1).foreach {
      case (value, bucket) =>
        withClue(s"value $value: ") {
          assert(partitioner.getBucketIndex(intTuple(value)).toList == List(bucket))
        }
    }
  }

  "RangeBasedShuffleSpec" should "handle different data types correctly" in {
    def bucketOf(attr: Attribute, value: Any): List[Int] = {
      val tuple = Tuple.builder(Schema().add(attr)).add(attr, value).build()
      range(Seq(attr.getName)).getBucketIndex(tuple).toList
    }

    assert(partitioner.getBucketIndex(intTuple(-90)).toList == List(1))
    assert(bucketOf(new Attribute("Attr2", AttributeType.DOUBLE), -90.5) == List(1))
    assert(bucketOf(new Attribute("Attr3", AttributeType.LONG), -90L) == List(1))
  }

  "RangeBasedShuffleSpec" should "refuse a range attribute it cannot widen to a Long" in {
    // Only LONG / INTEGER / DOUBLE reach the bucket arithmetic. Anything else has to fail loudly:
    // `fieldVal` starts at -1, so a silently skipped type would route every tuple of that column
    // to bucket 0 (below rangeMin) instead of spreading it, and the sort a RangePartition exists
    // to enable would be wrong rather than absent.
    val stringAttr = new Attribute("Attr4", AttributeType.STRING)
    // Two range attributes, the unsupported one FIRST. Only `rangeAttributeNames.head` is
    // consulted, so a partitioner that reached for any other name would find the INTEGER column
    // and bucket the tuple instead of refusing it -- which for the one production declarer
    // (SortPartitionsOpDesc) means routing by an unintended column rather than failing.
    val stringSchema = Schema().add(stringAttr).add(intAttr)
    val stringFirst = range(Seq("Attr4", "Attr1"), receivers.take(2))
    val tuple = Tuple.builder(stringSchema).add(stringAttr, "100").add(intAttr, 5).build()

    val failure = intercept[RuntimeException](stringFirst.getBucketIndex(tuple))

    // The message names the offending *type*, not the attribute: "Attr4" would not tell the user
    // what about the column is unsupported.
    assert(failure.getMessage == "unsupported attribute type: string")
  }

  "RangeBasedShuffleSpec" should "collapse a receiver when its channels name it twice" in {
    // Two channels can land on the same worker. `allReceivers` is what the bucket index is an
    // index *into*, and its size is also the divisor behind the bucket width, so keeping the
    // duplicate would both mis-address a bucket and shrink every bucket.
    val deduplicating =
      range(destinations = List(receivers(0), receivers(1), receivers(0), receivers(2)))

    // First occurrence wins and channel order is preserved.
    assert(deduplicating.allReceivers == receivers.take(3))
    // ...and the bucket width follows the deduplicated count: 3 receivers over [-400, 600] give
    // 334 keys each, so -100 is still in the first bucket. With the duplicate counted the width
    // would be 251 and -100 would land in the second.
    assert(deduplicating.getBucketIndex(intTuple(-100)).toList == List(0))
    // ...and so does the one place the receiver *count* addresses a bucket rather than sizing one:
    // the above-rangeMax clamp returns the last index, which is 2 for the three deduplicated
    // receivers and would be 3 -- past the end of `allReceivers` -- for the four raw channels.
    assert(deduplicating.getBucketIndex(intTuple(800)).toList == List(2))
  }
}
