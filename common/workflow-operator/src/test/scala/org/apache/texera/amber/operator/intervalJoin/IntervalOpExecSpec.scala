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

package org.apache.texera.amber.operator.intervalJoin

import org.apache.texera.amber.core.tuple._
import org.apache.texera.amber.core.workflow.PortIdentity
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.flatspec.AnyFlatSpec

import java.sql.Timestamp
import scala.collection.mutable.ArrayBuffer
import scala.util.Random
class IntervalOpExecSpec extends AnyFlatSpec {
  val left: Int = 0
  val right: Int = 1

  // The generated inputs, the order they are fed in, and the interval constant all
  // used to come from the global unseeded `scala.util.Random`, so every run drove
  // the operator down a different set of branches. Each generator below is seeded
  // from this constant and created fresh at its use site, so the inputs are
  // identical on every run and independent of test execution order.
  private val Seed: Long = 20260819L

  def newTuple[T](name: String, n: Int, i: T, attributeType: AttributeType): Tuple = {
    Tuple(schema(name, attributeType, n), Array[Any](i, i))
  }

  def doubleTuple(name: String, n: Int, i: Double): Tuple =
    newTuple[Double](name, n, i, AttributeType.DOUBLE)

  def schema(name: String, attributeType: AttributeType, n: Int = 1): Schema = {
    Schema()
      .add(new Attribute(name, attributeType))
      .add(new Attribute(name + "_" + n, attributeType))

  }

  def timeStampTuple(name: String, n: Int, i: Timestamp): Tuple =
    newTuple[Timestamp](name, n, i, AttributeType.TIMESTAMP)

  private def intervalEnd(ts: Timestamp, unit: TimeIntervalType, constant: Long): Long = {
    val ldt = ts.toLocalDateTime
    val shifted = unit match {
      case TimeIntervalType.YEAR   => ldt.plusYears(constant)
      case TimeIntervalType.MONTH  => ldt.plusMonths(constant)
      case TimeIntervalType.DAY    => ldt.plusDays(constant)
      case TimeIntervalType.HOUR   => ldt.plusHours(constant)
      case TimeIntervalType.MINUTE => ldt.plusMinutes(constant)
      case TimeIntervalType.SECOND => ldt.plusSeconds(constant)
    }
    Timestamp.valueOf(shifted).getTime
  }

  private def withExec(desc: IntervalJoinOpDesc)(body: IntervalJoinOpExec => Unit): Unit = {
    val exec = new IntervalJoinOpExec(objectMapper.writeValueAsString(desc))
    exec.open()
    try body(exec)
    finally exec.close()
  }

  def bruteForceJoin[T](
      leftInput: Array[T],
      rightInput: Array[T],
      includeLeftBound: Boolean,
      includeRightBound: Boolean,
      constant: Long,
      dataType: AttributeType,
      timeIntervalType: TimeIntervalType = TimeIntervalType.DAY
  ): Int = {
    var resultSize: Int = 0
    for (k <- leftInput.indices; i <- rightInput.indices) {
      val (leftVal, leftBound, rightBound) = dataType match {
        case AttributeType.INTEGER =>
          val r = rightInput(i).asInstanceOf[Int].toLong
          (leftInput(k).asInstanceOf[Int].toLong, r, r + constant)
        case AttributeType.LONG =>
          val r = rightInput(i).asInstanceOf[Long]
          (leftInput(k).asInstanceOf[Long], r, r + constant)
        case AttributeType.TIMESTAMP =>
          val r = rightInput(i).asInstanceOf[Timestamp]
          (
            leftInput(k).asInstanceOf[Timestamp].getTime,
            r.getTime,
            intervalEnd(r, timeIntervalType, constant)
          )
        case _ => throw new RuntimeException(s"unexpected type $dataType")
      }
      if (compare(leftVal, leftBound, rightBound, includeLeftBound, includeRightBound)) {
        resultSize += 1
      }
    }
    resultSize
  }

  def compare(
      input1: Long,
      leftBound: Long,
      rightBound: Long,
      includeLeftBound: Boolean,
      includeRightBound: Boolean
  ): Boolean =
    (if (includeLeftBound) input1 >= leftBound else input1 > leftBound) &&
      (if (includeRightBound) input1 <= rightBound else input1 < rightBound)

  def testJoin[T](
      leftKey: String = "point",
      rightKey: String = "range",
      includeLeftBound: Boolean = true,
      includeRightBound: Boolean = true,
      dataType: AttributeType,
      timeIntervalType: TimeIntervalType = TimeIntervalType.DAY,
      intervalConstant: Long = 3L,
      leftInput: Array[T],
      rightInput: Array[T]
  ): Unit = {
    val inputSchemas =
      Map(
        PortIdentity() -> schema(leftKey, dataType),
        PortIdentity(1) -> schema(rightKey, dataType)
      )
    val opDesc = new IntervalJoinOpDesc(
      leftKey,
      rightKey,
      intervalConstant,
      includeLeftBound,
      includeRightBound,
      timeIntervalType
    )
    val outputSchema = opDesc.getExternalOutputSchemas(inputSchemas).values.head
    withExec(opDesc) { opExec =>
      var leftIndex: Int = 0
      var rightIndex: Int = 0
      val orderRandom = new Random(Seed)
      val leftOrder = LazyList.continually(orderRandom.nextInt(10)).take(leftInput.length).toList
      val rightOrder = LazyList.continually(orderRandom.nextInt(10)).take(rightInput.length).toList
      val outputTuples: ArrayBuffer[Tuple] = new ArrayBuffer[Tuple]

      def feed(key: String, value: T, port: Int): Unit =
        outputTuples.appendAll(
          opExec
            .processTuple(newTuple[T](key, 1, value, dataType), port)
            .map(_.asInstanceOf[SchemaEnforceable].enforceSchema(outputSchema))
        )

      while (leftIndex < leftOrder.size || rightIndex < rightOrder.size) {
        if (
          leftIndex < leftOrder.size && (rightIndex >= rightOrder.size || leftOrder(
            leftIndex
          ) < rightOrder(rightIndex))
        ) {
          feed(leftKey, leftInput(leftIndex), left)
          leftIndex += 1
        } else if (rightIndex < rightOrder.size) {
          feed(rightKey, rightInput(rightIndex), right)
          rightIndex += 1
        }
      }
      val bruteForceResult: Int = bruteForceJoin(
        leftInput,
        rightInput,
        includeLeftBound,
        includeRightBound,
        intervalConstant,
        dataType,
        timeIntervalType
      )
      assert(outputTuples.size == bruteForceResult)
      assert(opExec.onFinish(left).isEmpty)
      assert(opExec.onFinish(right).isEmpty)
      if (outputTuples.nonEmpty)
        assert(outputTuples.head.getSchema.getAttributeNames.length == 4)
    }
  }

  Seq(
    ("work with Integer value int [] interval, simple test", "point", "range", true, true),
    ("work with Integer value int [] interval, same key", "same", "same", true, true),
    ("work with Integer value int [) interval", "point", "range", true, false),
    ("work with Integer value int (] interval", "point", "range", false, true),
    ("work with Integer value int () interval", "point", "range", false, false)
  ).foreach {
    case (title, leftKey, rightKey, includeLeft, includeRight) =>
      it should title in {
        testJoin[Int](
          leftKey = leftKey,
          rightKey = rightKey,
          includeLeftBound = includeLeft,
          includeRightBound = includeRight,
          dataType = AttributeType.INTEGER,
          leftInput = (1 to 10).toArray,
          rightInput = Array(1, 5, 8)
        )
      }
  }

  Seq(
    ("left", (10 to 1 by -1).toArray, Array(1, 5, 8)),
    ("right", (1 to 10).toArray, Array(8, 5, 1)),
    ("left and right", Array(4, 9, 1, 7, 10, 2, 6, 3, 8, 5), Array(5, 8, 1))
  ).foreach {
    case (side, leftInput, rightInput) =>
      it should s"find every match when the $side input is not sorted" in {
        testJoin[Int](
          dataType = AttributeType.INTEGER,
          leftInput = leftInput,
          rightInput = rightInput
        )
      }
  }

  it should "work with Timestamp value int [] interval" in {
    testJoin[Timestamp](
      includeLeftBound = false,
      includeRightBound = true,
      dataType = AttributeType.TIMESTAMP,
      leftInput = (1L to 10L).map(new Timestamp(_)).toArray,
      rightInput = Array(1L, 5L, 8L).map(new Timestamp(_))
    )
  }

  it should "work with Double value int [] interval" in {
    val desc = new IntervalJoinOpDesc("point_1", "range_1", 3L, true, true, TimeIntervalType.DAY)
    withExec(desc) { opExec =>
      val pointList: Array[Double] = Array(1.1, 2.1, 3.1, 4.1, 5.1, 6.1, 7.1, 8.1, 9.1, 10.1)
      pointList.foreach(i => assert(opExec.processTuple(doubleTuple("point", 1, i), left).isEmpty))
      assert(opExec.onFinish(left).isEmpty)
      val outputTuples = Array(1.1, 5.1, 8.1)
        .flatMap(i => opExec.processTuple(doubleTuple("range", 1, i), right))
        .toList
      assert(outputTuples.size == 11)
      assert(outputTuples.head.getFields.length == 4)
    }
  }

  Seq(
    ("work with Long value int [] interval", false, false),
    ("work with basic two input streams with left empty table", true, false),
    ("work with basic two input streams with right empty table", false, true)
  ).foreach {
    case (title, emptyLeft, emptyRight) =>
      it should title in {
        testJoin[Long](
          dataType = AttributeType.LONG,
          leftInput = if (emptyLeft) Array() else (1L to 10L).toArray,
          rightInput = if (emptyRight) Array() else Array(1L, 5L, 8L)
        )
      }
  }

  it should "test larger dataset(1k)" in {
    val dataRandom = new Random(Seed)
    val pointList: Array[Long] = LazyList.continually(dataRandom.nextLong()).take(1000).toArray
    val rangeList: Array[Long] = LazyList.continually(dataRandom.nextLong()).take(1000).toArray
    testJoin[Long](
      dataType = AttributeType.LONG,
      intervalConstant = dataRandom.nextInt(1000).toLong,
      leftInput = pointList,
      rightInput = rangeList
    )
  }

  it should "join timestamps across every interval unit" in {
    val base = Timestamp.valueOf("2020-01-01 00:00:00")
    Seq(
      TimeIntervalType.YEAR,
      TimeIntervalType.MONTH,
      TimeIntervalType.HOUR,
      TimeIntervalType.MINUTE,
      TimeIntervalType.SECOND
    ).foreach { unit =>
      withExec(new IntervalJoinOpDesc("point", "range", 3L, true, true, unit)) { exec =>
        assert(exec.processTuple(timeStampTuple("range", 1, base), right).isEmpty)
        val out = exec.processTuple(timeStampTuple("point", 1, base), left).toList
        assert(out.size == 1, s"expected a match for unit $unit")
        assert(out.head.getFields.length == 4)
      }
    }
  }

  it should "fall back to day semantics when timeIntervalType is left unset" in {
    // Every other test builds the desc through the 6-argument constructor,
    // which always supplies Some(...). Leaving `timeIntervalType` unset omits
    // the property, and it deserializes back as Some(null) — neither a
    // recognised unit nor None. That is what used to throw a MatchError, and
    // it is why the fallback has to be a catch-all instead of `case None`.
    val desc = new IntervalJoinOpDesc()
    desc.leftAttributeName = "point"
    desc.rightAttributeName = "range"
    desc.constant = 3L

    withExec(desc) { exec =>
      val base = Timestamp.valueOf("2020-03-05 00:00:00")
      assert(exec.processTuple(timeStampTuple("range", 1, base), right).isEmpty)

      // The fallback adds `constant` DAYS, so +2 days is inside [base, base+3d]
      // and +4 days is outside. Dates avoid Feb 29 and DST boundaries.
      val inside = Timestamp.valueOf("2020-03-07 00:00:00")
      assert(exec.processTuple(timeStampTuple("point", 1, inside), left).toList.size == 1)

      val outside = Timestamp.valueOf("2020-03-09 00:00:00")
      assert(exec.processTuple(timeStampTuple("point", 1, outside), left).toList.isEmpty)
    }
  }

  // A null key used to unbox to 0 for a number, so it joined as if it were 0,
  // and to throw for a timestamp, which failed the run.
  it should "let a null key match nothing on either side" in {
    val zero = Map[AttributeType, Any](
      AttributeType.INTEGER -> 0,
      AttributeType.LONG -> 0L,
      AttributeType.DOUBLE -> 0.0,
      AttributeType.TIMESTAMP -> Timestamp.valueOf("2020-03-05 00:00:00")
    )
    val desc = new IntervalJoinOpDesc("point", "range", 3L, true, true, TimeIntervalType.DAY)
    zero.foreach {
      case (attributeType, value) =>
        withExec(desc) { nullLeft =>
          assert(nullLeft.processTuple(newTuple("range", 1, value, attributeType), right).isEmpty)
          assert(
            nullLeft.processTuple(newTuple[Any]("point", 1, null, attributeType), left).isEmpty,
            s"a null $attributeType point joined"
          )
          // The null point stayed out of the cache, so a real one still joins.
          assert(nullLeft.processTuple(newTuple("point", 1, value, attributeType), left).size == 1)
        }

        withExec(desc) { nullRight =>
          assert(
            nullRight.processTuple(newTuple[Any]("range", 1, null, attributeType), right).isEmpty
          )
          assert(
            nullRight.processTuple(newTuple("point", 1, value, attributeType), left).isEmpty,
            s"a null $attributeType range joined"
          )
        }
    }
  }

  it should "reject a join key whose type does not support interval comparison" in {
    withExec(new IntervalJoinOpDesc("point", "range", 3L, true, true, TimeIntervalType.DAY)) {
      exec =>
        assert(
          exec.processTuple(newTuple[String]("range", 1, "a", AttributeType.STRING), right).isEmpty
        )
        val ex = intercept[org.apache.texera.amber.core.WorkflowRuntimeException] {
          exec.processTuple(newTuple[String]("point", 1, "a", AttributeType.STRING), left).toList
        }
        assert(ex.getMessage == "The data type can not support comparison: string")
    }
  }

}
