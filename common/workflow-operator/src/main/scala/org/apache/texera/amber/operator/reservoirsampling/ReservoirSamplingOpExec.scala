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

package org.apache.texera.amber.operator.reservoirsampling

import org.apache.texera.amber.core.executor.OperatorExecutor
import org.apache.texera.amber.core.tuple.{Tuple, TupleLike}
import org.apache.texera.amber.operator.util.OperatorDescriptorUtils.equallyPartitionGoal
import org.apache.texera.amber.util.JSONUtils.objectMapper

import scala.util.Random

class ReservoirSamplingOpExec(descString: String, idx: Int, workerCount: Int)
    extends OperatorExecutor {
  private val desc: ReservoirSamplingOpDesc =
    objectMapper.readValue(descString, classOf[ReservoirSamplingOpDesc])
  private val count: Int = equallyPartitionGoal(desc.k, workerCount)(idx)
  private var n: Int = _
  private var reservoir: Array[Tuple] = _
  private val rand: Random = new Random(workerCount)

  override def open(): Unit = {
    n = 0
    reservoir = Array.ofDim(count)
  }

  override def close(): Unit = {
    reservoir = null
  }

  override def processTuple(tuple: Tuple, port: Int): Iterator[TupleLike] = {
<<<<<<< HEAD

=======
    // Checked at each pass's first tuple rather than in open(): inside a loop block `k` is
    // written in after open(). It comes before the reservoir is sized, because a negative k
    // gives a negative share.
    if (n == 0)
      require(desc.k >= 1, s"Reservoir Sampling needs a sample size of at least 1, got ${desc.k}")
    if (reservoir == null) reservoir = Array.ofDim(count)
>>>>>>> 6ab62f868 (fix(workflow-operator): fair reservoir draw; k = 1 finishes (#9505))
    if (n < count) {
      reservoir(n) = tuple
    } else {
      // Algorithm R: draw over the n + 1 tuples seen so far, this one included. A worker whose
      // share of k is 0 never draws below it, so it keeps nothing.
      val i = rand.nextInt(n + 1)
      if (i < count) {
        reservoir(i) = tuple
      }
    }
    n += 1
    Iterator()
  }

  // Only the first n slots are filled when the input is smaller than the reservoir;
<<<<<<< HEAD
  // take(n) keeps the trailing unfilled (null) slots from being emitted.
  override def onFinish(port: Int): Iterator[TupleLike] = reservoir.iterator.take(n)
=======
  // take(n) keeps the trailing unfilled (null) slots from being emitted. With no input
  // there is no reservoir to read, so nothing is sized from a negative share.
  override def onFinish(port: Int): Iterator[TupleLike] =
    if (reservoir == null) Iterator.empty else reservoir.iterator.take(n)
>>>>>>> 6ab62f868 (fix(workflow-operator): fair reservoir draw; k = 1 finishes (#9505))

}
