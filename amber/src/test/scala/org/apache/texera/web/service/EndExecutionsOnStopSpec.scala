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

package org.apache.texera.web.service

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{ExecutionPlan, PhysicalPlan, WorkflowContext}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.common.ExecutionRecorder
import org.apache.texera.web.storage.ExecutionStateStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable
import scala.concurrent.duration.{DurationInt, FiniteDuration}

class EndExecutionsOnStopSpec extends AnyFlatSpec with Matchers {

  /** Takes `needed` to record the end, and notes how long it was given. */
  private class SlowRecorder(needed: FiniteDuration = 0.seconds) extends ExecutionRecorder {
    val statuses: mutable.Buffer[WorkflowAggregatedState] = mutable.Buffer()
    val given: mutable.Buffer[FiniteDuration] = mutable.Buffer()
    override def recordStatus(status: WorkflowAggregatedState): Unit = statuses += status
    override def beforeEnd(commit: () => Unit): Unit = ()
    override def awaitEnd(timeout: FiniteDuration): Boolean = {
      given += timeout
      Thread.sleep(needed.toMillis)
      true
    }
  }

  private def executionIn(
      status: WorkflowAggregatedState,
      recorder: ExecutionRecorder
  ): WorkflowExecutionService = {
    val stateStore = new ExecutionStateStore(recorder)
    stateStore.transitionTo(status)
    new WorkflowExecutionService(
      ExecutionPlan(
        new WorkflowContext(WorkflowIdentity(1), ExecutionIdentity(1)),
        PhysicalPlan(Set.empty, Set.empty)
      ),
      startedBy = 1,
      null,
      stateStore,
      cause => {
        stateStore.transitionTo(FAILED)
        cause.getMessage shouldBe "The computing unit was stopped."
      }
    )
  }

  "A computing unit that is stopped" should "end the executions that have not ended" in {
    val recorders = Seq.fill(3)(new SlowRecorder)
    val executions =
      Seq(RUNNING, PAUSED, COMPLETED).zip(recorders).map((executionIn _).tupled)

    new EndExecutionsOnStop(() => executions).lifeCycleStopping(null)

    recorders.map(_.statuses.toList) shouldBe
      Seq(List(RUNNING, FAILED), List(PAUSED, FAILED), List(COMPLETED))
  }

  it should "wait until that is recorded, for all of them together at most the timeout" in {
    val recorders = Seq(new SlowRecorder(needed = 300.millis), new SlowRecorder)
    val executions = recorders.map(executionIn(RUNNING, _))

    new EndExecutionsOnStop(() => executions, timeout = 1.second).lifeCycleStopping(null)

    val Seq(Seq(first), Seq(second)) = recorders.map(_.given.toSeq): @unchecked
    first should be <= 1.second
    second should be <= 700.millis
  }
}
