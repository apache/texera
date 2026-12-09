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

package org.apache.texera.amber.engine.architecture.worker.promisehandlers

import com.twitter.util.{Await, Duration, Future}
import org.apache.pekko.actor.{ActorSystem, Props}
import org.apache.pekko.testkit.{TestActorRef, TestKit}
import org.apache.texera.amber.clustering.SingleNodeListener
import org.apache.texera.amber.core.virtualidentity.{
  ActorVirtualIdentity,
  ChannelIdentity,
  EmbeddedControlMessageIdentity
}
import org.apache.texera.amber.engine.architecture.RpcHandlerFixture
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.EmptyRequest
import org.apache.texera.amber.engine.architecture.rpc.workerservice.WorkerServiceGrpc.METHOD_QUERY_STATISTICS
import org.apache.texera.amber.engine.architecture.scheduling.config.WorkerConfig
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.WorkerReplayInitialization
import org.apache.texera.amber.engine.architecture.worker.{
  DataProcessorRPCHandlerInitializer,
  WorkflowWorker
}
import org.apache.texera.amber.engine.common.AmberRuntime
import org.apache.texera.amber.engine.common.ambermessage.WorkflowFIFOMessage
import org.apache.texera.amber.engine.common.rpc.AsyncRPCClient.ControlInvocation
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpecLike

abstract class CheckpointHandlerSpecSupport(
    actorSystemName: String,
    workerName: String,
    checkpointName: String,
    timeoutSeconds: Int
) extends TestKit(ActorSystem(actorSystemName, AmberRuntime.pekkoConfig))
    with AnyFlatSpecLike
    with BeforeAndAfterAll
    with RpcHandlerFixture.Worker {

  protected val workerId: ActorVirtualIdentity = ActorVirtualIdentity(workerName)
  protected val checkpointId: EmbeddedControlMessageIdentity =
    EmbeddedControlMessageIdentity(checkpointName)
  private val awaitTimeout = Duration.fromSeconds(timeoutSeconds)

  override def beforeAll(): Unit = {
    // WorkflowActor's actor service resolves node addresses through /user/cluster-info.
    system.actorOf(Props[SingleNodeListener](), "cluster-info")
  }

  override def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  protected def await[T](future: Future[T]): T = Await.result(future, awaitTimeout)

  /**
    * A live worker and a handler on the worker's own DP, so the main-thread hand-off is delivered
    * as in production (`logManager.sendCommitted` -> `self !` -> `handleTriggerClosure`).
    */
  protected def liveHandler(): (WorkflowWorker, DataProcessorRPCHandlerInitializer) = {
    val worker = TestActorRef(
      new WorkflowWorker(WorkerConfig(workerId), WorkerReplayInitialization())
    ).underlyingActor
    // The DP thread would otherwise race the assertions on the worker's queue and recorded inputs.
    worker.dpThread.stop()
    (worker, new DataProcessorRPCHandlerInitializer(worker.dp))
  }

  protected def queryStatisticsMessage(seq: Long): WorkflowFIFOMessage =
    WorkflowFIFOMessage(
      ChannelIdentity(COORDINATOR, workerId, isControl = true),
      seq,
      ControlInvocation(METHOD_QUERY_STATISTICS, EmptyRequest(), rpcContext, seq)
    )
}
