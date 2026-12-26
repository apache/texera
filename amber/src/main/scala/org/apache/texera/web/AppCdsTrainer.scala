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

package org.apache.texera.web

import com.twitter.util.{Await, Duration, Promise, Return, Throw}
import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{WorkflowContext, WorkflowSettings}
import org.apache.texera.amber.engine.architecture.coordinator.{
  CoordinatorConfig,
  ExecutionStateUpdate,
  FatalError,
  Workflow
}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.EmptyRequest
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.COMPLETED
import org.apache.texera.amber.engine.common.AmberRuntime
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.compiler.model.LogicalPlanPojo
import org.apache.texera.common.compiler.{CompilationErrorHandling, WorkflowCompiler}

import java.nio.file.Files

/**
  * Runs one small workflow in this JVM and exits, so that a JVM started with
  * `-XX:DumpLoadedClassList` records the classes a computing unit's first run loads,
  * for an AppCDS archive. Needs only the storage a computing unit uses, not the
  * database or the web server.
  */
object AppCdsTrainer extends LazyLogging {

  private val PlanResource = "/app-cds-training-workflow.json"

  def main(args: Array[String]): Unit = {
    val exitCode =
      try {
        run()
        0
      } catch {
        case e: Throwable =>
          logger.error("AppCDS training run failed", e)
          1
      }
    // The actor system keeps the JVM alive; exit so the archive is written.
    System.exit(exitCode)
  }

  private def run(): Unit = {
    val csv = Files.createTempFile("app-cds-training", ".csv")
    Files.writeString(
      csv,
      ("category,value" +: (1 to 20).map(i => s"c${i % 4},$i")).mkString("\n")
    )
    val plan = objectMapper.readValue(
      getClass.getResourceAsStream(PlanResource),
      classOf[LogicalPlanPojo]
    )
    val id = System.currentTimeMillis()
    val context = new WorkflowContext(
      workflowId = WorkflowIdentity(id),
      executionId = ExecutionIdentity(id),
      workflowSettings = WorkflowSettings()
    )
    val compilationResult = new WorkflowCompiler(context, _ => csv.toUri)
      .compile(plan, CompilationErrorHandling.Strict)
    val workflow = Workflow.fromCompilationResult(context, compilationResult)

    AmberRuntime.startActorMaster(clusterMode = false)
    val completed = Promise[Unit]()
    val client = new AmberClient(
      AmberRuntime.actorSystem,
      workflow.context,
      workflow.physicalPlan,
      CoordinatorConfig.default,
      e => completed.updateIfEmpty(Throw(e))
    )
    client.registerCallback[FatalError](evt => completed.updateIfEmpty(Throw(evt.e)))
    client.registerCallback[ExecutionStateUpdate](evt =>
      if (evt.state == COMPLETED) completed.updateIfEmpty(Return(()))
    )
    try {
      // Bounded, so a workflow that fails to start ends the Job instead of hanging it.
      Await.result(
        client.coordinatorInterface.startWorkflow(EmptyRequest(), ()),
        Duration.fromMinutes(5)
      )
      Await.result(completed, Duration.fromMinutes(5))
      logger.info("AppCDS training run completed")
    } finally {
      client.shutdown()
      Files.deleteIfExists(csv)
    }
  }
}
