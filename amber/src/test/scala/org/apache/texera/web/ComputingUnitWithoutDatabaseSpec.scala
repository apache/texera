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

import org.apache.texera.amber.core.storage.VFSResourceType.{
  CONSOLE_MESSAGES,
  RESULT,
  RUNTIME_STATISTICS
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode.SET_SNAPSHOT
import org.apache.texera.amber.operator.udf.java.JavaUDFOpDesc
import org.apache.texera.web.model.websocket.request.{
  ResultPaginationRequest,
  WorkflowKillRequest,
  WorkflowPauseRequest,
  WorkflowResumeRequest
}
import org.apache.texera.web.service.{EndExecutionsOnStop, WorkflowService}
import org.scalatest.flatspec.AnyFlatSpec

import scala.jdk.CollectionConverters._

/**
  * Executes workflows on a computing unit, from the request of the Dashboard Service, over what the user
  * and the agent see of the execution, to what it leaves in its namespace.
  */
class ComputingUnitWithoutDatabaseSpec extends AnyFlatSpec with ComputingUnitFixture {

  "A computing unit without a database" should "execute a workflow, show its results, and record all of it" in
    inWorkspace(983251) { workspace =>
      val execution = workspace.execute(9832511, List(linesSource(7)))

      val answer = execution.awaitAsAgent()
      answer.path("success").asBoolean() shouldBe true
      answer.path("state").asText() shouldBe "Completed"
      answer.path("operators").path("source").path("totalRowCount").asInt() shouldBe 7
      workspace.statesOf(execution) shouldBe List("Initializing", "Running", "Completed")

      workspace.send(ResultPaginationRequest("page", "source", pageIndex = 2, pageSize = 5))
      val List(page) = workspace.receivedOf("PaginatedResultEvent"): @unchecked
      page.path("table").elements().asScala.map(_.path("line").asText()).toList shouldBe
        List("line 6", "line 7")
      page.path("totalTuples").asInt() shouldBe 7

      // The end is recorded before the agent is answered, and all else before the end.
      execution.loggedStatuses shouldBe List("READY", "RUNNING", "COMPLETED")
      val tables = execution.tables.groupBy(_.kind)
      tables.keySet shouldBe Set(RESULT, RUNTIME_STATISTICS)
      tables(RESULT).map(table => (table.rowCount, table.outputMode)) shouldBe
        List((7, Some(SET_SNAPSHOT)))
      tables(RUNTIME_STATISTICS).map(_.rowCount).sum should be > 0L
    }

  it should "pause, resume and kill an execution" in
    inWorkspace(983252) { workspace =>
      val execution =
        workspace.execute(9832521, List(linesSource(120), sleep(1)), linkTo(sleep(1)))
      def state: String = workspace.statesOf(execution).last

      eventually(state shouldBe "Running")
      workspace.send(WorkflowPauseRequest())
      eventually(state shouldBe "Paused")
      workspace.send(WorkflowResumeRequest())
      eventually(state shouldBe "Running")
      workspace.send(WorkflowKillRequest())
      state shouldBe "Killed"

      execution.awaitAsAgent().path("state").asText() shouldBe "Killed"
      execution.loggedStatuses shouldBe List("READY", "RUNNING", "PAUSED", "RUNNING", "KILLED")
    }

  it should "put an execution in the place of the one before" in
    inWorkspace(983253) { workspace =>
      val first = workspace.execute(9832531, List(linesSource(120), sleep(1)), linkTo(sleep(1)))
      eventually(workspace.statesOf(first).last shouldBe "Running")
      val second = workspace.execute(9832532, List(linesSource(2)))

      second.awaitAsAgent().path("state").asText() shouldBe "Completed"
      second.loggedStatuses.last shouldBe "COMPLETED"
      workspace.send(ResultPaginationRequest("page", "source", pageIndex = 1, pageSize = 5))
      workspace.receivedOf("PaginatedResultEvent").map(_.path("totalTuples").asInt()) shouldBe List(
        2
      )

      // Nobody can use the first one any more. What it left is for the Dashboard Service to delete.
      eventually(first.loggedStatuses.last shouldBe "KILLED")
      first.tables should not be empty
    }

  it should "fail an execution whose operator cannot be set up" in
    inWorkspace(983254) { workspace =>
      val broken = new JavaUDFOpDesc()
      broken.setOperatorId("broken")
      broken.code = "public class JavaUDFOpExec { this is not Java }"
      val execution = workspace.execute(9832541, List(linesSource(3), broken), linkTo(broken))

      val answer = execution.awaitAsAgent()
      answer.path("state").asText() shouldBe "Failed"
      answer.path("errors").get(0).asText() should include("Error at line")
      workspace.statesOf(execution).last shouldBe "Failed"
      execution.loggedStatuses.last shouldBe "FAILED"
    }

  it should "record the end of an execution when it is stopped itself" in
    inWorkspace(983256) { workspace =>
      val execution =
        workspace.execute(9832561, List(linesSource(120), sleep(1)), linkTo(sleep(1)))
      eventually(workspace.statesOf(execution).last shouldBe "Running")

      new EndExecutionsOnStop(() => WorkflowService.findExecution(execution.identity, cuid))
        .lifeCycleStopping(null)

      execution.loggedStatuses.last shouldBe "FAILED"
      workspace.statesOf(execution).last shouldBe "Failed"
      workspace.receivedOf("WorkflowErrorEvent").last.toString should include(
        "The computing unit was stopped."
      )
    }

  it should "keep what an operator says about a row that it cannot process" in
    inWorkspace(983255) { workspace =>
      val execution =
        workspace.execute(9832551, List(linesSource(3), sleep(-1)), linkTo(sleep(-1)))

      // The agent does not wait for what the user does about the error.
      val answer = execution.awaitAsAgent()
      answer.path("state").asText() shouldBe "Failed"
      val List(message) = answer
        .path("operators")
        .path("sleep")
        .path("consoleLogs")
        .elements()
        .asScala
        .toList: @unchecked
      message.path("title").asText() should include("timeout value is negative")
      execution.loggedStatuses.last shouldBe "KILLED"
      execution.tables.filter(_.kind == CONSOLE_MESSAGES).map(_.owner) shouldBe List("sleep")
    }
}
