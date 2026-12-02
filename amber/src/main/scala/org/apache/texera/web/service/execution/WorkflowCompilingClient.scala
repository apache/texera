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

package org.apache.texera.web.service.execution

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.texera.amber.core.workflow.WorkflowSettings
import org.apache.texera.common.config.ApplicationConfig
import org.apache.texera.web.service.execution.WorkflowCompilingClient._

import java.net.URI
import scala.concurrent.duration.{DurationInt, FiniteDuration}

object WorkflowCompilingClient {

  /**
    * How long a compilation may take. It reads what the operators name, such as the files of scans
    * or the database of a SQL source, so it can take a while.
    */
  val Timeout: FiniteDuration = 60.seconds

  /** An execution that the Workflow Compiling Service is asked to make the physical plan of. */
  final case class PlanRequest(
      workflowId: Long,
      executionId: Long,
      warehouse: Option[String],
      settings: WorkflowSettings,
      logicalPlan: JsonNode
  )

  /**
    * An operator that was changed while the execution is paused.
    *
    * @param logicalPlan the workflow with the change
    */
  final case class UpdateRequest(
      workflowId: Long,
      executionId: Long,
      operatorId: String,
      logicalPlan: JsonNode
  )
}

/**
  * The Workflow Compiling Service, as the Dashboard Service asks it for physical plans. It resolves
  * what a workflow names, such as files, as the user of the given token may read it.
  */
trait WorkflowCompilingClient {

  /**
    * @param authorization the `Authorization` header of the user who executes the workflow
    * @return the plan, as the text `PhysicalPlanCodec` writes
    * @throws ServiceClient.Refused    if the workflow has errors, or the service has a problem
    * @throws ServiceClient.Unanswered if the service cannot be reached, or takes too long
    */
  def planFor(request: PlanRequest, authorization: String): String

  /**
    * @param authorization the `Authorization` header of the user who changed the operator
    * @return what the operator executes from then on, as the text of an `OperatorUpdate`
    * @throws ServiceClient.Refused    if the operator cannot be changed like this (400), or the service
    *                                  has a problem
    * @throws ServiceClient.Unanswered if the service cannot be reached, or takes too long
    */
  def updateFor(request: UpdateRequest, authorization: String): String
}

/** @param endpoint where the service is, e.g. `http://localhost:9090` */
class HttpWorkflowCompilingClient(
    endpoint: URI = URI.create(ApplicationConfig.workflowCompilingServiceEndpoint)
) extends WorkflowCompilingClient {

  private val mapper = new ObjectMapper()
  private val service = new ServiceClient("The Workflow Compiling Service")

  override def planFor(request: PlanRequest, authorization: String): String = {
    val body = mapper.createObjectNode()
    body.put("workflowId", request.workflowId)
    body.put("executionId", request.executionId)
    request.warehouse.foreach(body.put("warehouse", _))
    body
      .putObject("settings")
      .put("dataTransferBatchSize", request.settings.dataTransferBatchSize)
      .put("executionMode", request.settings.executionMode.name())
    body.set[JsonNode]("logicalPlan", request.logicalPlan)
    textOf("plan", ask("/api/compile/run", body, authorization))
  }

  override def updateFor(request: UpdateRequest, authorization: String): String = {
    val body = mapper.createObjectNode()
    body.put("workflowId", request.workflowId)
    body.put("executionId", request.executionId)
    body.put("operatorId", request.operatorId)
    body.set[JsonNode]("logicalPlan", request.logicalPlan)
    textOf("update", ask("/api/compile/update", body, authorization))
  }

  private def ask(path: String, body: JsonNode, authorization: String): JsonNode =
    service.post(
      endpoint.resolve(path),
      body,
      Map("Authorization" -> authorization),
      Timeout
    )

  private def textOf(field: String, answer: JsonNode): String =
    Option(answer.get(field)).filter(_.isTextual).map(_.asText()).getOrElse {
      throw new IllegalStateException(
        s"The Workflow Compiling Service answered without a $field."
      )
    }
}
