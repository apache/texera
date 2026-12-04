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
import org.apache.texera.common.config.ComputingUnitConfig
import org.apache.texera.dao.jooq.generated.enums.WorkflowComputingUnitTypeEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.WorkflowComputingUnit
import org.apache.texera.web.model.http.request.execution.{
  StartExecutionRequest,
  UpdateExecutionRequest
}

import java.net.URI
import javax.ws.rs.core.Response.Status
import scala.concurrent.duration.{DurationInt, FiniteDuration}

object ComputingUnitClient {

  /**
    * How long a unit may take to answer. It answers a start once it has deleted the results of the
    * execution before, and has set the engine up. Together with the compilation and a slow mount,
    * this is less than the 180 seconds that the gateways wait for a new execution.
    */
  val Timeout: FiniteDuration = 50.seconds

  /**
    * How a computing unit is shown that a request comes from the Dashboard Service: with the token
    * of the user, as if the user had asked the unit. What to show instead is an open question of
    * #5012, for example a key that the unit gets when it is created, or a token for services
    * (#9486). This is the one place to change on this side.
    */
  def credential(authorization: String): Map[String, String] = Map("Authorization" -> authorization)
}

/** The computing units, as the Dashboard Service asks them to execute a plan. */
trait ComputingUnitClient {

  /**
    * Starts an execution on `unit`, which starts each execution only once.
    *
    * @param authorization the `Authorization` header of the user who executes the workflow
    * @throws ServiceClient.Refused    if the unit cannot start the execution, with why
    * @throws ServiceClient.Unanswered if the unit cannot be reached, or takes too long
    */
  def start(
      unit: WorkflowComputingUnit,
      request: StartExecutionRequest,
      authorization: String
  ): Unit

  /**
    * Changes an operator of a paused execution on `unit`, for when the execution is resumed.
    *
    * @param authorization the `Authorization` header of the user who changed the operator
    * @throws ServiceClient.Refused    if the operator cannot be changed now (409), with why, or the unit
    *                                  has a problem
    * @throws ServiceClient.Unanswered if the unit cannot be reached, or takes too long
    */
  def update(
      unit: WorkflowComputingUnit,
      request: UpdateExecutionRequest,
      authorization: String
  ): Unit
}

/**
  * @param localEndpoint where the local computing unit is: all units of type "local" are this one
  *                      process, so the address their users gave them is not used
  */
class HttpComputingUnitClient(
    localEndpoint: URI = URI.create(ComputingUnitConfig.localComputingUnitEndpoint)
) extends ComputingUnitClient {
  import ComputingUnitClient._

  private val mapper = new ObjectMapper()
  private val service = new ServiceClient("The computing unit")

  override def start(
      unit: WorkflowComputingUnit,
      request: StartExecutionRequest,
      authorization: String
  ): Unit = {
    val body = mapper.createObjectNode()
    body.put("plan", request.plan)
    body.put("computingUnitId", request.computingUnitId)
    request.catalogToken.foreach(body.put("catalogToken", _))
    request.emailLinkBase.foreach(body.put("emailLinkBase", _))
    ask(unit, "/api/execution/start", body, authorization)
  }

  override def update(
      unit: WorkflowComputingUnit,
      request: UpdateExecutionRequest,
      authorization: String
  ): Unit = {
    val body = mapper.createObjectNode()
    body.put("update", request.update)
    body.put("computingUnitId", request.computingUnitId)
    ask(unit, "/api/execution/update", body, authorization)
  }

  private def ask(
      unit: WorkflowComputingUnit,
      path: String,
      body: JsonNode,
      authorization: String
  ): Unit =
    try service.post(endpointOf(unit).resolve(path), body, credential(authorization), Timeout)
    catch {
      // On Kubernetes, a unit outlives an upgrade of the services.
      case unknown: ServiceClient.Refused if unknown.status == Status.NOT_FOUND.getStatusCode =>
        throw new ServiceClient.Refused(
          unknown.status,
          "The computing unit is of an earlier version, which cannot do this. Please create a new one.",
          unknown.answer
        )
    }

  /**
    * Where `unit` is. For a unit on Kubernetes, the computing unit manager recorded it as host and
    * port when it created the unit.
    */
  private[execution] def endpointOf(unit: WorkflowComputingUnit): URI =
    if (unit.getType == WorkflowComputingUnitTypeEnum.local) localEndpoint
    else {
      val recorded = Option(unit.getUri).map(_.trim).filter(_.nonEmpty).getOrElse {
        throw new ServiceClient.Unanswered(
          timedOut = false,
          "The computing unit has no address yet.",
          null
        )
      }
      URI.create(if (recorded.contains("://")) recorded else s"http://$recorded")
    }
}
