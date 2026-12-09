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

import java.io.IOException
import java.net.URI
import java.net.http.{HttpClient, HttpConnectTimeoutException, HttpRequest, HttpResponse}
import java.net.http.HttpTimeoutException
import java.nio.charset.StandardCharsets
import java.time.Duration
import javax.ws.rs.WebApplicationException
import javax.ws.rs.core.Response.Status
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Try

object ServiceClient {

  /** How long to wait for a connection: a service in the same deployment answers at once. */
  private val ConnectTimeout: FiniteDuration = 5.seconds

  /**
    * The service answered with an error.
    *
    * @param answer the JSON it answered; missing when it answered none
    */
  final class Refused(val status: Int, message: String, val answer: JsonNode)
      extends RuntimeException(message)

  /**
    * The service did not answer.
    *
    * @param timedOut whether it was reached, but did not answer in time; it may still have done what
    *                 it was asked for
    */
  final class Unanswered(val timedOut: Boolean, message: String, cause: Throwable)
      extends RuntimeException(message, cause)

  /** What the user is answered when another service did not do what it was asked for. */
  def answerTo(failure: Throwable): WebApplicationException =
    failure match {
      case answer: WebApplicationException => answer
      case refused: Refused                =>
        // A conflict, such as with another execution, is not a failure of the service.
        val status =
          if (refused.status == Status.CONFLICT.getStatusCode) Status.CONFLICT
          else Status.BAD_GATEWAY
        new WebApplicationException(refused.getMessage, refused, status)
      case late: Unanswered if late.timedOut =>
        new WebApplicationException(late.getMessage, late, Status.GATEWAY_TIMEOUT)
      case unreachable: Unanswered =>
        new WebApplicationException(
          unreachable.getMessage,
          unreachable,
          Status.SERVICE_UNAVAILABLE
        )
      case other =>
        new WebApplicationException(
          Option(other.getMessage).getOrElse(other.toString),
          other,
          Status.INTERNAL_SERVER_ERROR
        )
    }
}

/**
  * Asks another Texera service for something, with a POST of JSON. A request and its answer can
  * hold a physical plan, so neither is logged or put into an error.
  *
  * @param service what errors call the service, e.g. "The Workflow Compiling Service"
  */
class ServiceClient(service: String) {
  import ServiceClient._

  private val mapper = new ObjectMapper()
  private val http = HttpClient
    .newBuilder()
    .version(HttpClient.Version.HTTP_1_1)
    .connectTimeout(Duration.ofMillis(ConnectTimeout.toMillis))
    .build()

  /**
    * @return the JSON the service answers; missing when it answers none
    * @throws Refused    if the service answers with an error, with the message of its answer
    * @throws Unanswered if it cannot be reached, or does not answer within `timeout`
    */
  def post(
      uri: URI,
      body: JsonNode,
      headers: Map[String, String],
      timeout: FiniteDuration
  ): JsonNode = {
    val request = HttpRequest
      .newBuilder(uri)
      .timeout(Duration.ofMillis(timeout.toMillis))
      .header("Content-Type", "application/json")
      .header("Accept", "application/json")
    headers.foreach { case (name, value) => request.header(name, value) }
    request.POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)))

    val response =
      try http.send(
        request.build(),
        HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
      )
      catch {
        case failure: HttpConnectTimeoutException => throw unreachable(failure)
        case late: HttpTimeoutException =>
          throw new Unanswered(timedOut = true, s"$service did not answer within $timeout.", late)
        case failure: IOException => throw unreachable(failure)
      }
    val answer = Try(mapper.readTree(response.body())).getOrElse(mapper.missingNode())
    if (response.statusCode() / 100 == 2) answer
    else {
      val message = answer.path("message").asText("")
      throw new Refused(
        response.statusCode(),
        if (message.isBlank) s"$service answered ${response.statusCode()}." else message,
        answer
      )
    }
  }

  private def unreachable(cause: Throwable): Unanswered =
    new Unanswered(timedOut = false, s"$service could not be reached.", cause)
}
