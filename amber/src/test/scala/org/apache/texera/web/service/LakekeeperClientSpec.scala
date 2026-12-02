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

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.texera.auth.CatalogToken
import org.apache.texera.web.service.LakekeeperClient.PurgeWaitPolicy
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.collection.mutable

/**
  * Exercises [[LakekeeperClient]] end-to-end against an in-process HTTP stub standing in
  * for Lakekeeper (same approach as AsterixDBConnUtilSpec). No network dependency; the
  * stub binds port 0 to pick a free ephemeral port.
  */
class LakekeeperClientSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with BeforeAndAfterEach {

  private val mapper = new ObjectMapper()
  private val lakekeeperWarehouseId = UUID.randomUUID()

  // Every request in arrival order, as "METHOD path?query" plus the body for POSTs.
  private val requests = mutable.Buffer[String]()
  // The header that says who is calling, of every request.
  private val callers = mutable.Buffer[Option[String]]()
  @volatile private var lastCreateBody: String = ""

  private val server: HttpServer = HttpServer.create(new InetSocketAddress(0), 0)

  private def record(exchange: HttpExchange): String = {
    val query = Option(exchange.getRequestURI.getQuery).map("?" + _).getOrElse("")
    val line = s"${exchange.getRequestMethod} ${exchange.getRequestURI.getPath}$query"
    requests.synchronized {
      requests += line
      callers += Option(exchange.getRequestHeaders.getFirst("Authorization"))
    }
    line
  }

  // How many warehouse deletes have reached the stub for this id, including the one
  // being served: `record` logs every request before the handler dispatches on it.
  private def deleteAttempts(id: UUID): Int =
    requests.synchronized { requests.count(_ == s"DELETE /management/v1/warehouse/$id") }

  private def respond(exchange: HttpExchange, status: Int, body: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.add("Content-Type", "application/json")
    exchange.sendResponseHeaders(status, bytes.length)
    exchange.getResponseBody.write(bytes)
    exchange.close()
  }

  // Lakekeeper purges dropped tables asynchronously (queue `tabular_purge`), and
  // answers a warehouse delete with 409 WarehouseHasUnfinishedTasks while any
  // purge task is pending (#7742). These stub warehouses model that queue:
  // `racing` drains after two attempts, `alwaysBusy` never drains, and
  // `otherConflict` 409s for an unrelated reason (which must NOT be retried).
  private val racingWarehouseId = UUID.randomUUID()
  private val alwaysBusyWarehouseId = UUID.randomUUID()
  private val otherConflictWarehouseId = UUID.randomUUID()
  private val malformedConflictWarehouseId = UUID.randomUUID()
  private val unfinishedTasksBody =
    """{"error":{"message":"Warehouse has unfinished tasks. Cannot delete warehouse until all tasks are finished.","type":"WarehouseHasUnfinishedTasks","code":409}}"""

  server.createContext(
    "/management/v1/warehouse",
    (exchange: HttpExchange) => {
      record(exchange)
      (exchange.getRequestMethod, exchange.getRequestURI.getPath) match {
        case ("POST", _) =>
          lastCreateBody =
            new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
          respond(exchange, 201, s"""{"warehouse-id": "$lakekeeperWarehouseId"}""")
        case ("DELETE", path) if path.endsWith(racingWarehouseId.toString) =>
          if (deleteAttempts(racingWarehouseId) <= 2) respond(exchange, 409, unfinishedTasksBody)
          else respond(exchange, 204, "")
        case ("DELETE", path) if path.endsWith(alwaysBusyWarehouseId.toString) =>
          respond(exchange, 409, unfinishedTasksBody)
        case ("DELETE", path) if path.endsWith(malformedConflictWarehouseId.toString) =>
          // A 409 whose body isn't the JSON envelope the type check reads.
          respond(exchange, 409, "<html>gateway conflict</html>")
        case ("DELETE", path) if path.endsWith(otherConflictWarehouseId.toString) =>
          respond(
            exchange,
            409,
            """{"error":{"message":"warehouse is in use","type":"Conflict","code":409}}"""
          )
        case _ =>
          respond(exchange, 200, "{}")
      }
    }
  )
  server.createContext(
    s"/catalog/v1/$lakekeeperWarehouseId/namespaces",
    (exchange: HttpExchange) => {
      val line = record(exchange)
      val query = Option(exchange.getRequestURI.getQuery).getOrElse("")
      (exchange.getRequestMethod, exchange.getRequestURI.getPath) match {
        case ("GET", path) if path.endsWith("/namespaces") =>
          respond(exchange, 200, """{"namespaces": [["operator-port-result"]]}""")
        // The tables listing is served in TWO pages so the client's next-page-token
        // loop is pinned: missing the second page would leave the warehouse non-empty.
        case ("GET", path) if path.endsWith("/tables") && !query.contains("pageToken") =>
          respond(
            exchange,
            200,
            """{"identifiers": [{"namespace": ["operator-port-result"], "name": "wid_1_eid_2_result"}],
               |"next-page-token": "page-2"}""".stripMargin
          )
        case ("GET", path) if path.endsWith("/tables") =>
          respond(
            exchange,
            200,
            """{"identifiers": [{"namespace": ["operator-port-result"], "name": "wid_1_eid_3_result"}]}"""
          )
        case ("DELETE", _) =>
          respond(exchange, 204, "")
        case _ =>
          respond(exchange, 500, s"""{"error": "unexpected $line"}""")
      }
    }
  )
  private val erroringWarehouseId = UUID.randomUUID()
  server.createContext(
    s"/catalog/v1/$erroringWarehouseId/namespaces",
    (exchange: HttpExchange) => {
      record(exchange)
      respond(exchange, 500, """{"error": "internal"}""")
    }
  )

  // Users and what they may do. A grant that is there already is refused as a whole.
  private val namespaceId = UUID.randomUUID()
  private val grantedNamespaceId = UUID.randomUUID()
  private val refusingNamespaceId = UUID.randomUUID()
  private val bodies = mutable.Buffer[JsonNode]()
  private def recordBody(exchange: HttpExchange): Unit = {
    val body = exchange.getRequestBody.readAllBytes()
    if (body.nonEmpty) requests.synchronized { bodies += mapper.readTree(body) }
  }
  private def error(kind: String, code: Int): String =
    s"""{"error": {"message": "no", "type": "$kind", "code": $code}}"""
  server.createContext(
    "/management/v1/user",
    (exchange: HttpExchange) => {
      recordBody(exchange)
      record(exchange) match {
        case "DELETE /management/v1/user/oidc~unknown" =>
          respond(exchange, 404, error("UserNotFound", 404))
        case "DELETE /management/v1/user/oidc~stuck" =>
          respond(exchange, 500, error("Internal", 500))
        case line if line.startsWith("DELETE") => respond(exchange, 204, "")
        case _                                 => respond(exchange, 201, "{}")
      }
    }
  )
  server.createContext(
    "/management/v1/permissions/namespace",
    (exchange: HttpExchange) => {
      recordBody(exchange)
      val line = record(exchange)
      if (line.contains(refusingNamespaceId.toString))
        respond(exchange, 403, error("ActionForbidden", 403))
      else if (line.endsWith(s"$grantedNamespaceId/assignments"))
        respond(exchange, 409, error("TupleAlreadyExistsError", 409))
      else respond(exchange, 200, "")
    }
  )
  server.start()

  private val stubCatalogUri = s"http://localhost:${server.getAddress.getPort}/catalog"

  private val client = new LakekeeperClient(stubCatalogUri)

  // Zero retry delay keeps the spec free of real sleeps (deterministic); 4
  // attempts keeps the exhaustion case cheap to assert.
  private val retryClient = new LakekeeperClient(
    stubCatalogUri,
    PurgeWaitPolicy(maxAttempts = 4, initialDelayMillis = 0)
  )

  override protected def beforeEach(): Unit = {
    requests.synchronized {
      requests.clear()
      callers.clear()
      bodies.clear()
    }
    lastCreateBody = ""
  }

  override protected def afterAll(): Unit = server.stop(0)

  "createWarehouse" should "post the Local storage profile and return the assigned id" in {
    client.createWarehouse("user-7-mybucket") shouldBe lakekeeperWarehouseId

    val payload = mapper.readTree(lastCreateBody)
    payload.get("warehouse-name").asText() shouldBe "user-7-mybucket"
    val profile = payload.get("storage-profile")
    profile.get("type").asText() shouldBe "s3"
    profile.get("sts-enabled").asBoolean() shouldBe false
    profile.get("path-style-access").asBoolean() shouldBe true
    // Each warehouse owns its own key prefix inside the shared bucket.
    profile.get("key-prefix").asText() shouldBe "user-7-mybucket"
    payload.get("storage-credential").get("credential-type").asText() shouldBe "access-key"
  }

  "deleteWarehouseEmptyFirst" should "purge every page of tables, then namespaces, then the warehouse" in {
    client.deleteWarehouseEmptyFirst(lakekeeperWarehouseId)

    val deletes = requests.synchronized { requests.filter(_.startsWith("DELETE")).toList }
    deletes shouldBe List(
      s"DELETE /catalog/v1/$lakekeeperWarehouseId/namespaces/operator-port-result/tables/wid_1_eid_2_result?purgeRequested=true",
      s"DELETE /catalog/v1/$lakekeeperWarehouseId/namespaces/operator-port-result/tables/wid_1_eid_3_result?purgeRequested=true",
      s"DELETE /catalog/v1/$lakekeeperWarehouseId/namespaces/operator-port-result",
      s"DELETE /management/v1/warehouse/$lakekeeperWarehouseId"
    )
  }

  it should "treat an already-gone warehouse as deleted (404s tolerated, idempotent)" in {
    val goneId = UUID.randomUUID()
    // No stub context matches this warehouse → every request 404s. A retry after a
    // partial failure must heal rather than wedge on \"not found\".
    noException should be thrownBy client.deleteWarehouseEmptyFirst(goneId)
  }

  it should "surface a Lakekeeper failure with its status and body" in {
    val error = intercept[RuntimeException] {
      client.deleteWarehouseEmptyFirst(erroringWarehouseId)
    }
    error.getMessage should include("Lakekeeper")
    error.getMessage should include("500")
  }

  it should "wait out 409 WarehouseHasUnfinishedTasks from the asynchronous purge (#7742)" in {
    // Lakekeeper purges dropped tables asynchronously; the stub answers the
    // warehouse delete with 409 WarehouseHasUnfinishedTasks twice before the
    // queue "drains" and it returns 204. The delete must ride that out.
    noException should be thrownBy retryClient.deleteWarehouseEmptyFirst(racingWarehouseId)
    deleteAttempts(racingWarehouseId) shouldBe 3
  }

  it should "give up once the purge-wait retries are exhausted" in {
    val error = intercept[RuntimeException] {
      retryClient.deleteWarehouseEmptyFirst(alwaysBusyWarehouseId)
    }
    error.getMessage should include("409")
    error.getMessage should include("WarehouseHasUnfinishedTasks")
    deleteAttempts(alwaysBusyWarehouseId) shouldBe 4
  }

  // Shared by the non-retryable-409 cases: the delete must fail on the first
  // attempt, with the status surfaced, rather than be waited out as transient.
  private def assertFailsWithoutRetry(id: UUID): Unit = {
    val error = intercept[RuntimeException] {
      retryClient.deleteWarehouseEmptyFirst(id)
    }
    error.getMessage should include("409")
    deleteAttempts(id) shouldBe 1
  }

  it should "fail immediately on a 409 whose body is not the expected JSON envelope" in {
    // The type check parses the body; a malformed one must read as "not the
    // purge conflict" and fail rather than be retried as if it were transient.
    assertFailsWithoutRetry(malformedConflictWarehouseId)
  }

  it should "fail immediately on a 409 that is not WarehouseHasUnfinishedTasks" in {
    assertFailsWithoutRetry(otherConflictWarehouseId)
  }

  "grantNamespace" should "let a user create and read tables there, and nothing it could pass on" in {
    client.grantNamespace("execution-42", namespaceId)

    requests.toList shouldBe List(
      "POST /management/v1/user",
      s"POST /management/v1/permissions/namespace/$namespaceId/managed-access",
      s"POST /management/v1/permissions/namespace/$namespaceId/assignments"
    )
    bodies.toList shouldBe List(
      """{"id": "oidc~execution-42", "name": "execution-42", "user-type": "application",
        | "update-if-exists": true}""".stripMargin,
      """{"managed-access": true}""",
      """{"writes": [{"type": "create", "user": "oidc~execution-42"},
        |            {"type": "select", "user": "oidc~execution-42"}]}""".stripMargin
    ).map(mapper.readTree)
  }

  it should "be safe to repeat" in {
    noException should be thrownBy client.grantNamespace("execution-42", grantedNamespaceId)
  }

  it should "grant nothing when the user could pass it on" in {
    val failure = intercept[RuntimeException](
      client.grantNamespace("execution-42", refusingNamespaceId)
    )

    failure.getMessage should include("403")
    requests.filter(_.endsWith("assignments")) shouldBe empty
  }

  "revokeAll" should "delete the user, which takes everything from it" in {
    client.revokeAll("execution-42")

    requests.toList shouldBe List("DELETE /management/v1/user/oidc~execution-42")
  }

  it should "be safe for a user that is not there" in {
    noException should be thrownBy client.revokeAll("unknown")
  }

  it should "say so when it fails" in {
    intercept[RuntimeException](client.revokeAll("stuck")).getMessage should include("500")
  }

  "a client" should "say who is calling with every request, with the token of that moment" in {
    val tokens = Iterator.from(1).map(i => CatalogToken(s"token-$i"))
    val signedIn = new LakekeeperClient(stubCatalogUri, token = () => Some(tokens.next()))

    signedIn.createWarehouse("user-7-mybucket")
    signedIn.deleteWarehouseEmptyFirst(lakekeeperWarehouseId)
    signedIn.grantNamespace("execution-42", namespaceId)
    signedIn.revokeAll("execution-42")

    requests should have size 12
    callers.toList shouldBe (1 to 12).map(i => Some(s"Bearer token-$i")).toList
  }

  it should "not sign in without a token" in {
    client.createWarehouse("user-7-mybucket")
    client.deleteWarehouseEmptyFirst(lakekeeperWarehouseId)

    requests should not be empty
    callers.distinct.toList shouldBe List(None)
  }
}
