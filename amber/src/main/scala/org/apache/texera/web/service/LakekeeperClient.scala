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

import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.typesafe.scalalogging.LazyLogging
import kong.unirest.{HttpRequest, HttpResponse, Unirest}
import org.apache.texera.amber.core.storage.CatalogSignIn
import org.apache.texera.auth.CatalogToken
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.common.util.RetryUtil
import org.apache.texera.web.service.LakekeeperClient.PurgeWaitPolicy

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.IteratorHasAsScala

object LakekeeperClient {

  /**
    * How long the final warehouse delete waits out Lakekeeper's asynchronous purge of the
    * dropped tables' data files, which it reports as 409 WarehouseHasUnfinishedTasks while
    * still draining (#7742). The pause starts at `initialDelayMillis` and doubles up to
    * `maxDelayMillis`: starting small keeps a fast purge (the common case) from costing the
    * caller a full fixed interval, while the growth keeps a slow one from hammering
    * Lakekeeper. With the defaults the waits between the `maxAttempts` attempts sum to
    * 0.2+0.4+0.8+1.6+3.2+5+5s ≈ 16s. Overridable for tests (a 0 initial delay keeps the
    * spec free of real sleeps — doubling 0 stays 0).
    */
  final case class PurgeWaitPolicy(
      maxAttempts: Int = 8,
      initialDelayMillis: Long = 200,
      maxDelayMillis: Long = 5000
  )
}

/**
  * Client for the Lakekeeper APIs used to manage per-user warehouses (#6870), and what an execution
  * may use (#9833).
  *
  * Two API families are involved: the **management** API (`/management/v1/...`) creates and
  * deletes warehouse entities and manages who may do what, and the **catalog** API
  * (`/catalog/v1/{lakekeeperWarehouseId}/...`) lists and drops the namespaces/tables inside one.
  *
  * @param catalogUri the Iceberg REST catalog uri (ends with `/catalog`), from which the
  *                   management base is derived. Overridable for tests.
  * @param purgeWait how long the final warehouse delete waits out Lakekeeper's asynchronous
  *                  purge of the dropped tables' data files (#7742).
  * @param token     what this client signs in with; none where nobody signs in.
  */
class LakekeeperClient(
    catalogUri: String = StorageConfig.icebergRESTCatalogUri,
    purgeWait: PurgeWaitPolicy = PurgeWaitPolicy(),
    token: () => Option[CatalogToken] = () => CatalogSignIn.tokenFor(None)
) extends LazyLogging {

  // Lakekeeper's default project; single-project deployments (ours) use the nil UUID.
  private val DefaultProjectId = "00000000-0000-0000-0000-000000000000"

  private val managementBase: String = catalogUri.stripSuffix("/catalog") + "/management/v1"
  private val catalogBase: String = catalogUri + "/v1"

  private val mapper = new ObjectMapper()

  private def urlEncode(segment: String): String =
    URLEncoder.encode(segment, StandardCharsets.UTF_8)

  /** Says who is asking, which every request does where Lakekeeper wants to know. */
  private def signedIn[R <: HttpRequest[R]](request: R): R =
    token().fold(request)(token => request.header("Authorization", s"Bearer ${token.value}"))

  private def failOn(status: Int, body: String, action: String): Unit =
    if (status < 200 || status >= 300) {
      throw new RuntimeException(s"Lakekeeper $action failed (HTTP $status): $body")
    }

  /**
    * Creates a warehouse backed by this deployment's own object store (the Local flavor):
    * the storage profile points at the configured S3 endpoint and bucket, with the
    * platform's static credentials and STS off.
    *
    * @return the Lakekeeper-assigned warehouse id.
    */
  def createWarehouse(warehouseName: String): UUID = {
    val payload = mapper.createObjectNode()
    payload.put("warehouse-name", warehouseName)
    payload.put("project-id", DefaultProjectId)

    val profile = payload.putObject("storage-profile")
    profile.put("type", "s3")
    profile.put("bucket", StorageConfig.icebergRESTCatalogS3Bucket)
    profile.put("region", StorageConfig.s3Region)
    profile.put("endpoint", StorageConfig.s3Endpoint)
    profile.put("path-style-access", true)
    // The warehouse name doubles as the key prefix, so each warehouse owns a distinct
    // subtree of the shared bucket.
    profile.put("key-prefix", warehouseName)
    profile.put("flavor", "s3-compat")
    profile.put("sts-enabled", false)

    val credential = payload.putObject("storage-credential")
    credential.put("type", "s3")
    credential.put("credential-type", "access-key")
    credential.put("aws-access-key-id", StorageConfig.s3Username)
    credential.put("aws-secret-access-key", StorageConfig.s3Password)

    val response = postManagement("warehouse", payload)
    failOn(response.getStatus, response.getBody, s"create warehouse '$warehouseName'")
    UUID.fromString(mapper.readTree(response.getBody).get("warehouse-id").asText())
  }

  /**
    * Deletes a warehouse **empty-first** (Lakekeeper refuses to drop a non-empty one):
    * every table is dropped with `purgeRequested=true` — so the underlying data files are
    * purged along with it, matching how execution results are deleted today — then the
    * namespaces, then the warehouse entity itself.
    */
  def deleteWarehouseEmptyFirst(lakekeeperWarehouseId: UUID): Unit = {
    // 404 anywhere below means the entity is already gone — the goal state. Tolerating
    // it makes this method idempotent, so a retry after a partial failure (e.g. the DB
    // delete failing after the Lakekeeper delete succeeded) heals instead of wedging.
    listNamespaces(lakekeeperWarehouseId).foreach { namespace =>
      listTables(lakekeeperWarehouseId, namespace).foreach { table =>
        val response = signedIn(
          Unirest.delete(
            s"$catalogBase/$lakekeeperWarehouseId/namespaces/${urlEncode(namespace)}/tables/${urlEncode(table)}"
          )
        ).queryString("purgeRequested", "true").asString()
        if (response.getStatus != 404) {
          failOn(response.getStatus, response.getBody, s"drop table '$namespace.$table'")
        }
      }
      val response = signedIn(
        Unirest.delete(s"$catalogBase/$lakekeeperWarehouseId/namespaces/${urlEncode(namespace)}")
      ).asString()
      if (response.getStatus != 404) {
        failOn(response.getStatus, response.getBody, s"drop namespace '$namespace'")
      }
    }
    // The drops above purge each table's data files asynchronously (Lakekeeper task
    // queue `tabular_purge`), and Lakekeeper refuses to delete the warehouse while
    // any purge is pending — the tasks need the warehouse's storage profile to reach
    // S3, so deleting it first would orphan them and leak the files. It answers 409
    // WarehouseHasUnfinishedTasks until the queue drains (normally within seconds),
    // so ride that out with a bounded retry; every other error, including any other
    // 409, still fails immediately. (#7742)
    RetryUtil.withBackoff(
      description = DeleteWarehouseAction,
      maxAttempts = purgeWait.maxAttempts,
      initialDelayMillis = purgeWait.initialDelayMillis,
      onRetry = attempt => logger.warn(attempt.message),
      maxDelayMillis = purgeWait.maxDelayMillis,
      shouldRetry = _.isInstanceOf[UnfinishedTasksConflictException]
    ) {
      val response =
        signedIn(Unirest.delete(s"$managementBase/warehouse/$lakekeeperWarehouseId")).asString()
      response.getStatus match {
        case 404 => // already gone — the idempotent goal state
        // The purge queue is still draining: the only error that is retried.
        case 409 if errorTypeOf(response.getBody) == "WarehouseHasUnfinishedTasks" =>
          throw new UnfinishedTasksConflictException(response.getBody)
        case status => failOn(status, response.getBody, DeleteWarehouseAction)
      }
    }
  }

  private val DeleteWarehouseAction = "delete warehouse"

  /** Who `subject`, the name in its token, is to Lakekeeper. */
  private def userId(subject: String): String = s"oidc~$subject"

  /**
    * Lets `subject` use one namespace: create tables in it, do anything with those, and read the others.
    * Safe to repeat.
    */
  def grantNamespace(subject: String, namespaceId: UUID): Unit = {
    def post(path: String, payload: ObjectNode): Unit = {
      val response = postManagement(path, payload)
      // What was granted before is refused, and is there.
      if (errorTypeOf(response.getBody) != "TupleAlreadyExistsError") {
        failOn(response.getStatus, response.getBody, s"grant '$subject' namespace $namespaceId")
      }
    }

    // The user comes first, because revokeAll only takes away what a user has that Lakekeeper knows.
    val user = mapper
      .createObjectNode()
      .put("id", userId(subject))
      .put("name", subject)
      .put("user-type", "application")
      .put("update-if-exists", true)
    post("user", user)

    // Whoever creates a table owns it. In managed access, an owner cannot give others access to it.
    post(
      s"permissions/namespace/$namespaceId/managed-access",
      mapper.createObjectNode().put("managed-access", true)
    )

    val assignments = mapper.createObjectNode()
    val writes = assignments.putArray("writes")
    Seq("create", "select").foreach(relation =>
      writes.addObject().put("type", relation).put("user", userId(subject))
    )
    post(s"permissions/namespace/$namespaceId/assignments", assignments)
  }

  /**
    * Takes away everything that `subject` was granted, and the tables it owns. They stay where they are.
    * Safe to repeat.
    */
  def revokeAll(subject: String): Unit = {
    val response = signedIn(Unirest.delete(s"$managementBase/user/${userId(subject)}")).asString()
    if (response.getStatus != 404) {
      failOn(response.getStatus, response.getBody, s"revoke the access of '$subject'")
    }
  }

  private def postManagement(path: String, payload: ObjectNode): HttpResponse[String] =
    signedIn(Unirest.post(s"$managementBase/$path"))
      .header("Content-Type", "application/json")
      .body(payload.toString)
      .asString()

  /** Tags the one retryable delete failure so the backoff predicate can single it out. */
  private class UnfinishedTasksConflictException(body: String)
      extends RuntimeException(s"Lakekeeper $DeleteWarehouseAction failed (HTTP 409): $body")

  /** What kind of error Lakekeeper answered; empty for an answer that does not say it. */
  private def errorTypeOf(body: String): String =
    try mapper.readTree(body).path("error").path("type").asText()
    catch {
      case _: Exception => ""
    }

  /** Top-level namespaces in the warehouse. Texera's execution namespaces are single-level. */
  private def listNamespaces(lakekeeperWarehouseId: UUID): List[String] =
    fetchAllPages(
      s"$catalogBase/$lakekeeperWarehouseId/namespaces",
      "namespaces",
      "list namespaces"
    )(parts => parts.get(0).asText())

  private def listTables(lakekeeperWarehouseId: UUID, namespace: String): List[String] =
    fetchAllPages(
      s"$catalogBase/$lakekeeperWarehouseId/namespaces/${urlEncode(namespace)}/tables",
      "identifiers",
      s"list tables of '$namespace'"
    )(identifier => identifier.get("name").asText())

  /**
    * Follows `next-page-token` until exhausted: the Iceberg REST list endpoints may
    * return partial pages, and the empty-first delete depends on seeing everything.
    * A 404 ends the listing with what was gathered — the entity is already gone,
    * which the idempotent delete treats as its goal state.
    */
  private def fetchAllPages(url: String, field: String, action: String)(
      extract: JsonNode => String
  ): List[String] = {
    val results = ListBuffer[String]()
    var pageToken: Option[String] = None
    do {
      val request = signedIn(Unirest.get(url))
      pageToken.foreach(request.queryString("pageToken", _))
      val response = request.asString()
      if (response.getStatus == 404) {
        return results.toList
      }
      failOn(response.getStatus, response.getBody, action)
      val tree = mapper.readTree(response.getBody)
      tree.get(field).iterator().asScala.foreach(node => results += extract(node))
      pageToken = Option(tree.get("next-page-token"))
        .filterNot(_.isNull)
        .map(_.asText())
        .filter(_.nonEmpty)
    } while (pageToken.isDefined)
    results.toList
  }
}
