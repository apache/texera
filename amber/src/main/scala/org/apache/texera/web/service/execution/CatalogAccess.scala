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

import com.typesafe.scalalogging.LazyLogging
import org.apache.iceberg.catalog.{Catalog, Namespace}
import org.apache.texera.amber.core.storage.{ExecutionNamespace, IcebergCatalogInstance}
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.core.workflow.ExecutionPlan
import org.apache.texera.amber.util.IcebergUtil
import org.apache.texera.auth.CatalogTokenIssuer
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.web.service.LakekeeperClient

import java.time.Duration
import java.util.UUID
import scala.util.control.NonFatal

/** The access of an execution to its namespace in the Iceberg catalog. */
trait CatalogAccess {

  /**
    * Gives the plan's execution access to its namespace, which has to be there, and answers the token
    * with which it signs in to the catalog. None where nobody signs in.
    */
  def grant(plan: ExecutionPlan): Option[String]

  /**
    * Ends the access of an execution, so its token is good for nothing. For whoever drops the results
    * of the execution: until then, the computing unit can show them. Safe to repeat.
    */
  def revoke(executionId: ExecutionIdentity): Unit
}

object CatalogAccess {

  /** Grants nothing: the catalog does not ask who uses it. */
  val None: CatalogAccess = new CatalogAccess {
    override def grant(plan: ExecutionPlan): Option[String] = Option.empty
    override def revoke(executionId: ExecutionIdentity): Unit = ()
  }

  /** The access of this deployment. */
  lazy val configured: CatalogAccess =
    CatalogTokenIssuer.configured.fold(None)(issuer =>
      new LakekeeperCatalogAccess(
        new LakekeeperClient(),
        issuer,
        Duration.ofDays(StorageConfig.icebergRESTCatalogAuthExecutionTokenDays.toLong)
      )
    )
}

/**
  * Access in Lakekeeper, which knows an execution by the name of its namespace.
  *
  * @param tokenLifetime how long a token works if the access is never ended
  * @param catalogOf     the catalog of a warehouse
  */
class LakekeeperCatalogAccess(
    client: LakekeeperClient,
    issuer: CatalogTokenIssuer,
    tokenLifetime: Duration,
    catalogOf: Option[String] => Catalog = IcebergCatalogInstance.getInstance(_, namespace = None)
) extends CatalogAccess
    with LazyLogging {

  override def grant(plan: ExecutionPlan): Option[String] = {
    val name = ExecutionNamespace.nameOf(plan.context.executionId)
    client.grantNamespace(name, idOf(name, catalogOf(plan.context.warehouse)))
    Some(issuer.tokenFor(name, tokenLifetime).value)
  }

  /** The id that Lakekeeper gave a namespace, by which it knows it when it comes to access. */
  private def idOf(namespace: String, catalog: Catalog): UUID =
    UUID.fromString(
      IcebergUtil
        .namespacesOf(catalog)
        .loadNamespaceMetadata(Namespace.of(namespace))
        .get("namespace_id")
    )

  override def revoke(executionId: ExecutionIdentity): Unit =
    try client.revokeAll(ExecutionNamespace.nameOf(executionId))
    catch {
      // The results of the execution are being deleted, which this must not prevent. Its token stops
      // working at the latest when its time is over.
      case NonFatal(failure) =>
        logger.error(s"Could not end the catalog access of execution ${executionId.id}.", failure)
    }
}
