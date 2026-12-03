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
import org.apache.texera.amber.core.storage.result.iceberg.OnIceberg
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  DocumentNotFoundException,
  ExecutionNamespaces,
  ExecutionResultUris,
  IcebergExecutionNamespaces,
  VFSURIFactory,
  WarehouseReadGuard
}
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.service.util.LargeBinaryManager
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource

import java.net.URI
import scala.util.control.NonFatal

object ExecutionStorage extends LazyLogging {

  /** Reads where an execution keeps its data. The rows of the execution say it, so they must be there. */
  def of(executionId: ExecutionIdentity): ExecutionStorage =
    new ExecutionStorage(
      executionId,
      WorkflowExecutionsResource.getWarehouseByExecutionId(executionId),
      // Postgres has no URIs of the states. The state of a port is kept beside its result.
      ExecutionResultUris
        .getResultUrisByExecutionId(executionId)
        .flatMap(result => Seq(result, VFSURIFactory.stateURIBeside(result))) ++
        WorkflowExecutionsResource.getConsoleMessagesUriByExecutionId(executionId),
      WorkflowExecutionsResource.getRuntimeStatsUriByExecutionId(executionId)
    )

  /**
    * Deletes the results of an execution that has ended, and the records of them. The execution and its
    * statistics stay. If the tables cannot be dropped now, the records stay as well, and say where they are.
    */
  def clearResults(executionId: ExecutionIdentity): Unit =
    if (of(executionId).deleteResults()) {
      WorkflowExecutionsResource.deleteConsoleMessageAndExecutionResultUris(executionId)
    }

  private def expireSnapshots(uri: URI): Unit =
    try DocumentFactory.openDocument(uri)._1 match {
      case iceberg: OnIceberg => iceberg.expireSnapshots()
      case _                  =>
    } catch {
      case _: DocumentNotFoundException =>
      case NonFatal(e)                  => logger.warn(s"Could not expire the snapshots of $uri", e)
    }
}

/**
  * The tables of an execution, which are in a namespace of their own, and its large binaries, which are
  * files in a bucket that all executions share.
  *
  * An execution that was made before executions had namespaces has its tables in shared ones, where
  * they are found by their URIs.
  *
  * Nothing here fails. What cannot be deleted is logged and left, as the execution is gone by then, or
  * the next one has to start.
  *
  * @param warehouse     the warehouse with the namespace, `None` for the default one.
  * @param producedUris  the tables with what the execution produced.
  * @param statisticsUri the table with its statistics.
  */
class ExecutionStorage(
    executionId: ExecutionIdentity,
    warehouse: Option[String],
    producedUris: Seq[URI],
    statisticsUri: Option[URI],
    namespaces: ExecutionNamespaces = new IcebergExecutionNamespaces(),
    warehousesEnabled: Boolean = StorageConfig.warehouseEnabled,
    clearDocument: URI => Unit = WorkflowExecutionsResource.clearDocument(_),
    expireSnapshots: URI => Unit = ExecutionStorage.expireSnapshots,
    deleteLargeBinaries: Long => Unit = LargeBinaryManager.deleteByExecution(_: Long),
    access: CatalogAccess = CatalogAccess.configured
) extends LazyLogging {

  // The access of the execution ends first, so that one that still runs makes no more tables.

  /** Deletes everything. */
  def delete(): Unit = {
    access.revoke(executionId)
    dropTables(namespaces.drop, producedUris ++ statisticsUri)
    deleteLargeBinaries(executionId.id)
  }

  /**
    * Deletes what the execution produced. Its statistics stay, without their earlier snapshots.
    *
    * @return false if a table is left, since the catalog could not drop it, or may not be used.
    */
  def deleteResults(): Boolean = {
    access.revoke(executionId)
    val dropped = dropTables(namespaces.dropResults, producedUris)
    deleteLargeBinaries(executionId.id)
    statisticsUri
      .filterNot(WarehouseReadGuard.skipWhileDisabled(_, warehousesEnabled))
      .foreach(expireSnapshots)
    dropped
  }

  private def dropTables(
      dropInNamespace: (ExecutionIdentity, Option[String]) => Boolean,
      uris: Seq[URI]
  ): Boolean =
    // While per-user warehouses are disabled, cleanup must not reach into them (#6930).
    if (warehouse.isDefined && !warehousesEnabled) {
      logger.info(
        s"keeping the tables of execution ${executionId.id}: per-user warehouses are disabled"
      )
      false
    } else {
      try {
        val hasNamespace = dropInNamespace(executionId, warehouse)
        if (!hasNamespace) uris.foreach(dropTable)
        true
      } catch {
        case NonFatal(e) =>
          logger.warn(s"Could not drop the tables of execution ${executionId.id}", e)
          false
      }
    }

  private def dropTable(uri: URI): Unit =
    try if (!WarehouseReadGuard.skipWhileDisabled(uri, warehousesEnabled)) clearDocument(uri)
    catch {
      case NonFatal(e) => logger.warn(s"Could not drop the table at $uri", e)
    }
}
