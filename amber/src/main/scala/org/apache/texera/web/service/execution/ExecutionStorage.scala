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
import org.apache.texera.amber.core.storage.{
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

object ExecutionStorage {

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
    deleteLargeBinaries: Long => Unit = LargeBinaryManager.deleteByExecution(_: Long)
) extends LazyLogging {

  /** Deletes everything. */
  def delete(): Unit = {
    dropTables(namespaces.drop, producedUris ++ statisticsUri)
    deleteLargeBinaries(executionId.id)
  }

  /** Deletes what the execution produced, and keeps its statistics. */
  def deleteResults(): Unit = {
    dropTables(namespaces.dropResults, producedUris)
    deleteLargeBinaries(executionId.id)
  }

  private def dropTables(
      dropInNamespace: (ExecutionIdentity, Option[String]) => Boolean,
      uris: Seq[URI]
  ): Unit =
    // While per-user warehouses are disabled, cleanup must not reach into them (#6930).
    if (warehouse.isDefined && !warehousesEnabled) {
      logger.info(
        s"keeping the tables of execution ${executionId.id}: per-user warehouses are disabled"
      )
    } else {
      try {
        val hasNamespace = dropInNamespace(executionId, warehouse)
        if (!hasNamespace) uris.foreach(dropTable)
      } catch {
        case NonFatal(e) =>
          logger.warn(s"Could not drop the tables of execution ${executionId.id}", e)
      }
    }

  private def dropTable(uri: URI): Unit =
    try if (!WarehouseReadGuard.skipWhileDisabled(uri, warehousesEnabled)) clearDocument(uri)
    catch {
      case NonFatal(e) => logger.warn(s"Could not drop the table at $uri", e)
    }
}
