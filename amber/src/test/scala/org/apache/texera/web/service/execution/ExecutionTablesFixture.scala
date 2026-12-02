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

import org.apache.iceberg.catalog.Namespace
import org.apache.texera.amber.core.storage.VFSResourceType.{
  CONSOLE_MESSAGES,
  RESULT,
  RUNTIME_STATISTICS,
  STATE
}
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  DocumentNotFoundException,
  ExecutionTable,
  IcebergCatalogInstance,
  IcebergExecutionNamespaces,
  VFSResourceType,
  VFSURIFactory
}
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.apache.texera.amber.storage.ExecutionDocuments
import org.apache.texera.amber.util.IcebergUtil
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource

import java.net.URI

/**
  * The tables of an execution with one operator, one table of each kind, in the configured catalog and
  * recorded in the database like the engine does it. For specs that check what becomes of them.
  */
class ExecutionTablesFixture(wid: Int, val eid: Int, warehouse: Option[String] = None) {

  private val schema = Schema().add("v", AttributeType.INTEGER)
  private val execution = ExecutionIdentity(eid)
  private val operator = OperatorIdentity("op")
  private val port = GlobalPortIdentity(PhysicalOpIdentity(operator, "main"), PortIdentity())

  val uris: Map[VFSResourceType.Value, URI] = {
    val workflow = WorkflowIdentity(wid)
    val portBase = VFSURIFactory.createPortBaseURI(workflow, execution, port, warehouse)
    Map(
      RESULT -> VFSURIFactory.resultURI(portBase),
      STATE -> VFSURIFactory.stateURI(portBase),
      CONSOLE_MESSAGES ->
        VFSURIFactory.createConsoleMessagesURI(workflow, execution, operator, warehouse),
      RUNTIME_STATISTICS ->
        VFSURIFactory.createRuntimeStatisticsURI(workflow, execution, warehouse)
    )
  }

  /** Makes the tables where they are made now, in the namespace of the execution. */
  def create(): this.type = {
    uris.values.foreach(ExecutionDocuments.create(_, schema))
    record()
  }

  /** Makes the tables where they were made before executions had namespaces. */
  def createShared(): this.type = {
    // The ids start again with the database of each spec, so another one can have left a namespace.
    new IcebergExecutionNamespaces().drop(execution, warehouse)
    val namespaces = Map(
      RESULT -> StorageConfig.icebergTableResultNamespace,
      STATE -> StorageConfig.icebergTableStateNamespace,
      CONSOLE_MESSAGES -> StorageConfig.icebergTableConsoleMessagesNamespace,
      RUNTIME_STATISTICS -> StorageConfig.icebergTableRuntimeStatisticsNamespace
    )
    val catalog = IcebergCatalogInstance.getInstance(warehouse, namespace = None)
    uris.foreach {
      case (kind, uri) =>
        IcebergUtil.createNamespace(catalog, namespaces(kind))
        IcebergUtil.createTable(
          catalog,
          namespaces(kind),
          uri.getPath.replaceFirst("^/(wh/[^/]+/)?", "").replace("/", "_"),
          IcebergUtil.toIcebergSchema(schema),
          overrideIfExists = true
        )
    }
    record()
  }

  /** The database has no URI of a state. */
  private def record(): this.type = {
    ExecutionRecords.recordTables(
      execution,
      Seq(
        ExecutionTable(RESULT, port.serializeAsString, uris(RESULT), 0, 0),
        ExecutionTable(CONSOLE_MESSAGES, operator.id, uris(CONSOLE_MESSAGES), 0, 0),
        ExecutionTable(RUNTIME_STATISTICS, "", uris(RUNTIME_STATISTICS), 0, 0)
      )
    )
    this
  }

  /** The kinds of tables that are there. */
  def kinds: Set[VFSResourceType.Value] =
    uris.collect { case (kind, uri) if isThere(uri) => kind }.toSet

  private def isThere(uri: URI): Boolean =
    try {
      DocumentFactory.openDocument(uri)
      true
    } catch { case _: DocumentNotFoundException => false }

  def hasNamespace: Boolean =
    IcebergUtil
      .namespacesOf(IcebergCatalogInstance.getInstance(warehouse, namespace = None))
      .namespaceExists(Namespace.of(s"execution-$eid"))

  /** Deletes what a spec leaves in the catalog, which outlives the database of the spec. */
  def cleanUp(): Unit = {
    uris.values.foreach(WorkflowExecutionsResource.clearDocument(_))
    new IcebergExecutionNamespaces().drop(execution, warehouse)
  }
}
