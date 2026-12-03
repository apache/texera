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

package org.apache.texera.amber.core.storage

import org.apache.iceberg.SnapshotSummary.{TOTAL_FILE_SIZE_PROP, TOTAL_RECORDS_PROP}
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.exceptions.NoSuchNamespaceException
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde

import java.net.URI
import scala.jdk.CollectionConverters._

/**
  * A table of an execution, and how much it holds now.
  *
  * @param kind       a result, console messages or statistics.
  * @param owner      what the table belongs to in the execution: the port of a result, as
  *                   `GlobalPortIdentitySerde` writes it, the operator of console messages, and
  *                   nothing for statistics.
  * @param outputMode how the port of a result puts it out, if the engine said so.
  */
final case class ExecutionTable(
    kind: VFSResourceType.Value,
    owner: String,
    uri: URI,
    rowCount: Long,
    bytes: Long,
    outputMode: Option[OutputMode] = None
)

object ExecutionTables {

  private val OutputModeProperty = "texera.result.output-mode"

  /** What the table of a result says about the port, for those who do not have the plan. */
  def resultProperties(outputMode: OutputMode): Map[String, String] =
    Map(OutputModeProperty -> outputMode.name)

  /**
    * The results, console messages and statistics that an execution has stored, as they are now. They
    * are found in the namespace of the execution, so an execution from before executions had
    * namespaces has none here.
    */
  def of(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity,
      warehouse: Option[String]
  ): List[ExecutionTable] = {
    val namespace = ExecutionNamespace.nameOf(executionId)
    val catalog = IcebergCatalogInstance.getInstance(warehouse, Some(namespace))
    val names =
      try catalog.listTables(Namespace.of(namespace)).asScala.map(_.name())
      catch { case _: NoSuchNamespaceException => Nil }

    // A table is named after the path of its URI.
    val prefix = s"wid_${workflowId.id}_eid_${executionId.id}_"
    names.toList.map(_.stripPrefix(prefix)).flatMap {
      case "runtimestatistics" =>
        tableAt(
          VFSURIFactory.createRuntimeStatisticsURI(workflowId, executionId, warehouse),
          VFSResourceType.RUNTIME_STATISTICS,
          owner = ""
        )
      case s"opid_${operator}_consolemessages" =>
        tableAt(
          VFSURIFactory.createConsoleMessagesURI(
            workflowId,
            executionId,
            OperatorIdentity(operator),
            warehouse
          ),
          VFSResourceType.CONSOLE_MESSAGES,
          operator
        )
      case s"globalportid_${port}_result" =>
        tableAt(
          VFSURIFactory.resultURI(
            VFSURIFactory.createPortBaseURI(
              workflowId,
              executionId,
              GlobalPortIdentitySerde.deserializeFromString(port),
              warehouse
            )
          ),
          VFSResourceType.RESULT,
          port
        )
      case _ => None
    }
  }

  private def tableAt(
      uri: URI,
      kind: VFSResourceType.Value,
      owner: String
  ): Option[ExecutionTable] =
    DocumentFactory.loadTable(uri).map { table =>
      ExecutionTable(
        kind,
        owner,
        uri,
        rowCount = total(table, TOTAL_RECORDS_PROP),
        bytes = total(table, TOTAL_FILE_SIZE_PROP),
        outputMode = Option(table.properties().get(OutputModeProperty)).flatMap(OutputMode.fromName)
      )
    }

  /** A total that every commit of rows keeps up to date, so no file has to be read for it. */
  private def total(table: Table, property: String): Long =
    Option(table.currentSnapshot())
      .flatMap(snapshot => Option(snapshot.summary().get(property)))
      .fold(0L)(_.toLong)
}
