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

import org.apache.iceberg.exceptions.NoSuchNamespaceException
import org.apache.iceberg.{Table, TableProperties, UpdateProperties}
import org.apache.texera.amber.core.storage.result.ResultSchema.executionLogSchema
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.util.IcebergUtil

import java.net.URI
import java.util.UUID

/**
  * A change of the status of an execution: a row of its log.
  *
  * @param timeMs when the status changed, on the clock of the computing unit.
  * @param status the new status, by its name in `WorkflowAggregatedState`, e.g. "RUNNING".
  */
final case class ExecutionLogEntry(timeMs: Long, status: String)

/**
  * What the log of an execution says now, read without going through its rows.
  *
  * @param latest the last change of the status; None before the first.
  * @param signOfLifeMs when the engine last wrote to the log, on the clock of the computing unit; 0
  *                     before the first time.
  */
final case class ExecutionLogHead(latest: Option[ExecutionLogEntry], signOfLifeMs: Long)

/**
  * Keeps the log of an execution: the Iceberg table at [[VFSURIFactory.createExecutionLogURI]].
  *
  * The engine appends a row for each change of the status, and shows at fixed times that it is
  * alive. The services only need the last status and the last sign of life, and they ask for them
  * often. So both are also properties of the table, its head, which one request to the catalog
  * reads. A change of the status is one commit that adds the row and changes the head, and a sign
  * of life only changes the head, so it adds no file to the table.
  */
trait ExecutionLogStore {
  import ExecutionLogStore._

  /**
    * Creates an empty log, in place of any table that has the same URI.
    *
    * @throws DocumentNotFoundException if its execution has no namespace, e.g. since it was deleted.
    */
  def create(uri: URI): Unit =
    try DocumentFactory.createDocument(uri, executionLogSchema, KeptVersions)
    catch { case _: NoSuchNamespaceException => throw notFound(uri) }

  /**
    * Appends changes of the status, the oldest first. This is a sign of life, too.
    *
    * An append that fails may still have happened, when only the answer of the catalog was lost. If
    * it is tried again, the log has the same rows twice.
    *
    * @throws DocumentNotFoundException if the log does not exist, e.g. since it was deleted.
    */
  def append(uri: URI, entries: Seq[ExecutionLogEntry], nowMs: Long): Unit = {
    require(entries.nonEmpty, "an append to the log of an execution needs an entry")
    val table = requireTable(uri)
    val file = IcebergUtil.writeDataFile(
      table,
      s"log_${UUID.randomUUID()}",
      entries.map(entry => IcebergUtil.toGenericRecord(table.schema(), toRow(entry)))
    )
    val transaction = table.newTransaction()
    IcebergUtil.appendOnCallingThread(table, transaction.newFastAppend(), file).commit()
    setSignOfLife(transaction.updateProperties(), nowMs)
      .set(StatusProperty, entries.last.status)
      .set(StatusTimeProperty, entries.last.timeMs.toString)
      .commit()
    transaction.commitTransaction()
  }

  /**
    * Records that the engine is alive.
    *
    * @throws DocumentNotFoundException if the log does not exist, e.g. since it was deleted.
    */
  def signOfLife(uri: URI, nowMs: Long): Unit =
    setSignOfLife(requireTable(uri).updateProperties(), nowMs).commit()

  /**
    * Fails if nothing can be written to the log now, for whatever reason. It does not change what the log
    * says. So it tells whether an engine that shows no sign of life could have shown one.
    */
  def requireWritable(uri: URI, nowMs: Long): Unit =
    requireTable(uri).updateProperties().set(CheckedProperty, nowMs.toString).commit()

  private def setSignOfLife(update: UpdateProperties, nowMs: Long): UpdateProperties =
    update.set(SignOfLifeProperty, nowMs.toString)

  /** What the log says now, or None if it does not exist. */
  def head(uri: URI): Option[ExecutionLogHead] =
    DocumentFactory.loadTable(uri).map { table =>
      val properties = table.properties()
      def timeOf(property: String): Long = Option(properties.get(property)).fold(0L)(_.toLong)
      ExecutionLogHead(
        Option(properties.get(StatusProperty))
          .map(ExecutionLogEntry(timeOf(StatusTimeProperty), _)),
        timeOf(SignOfLifeProperty)
      )
    }

  private def requireTable(uri: URI): Table =
    DocumentFactory.loadTable(uri).getOrElse(throw notFound(uri))

  private def notFound(uri: URI): DocumentNotFoundException =
    new DocumentNotFoundException(s"There is no execution log at $uri")

  private def toRow(entry: ExecutionLogEntry): Tuple =
    Tuple(executionLogSchema, Array(Long.box(entry.timeMs), entry.status))
}

object ExecutionLogStore extends ExecutionLogStore {

  /**
    * Each write makes another version of the table, which is a file of its own. So the old ones are deleted.
    * A few are kept, for whoever is still reading one of them.
    */
  private val KeptVersions = Map(
    TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED -> "true",
    TableProperties.METADATA_PREVIOUS_VERSIONS_MAX -> "10"
  )

  private val StatusProperty = "texera.execution.status"
  private val StatusTimeProperty = "texera.execution.status-time-ms"
  private val SignOfLifeProperty = "texera.execution.sign-of-life-ms"
  private val CheckedProperty = "texera.execution.checked-ms"
}
