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

import com.typesafe.scalalogging.LazyLogging
import org.apache.iceberg.catalog.{Catalog, Namespace, TableIdentifier}
import org.apache.iceberg.exceptions.{NamespaceNotEmptyException, NoSuchNamespaceException}
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.util.IcebergUtil
import org.apache.texera.common.util.RetryUtil

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/**
  * Creates and drops the namespaces of executions, see [[ExecutionNamespace]]. The namespace of an
  * execution is in the warehouse that the execution uses, where `None` is the default one.
  */
trait ExecutionNamespaces {

  /**
    * Creates the namespace of an execution. One that is already there is kept as it is.
    *
    * @return the name of the namespace.
    */
  def create(executionId: ExecutionIdentity, warehouse: Option[String]): String

  /**
    * Drops the namespace of an execution with everything in it.
    *
    * @return whether the execution had a namespace. An execution has none if it was made before
    *         executions had namespaces, and its tables are then in namespaces that it shares.
    */
  def drop(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean

  /**
    * Drops what an execution produced: its results, the state of its operators and its console
    * messages. Its statistics stay, and so does its namespace. As `drop`, it drops what it can, and
    * fails if a table is left.
    *
    * @return whether the execution has a namespace, see `drop`.
    */
  def dropResults(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean
}

/**
  * The namespaces of executions in the Iceberg catalog.
  *
  * @param catalogOf        the catalog of a warehouse.
  * @param retryDelayMillis how long to wait before a namespace that got another table is emptied
  *                         again, the first time.
  */
class IcebergExecutionNamespaces(
    catalogOf: Option[String] => Catalog = IcebergCatalogInstance.getInstance(_, namespace = None),
    retryDelayMillis: Long = 100
) extends ExecutionNamespaces
    with LazyLogging {

  override def create(executionId: ExecutionIdentity, warehouse: Option[String]): String = {
    val namespace = ExecutionNamespace.nameOf(executionId)
    IcebergUtil.createNamespace(catalogOf(warehouse), namespace)
    namespace
  }

  override def drop(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean = {
    val catalog = catalogOf(warehouse)
    val namespace = Namespace.of(ExecutionNamespace.nameOf(executionId))
    // A catalog only drops an empty namespace. An execution that still runs may make another table
    // between the two steps.
    RetryUtil.withBackoff(
      description = s"drop the namespace $namespace",
      maxAttempts = 4,
      initialDelayMillis = retryDelayMillis,
      onRetry = attempt => logger.warn(attempt.message),
      shouldRetry = _.isInstanceOf[NamespaceNotEmptyException]
    ) {
      val existed = dropTables(catalog, namespace)(_ => true).isDefined
      if (existed) IcebergUtil.namespacesOf(catalog).dropNamespace(namespace)
      existed
    }
  }

  override def dropResults(executionId: ExecutionIdentity, warehouse: Option[String]): Boolean = {
    val namespace = Namespace.of(ExecutionNamespace.nameOf(executionId))
    val left = dropTables(catalogOf(warehouse), namespace)(table =>
      IcebergExecutionNamespaces.ResultKinds.exists(kind =>
        table.name().endsWith(s"_${kind.toString.toLowerCase}")
      )
    )
    if (left.exists(_.nonEmpty)) {
      throw new IllegalStateException(s"Could not drop ${left.get.mkString(", ")}")
    }
    left.isDefined
  }

  /**
    * Drops the tables that `which` selects.
    *
    * @return those that could not be dropped; None if there is no such namespace.
    */
  private def dropTables(catalog: Catalog, namespace: Namespace)(
      which: TableIdentifier => Boolean
  ): Option[Seq[TableIdentifier]] =
    try {
      Some(catalog.listTables(namespace).asScala.toSeq.filter(which).filterNot { table =>
        try {
          catalog.dropTable(table, true)
          true
        } catch {
          case NonFatal(e) =>
            logger.warn(s"Could not drop the table $table", e)
            false
        }
      })
    } catch {
      case _: NoSuchNamespaceException => None
    }
}

object IcebergExecutionNamespaces {

  /**
    * The kinds of tables that hold what an execution produced. The others tell how the execution
    * went, and are needed for longer. A table is named after its URI, which ends with its kind.
    */
  private val ResultKinds = Seq(
    VFSResourceType.RESULT,
    VFSResourceType.STATE,
    VFSResourceType.CONSOLE_MESSAGES
  )
}
