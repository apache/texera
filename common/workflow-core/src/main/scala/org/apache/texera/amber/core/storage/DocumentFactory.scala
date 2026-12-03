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

import org.apache.texera.common.config.StorageConfig
import org.apache.texera.amber.core.storage.FileResolver.{
  DATASET_FILE_URI_SCHEME,
  MODEL_FILE_URI_SCHEME
}
import org.apache.texera.amber.core.storage.VFSResourceType._
import org.apache.texera.amber.core.storage.VFSURIFactory.{VFS_FILE_URI_SCHEME, decodeURI}
import org.apache.texera.amber.core.storage.model._
import org.apache.texera.amber.core.storage.result.iceberg.IcebergDocument
import org.apache.texera.amber.core.tuple.{Schema, Tuple}
import org.apache.texera.amber.util.IcebergUtil
import org.apache.iceberg.catalog.{Catalog, TableIdentifier}
import org.apache.iceberg.data.Record
import org.apache.iceberg.{Table, Schema => IcebergSchema}

import java.net.URI

/**
  * Signals that a URI addresses a document with no storage behind it, as one whose table was
  * deleted. A distinct type so callers can tell it from a document that could not be opened. It
  * is an `IllegalArgumentException` because `openDocument` has always thrown one here.
  */
class DocumentNotFoundException(message: String) extends IllegalArgumentException(message)

object DocumentFactory {

  val ICEBERG = "iceberg"

  private def sanitizeURIPath(uri: URI): String =
    uri.getPath.stripPrefix("/").replaceFirst("^wh/[^/]+/", "").replace("/", "_")

  /**
    * The namespace that all executions shared for tables of this kind, before each execution had one
    * of its own. Executions made back then keep their tables there, and no table is created there any
    * more, so a kind of table that came later has none.
    */
  private def sharedNamespaceOf(resourceType: VFSResourceType.Value): Option[String] =
    resourceType match {
      case RESULT             => Some(StorageConfig.icebergTableResultNamespace)
      case CONSOLE_MESSAGES   => Some(StorageConfig.icebergTableConsoleMessagesNamespace)
      case RUNTIME_STATISTICS => Some(StorageConfig.icebergTableRuntimeStatisticsNamespace)
      case STATE              => Some(StorageConfig.icebergTableStateNamespace)
      case _                  => None
    }

  /**
    * Open a document specified by the uri for read purposes only.
    * @param fileUri the uri of the document
    * @return ReadonlyVirtualDocument
    */
  def openReadonlyDocument(fileUri: URI): ReadonlyVirtualDocument[_] = {
    fileUri.getScheme match {
      case DATASET_FILE_URI_SCHEME | MODEL_FILE_URI_SCHEME => new LakeFSFileDocument(fileUri)
      case "file"                                          => new ReadonlyLocalFileDocument(fileUri)
      case unsupportedScheme =>
        throw new UnsupportedOperationException(
          s"Unsupported URI scheme: $unsupportedScheme for creating the ReadonlyDocument"
        )
    }
  }

  /**
    * The iceberg coordinates a VFS URI resolves to: which warehouse's catalog, which
    * namespace, and which table (storage key). One resolver shared by every VFS entry
    * point below, so the decode steps cannot drift apart (promised in #6944 review).
    *
    * @param namespace       the namespace of the execution, where its tables are created.
    * @param sharedNamespace where the table is if its execution was made before executions had
    *                        namespaces.
    */
  private[storage] case class IcebergLocation(
      warehouse: Option[String],
      namespace: String,
      sharedNamespace: Option[String],
      storageKey: String
  ) {

    /** The catalog of the warehouse, for a client that may use the namespace of the execution. */
    def catalog: Catalog = IcebergCatalogInstance.getInstance(warehouse, Some(namespace))
  }

  private[storage] def resolveIcebergLocation(uri: URI): IcebergLocation = {
    val components = decodeURI(uri)
    IcebergLocation(
      components.warehouse,
      ExecutionNamespace.nameOf(components.executionId),
      sharedNamespaceOf(components.resourceType),
      sanitizeURIPath(uri)
    )
  }

  /**
    * The table at `location`, with the namespace it is in. The namespace of its execution comes first,
    * so a table that is there takes one call to the catalog, as if there were no other place.
    */
  private[storage] def findTable(
      catalog: Catalog,
      location: IcebergLocation
  ): Option[(String, Table)] =
    (location.namespace +: location.sharedNamespace.toSeq).iterator
      .flatMap(namespace =>
        IcebergUtil
          .loadTableMetadata(catalog, namespace, location.storageKey)
          .map(table => (namespace, table))
      )
      .nextOption()

  /**
    * The table at a VFS URI, for what a document does not offer. A catalog that cannot answer is
    * thrown, and not taken for a missing table.
    */
  private[storage] def loadTable(uri: URI): Option[Table] = {
    val location = resolveIcebergLocation(uri)
    findTable(location.catalog, location).map(_._2)
  }

  private val tupleSerde: (IcebergSchema, Tuple) => Record = IcebergUtil.toGenericRecord
  private val tupleDeserde: (IcebergSchema, Record) => Tuple = (schema, record) =>
    IcebergUtil.fromRecord(record, IcebergUtil.fromIcebergSchema(schema))

  /**
    * Create a document for storage specified by the uri.
    * This document is suitable for storing structural data, i.e. the schema is required to create such document.
    * @param uri the location of the document
    * @param schema the schema of the data stored in the document
    * @param properties what is stored with the document besides its data
    * @return the created document
    */
  def createDocument(
      uri: URI,
      schema: Schema,
      properties: Map[String, String] = Map.empty
  ): VirtualDocument[_] = {
    uri.getScheme match {
      case VFS_FILE_URI_SCHEME =>
        val IcebergLocation(warehouse, namespace, _, storageKey) = resolveIcebergLocation(uri)

        val icebergSchema = IcebergUtil.toIcebergSchema(schema)
        IcebergUtil.createTable(
          IcebergCatalogInstance.getInstance(warehouse, Some(namespace)),
          namespace,
          storageKey,
          icebergSchema,
          overrideIfExists = true,
          properties
        )
        new IcebergDocument[Tuple](
          namespace,
          storageKey,
          icebergSchema,
          tupleSerde,
          tupleDeserde,
          warehouse
        )
      case unsupportedScheme =>
        throw new UnsupportedOperationException(
          s"Unsupported URI scheme: $unsupportedScheme for creating the document"
        )
    }
  }

  /**
    * Check whether a document exists at the given URI without opening it.
    *
    * Returns true iff the underlying storage already has an entry for this
    * URI (e.g., an iceberg table at the resolved namespace + storage key).
    *
    * This is for an execution that makes its documents, so unlike `openDocument`, it does not look
    * for a table of an execution from before executions had namespaces.
    *
    * @throws UnsupportedOperationException if the URI scheme is not `vfs`.
    */
  def documentExists(uri: URI): Boolean = {
    uri.getScheme match {
      case VFS_FILE_URI_SCHEME =>
        val location = resolveIcebergLocation(uri)
        location.catalog.tableExists(
          TableIdentifier.of(location.namespace, location.storageKey)
        )

      case unsupportedScheme =>
        throw new UnsupportedOperationException(
          s"Unsupported URI scheme: $unsupportedScheme for checking document existence"
        )
    }
  }

  /**
    * Return the document at `uri`: when `reuseExisting` is set and a document
    * already exists there, open and return the existing one -- so a caller whose
    * output accumulates across re-runs (e.g. a LoopEnd port whose region
    * re-executes once per loop iteration) keeps the already-populated document
    * instead of clobbering it, since `createDocument` overrides any existing
    * document. Otherwise create it.
    *
    * `exists` / `open` / `create` default to this object's own `documentExists`
    * / `openDocument` / `createDocument`; they are parameterized only so the
    * create-or-reuse decision can be unit-tested without an iceberg backend.
    */
  def createOrReuseDocument(
      uri: URI,
      schema: Schema,
      reuseExisting: Boolean,
      exists: URI => Boolean = documentExists,
      open: URI => VirtualDocument[_] = (u: URI) => openDocument(u)._1,
      create: (URI, Schema) => VirtualDocument[_] = createDocument(_, _)
  ): VirtualDocument[_] =
    if (reuseExisting && exists(uri)) open(uri) else create(uri, schema)

  /**
    * Open a document specified by the uri.
    * If the document is storing structural data, the schema will also be returned
    * @param uri the uri of the document
    * @return the VirtualDocument, which is the handler of the data; the Schema, which is the schema of the data stored in the document
    */
  def openDocument(uri: URI): (VirtualDocument[_], Option[Schema]) = {
    uri.getScheme match {
      case DATASET_FILE_URI_SCHEME | MODEL_FILE_URI_SCHEME => (new LakeFSFileDocument(uri), None)
      case VFS_FILE_URI_SCHEME =>
        val location = resolveIcebergLocation(uri)
        val (namespace, table) =
          findTable(location.catalog, location).getOrElse(
            throw new DocumentNotFoundException(s"No storage is found for the given URI: $uri")
          )

        val amberSchema = IcebergUtil.fromIcebergSchema(table.schema())
        (
          new IcebergDocument[Tuple](
            namespace,
            location.storageKey,
            table.schema(),
            tupleSerde,
            tupleDeserde,
            location.warehouse
          ),
          Some(amberSchema)
        )
      case unsupportedScheme =>
        throw new UnsupportedOperationException(
          s"Unsupported URI scheme: $unsupportedScheme for opening the document"
        )
    }
  }
}
