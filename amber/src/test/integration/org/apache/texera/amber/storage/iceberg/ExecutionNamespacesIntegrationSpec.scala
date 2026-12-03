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

package org.apache.texera.amber.storage.iceberg

import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.exceptions.NoSuchNamespaceException
import org.apache.texera.amber.core.storage._
import org.apache.texera.amber.core.storage.model.{BufferedItemWriter, VirtualDocument}
import org.apache.texera.amber.core.tuple.{AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.apache.texera.amber.tags.IntegrationTest
import org.apache.texera.amber.util.IcebergUtil
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.service.util.{LargeBinaryManager, S3StorageClient}
import org.apache.texera.web.service.LakekeeperClient
import org.apache.texera.web.service.execution.ExecutionStorage
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.io.ByteArrayInputStream
import java.net.URI
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

/**
  * The namespaces of executions in Lakekeeper, with an object store. Unlike the catalogs of the unit
  * specs, it lists the tables of a namespace in pages, deletes the files of a dropped table later, and
  * has a catalog of its own for each warehouse.
  */
@IntegrationTest
class ExecutionNamespacesIntegrationSpec extends AnyFlatSpec with Matchers with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(60, Seconds), interval = Span(1, Seconds))

  private val workflow = WorkflowIdentity(9831)
  // No execution of a developer's own stack gets to these ids.
  private val nextId = new AtomicLong(990000000L + System.currentTimeMillis() % 1000000L * 10)
  private val namespaces = new IcebergExecutionNamespaces()
  private val schema = Schema().add("v", AttributeType.STRING)

  /** Runs `test` with the id of a new execution, which has a namespace, and drops that afterwards. */
  private def withExecution(
      warehouse: Option[String] = None
  )(test: ExecutionIdentity => Unit): Unit = {
    val execution = ExecutionIdentity(nextId.getAndIncrement())
    namespaces.create(execution, warehouse)
    try test(execution)
    finally namespaces.drop(execution, warehouse)
  }

  private def portBase(
      execution: ExecutionIdentity,
      operator: String,
      warehouse: Option[String] = None
  ): URI =
    VFSURIFactory.createPortBaseURI(
      workflow,
      execution,
      GlobalPortIdentity(PhysicalOpIdentity(OperatorIdentity(operator), "main"), PortIdentity()),
      warehouse
    )

  private def statisticsOf(
      execution: ExecutionIdentity,
      warehouse: Option[String] = None
  ): URI =
    VFSURIFactory.createRuntimeStatisticsURI(workflow, execution, warehouse)

  /** Creates a table with one row. */
  private def store(uri: URI): Unit = write(DocumentFactory.createDocument(uri, schema), uri)

  /** Creates it in a namespace that all executions share, as before executions had namespaces. */
  private def storeIn(sharedNamespace: String)(uri: URI): Unit = {
    val catalog = IcebergCatalogInstance.getInstance(namespace = None)
    IcebergUtil.createNamespace(catalog, sharedNamespace)
    IcebergUtil.createTable(
      catalog,
      sharedNamespace,
      uri.getPath.stripPrefix("/").replace("/", "_"),
      IcebergUtil.toIcebergSchema(schema),
      overrideIfExists = true
    )
    write(DocumentFactory.openDocument(uri)._1, uri)
  }

  private def write(document: VirtualDocument[_], uri: URI): Unit = {
    val writer = document.writer("writer").asInstanceOf[BufferedItemWriter[Tuple]]
    writer.open()
    writer.putOne(Tuple.builder(schema).add("v", AttributeType.STRING, uri.toString).build())
    writer.close()
  }

  private def read(uri: URI): List[String] =
    DocumentFactory
      .openDocument(uri)
      ._1
      .asInstanceOf[VirtualDocument[Tuple]]
      .get()
      .map(_.getField[String]("v"))
      .toList

  private def namespaceOf(execution: ExecutionIdentity) =
    Namespace.of(ExecutionNamespace.nameOf(execution))

  private def exists(execution: ExecutionIdentity, warehouse: Option[String] = None): Boolean =
    IcebergUtil
      .namespacesOf(IcebergCatalogInstance.getInstance(warehouse, namespace = None))
      .namespaceExists(namespaceOf(execution))

  /** The folder of the namespace, as a bucket and a prefix. */
  private def folderOf(
      execution: ExecutionIdentity,
      warehouse: Option[String] = None
  ): (String, String) = {
    val location = new URI(
      IcebergUtil
        .namespacesOf(IcebergCatalogInstance.getInstance(warehouse, namespace = None))
        .loadNamespaceMetadata(namespaceOf(execution))
        .get("location")
    )
    (location.getHost, location.getPath.stripPrefix("/"))
  }

  private def tableFolderOf(uri: URI): (String, String) = {
    val location = DocumentFactory.openDocument(uri)._1.getURI
    (location.getHost, location.getPath.stripPrefix("/"))
  }

  private def hasFiles(folder: (String, String)): Boolean =
    (S3StorageClient.directoryExists _).tupled(folder)

  "drop" should "drop more tables than the catalog lists at once, and all their files" in {
    withExecution() { execution =>
      // Lakekeeper lists 100 at once.
      (1 to 52).foreach { operator =>
        val base = portBase(execution, s"op$operator")
        DocumentFactory.createDocument(VFSURIFactory.resultURI(base), schema)
        DocumentFactory.createDocument(VFSURIFactory.stateURI(base), schema)
      }
      store(statisticsOf(execution))
      val folder = folderOf(execution)
      hasFiles(folder) shouldBe true
      IcebergCatalogInstance
        .getInstance(namespace = None)
        .listTables(namespaceOf(execution))
        .asScala should have size 105

      namespaces.drop(execution, None) shouldBe true

      exists(execution) shouldBe false
      eventually(hasFiles(folder) shouldBe false)
      namespaces.drop(execution, None) shouldBe false
    }
  }

  "a dropped namespace" should "not come back with the next table of its execution" in {
    withExecution() { execution =>
      val result = VFSURIFactory.resultURI(portBase(execution, "op"))
      store(result)
      namespaces.drop(execution, None)

      a[NoSuchNamespaceException] should be thrownBy DocumentFactory.createDocument(result, schema)
      exists(execution) shouldBe false
    }
  }

  "dropResults" should "keep the statistics readable, and delete the files of the rest" in {
    withExecution() { execution =>
      val base = portBase(execution, "op")
      val dropped = Seq(
        VFSURIFactory.resultURI(base),
        VFSURIFactory.stateURI(base),
        VFSURIFactory.createConsoleMessagesURI(workflow, execution, OperatorIdentity("op"))
      )
      val statistics = statisticsOf(execution)
      (dropped :+ statistics).foreach(store)
      val folders = dropped.map(tableFolderOf)

      namespaces.dropResults(execution, None) shouldBe true

      dropped.foreach(uri => DocumentFactory.documentExists(uri) shouldBe false)
      folders.foreach(folder => eventually(hasFiles(folder) shouldBe false))
      read(statistics) shouldBe List(statistics.toString)
    }
  }

  "an execution from before executions had namespaces" should "be read, expired and deleted" in {
    val execution = ExecutionIdentity(nextId.getAndIncrement())
    val base = portBase(execution, "op")
    val result = VFSURIFactory.resultURI(base)
    val state = VFSURIFactory.stateURI(base)
    val console =
      VFSURIFactory.createConsoleMessagesURI(workflow, execution, OperatorIdentity("op"))
    val statistics = statisticsOf(execution)
    storeIn(StorageConfig.icebergTableResultNamespace)(result)
    storeIn(StorageConfig.icebergTableStateNamespace)(state)
    storeIn(StorageConfig.icebergTableConsoleMessagesNamespace)(console)
    storeIn(StorageConfig.icebergTableRuntimeStatisticsNamespace)(statistics)
    val produced = Seq(result, state, console)
    (produced :+ statistics).foreach(uri => read(uri) shouldBe List(uri.toString))
    val folders = (produced :+ statistics).map(tableFolderOf)

    val storage = new ExecutionStorage(execution, None, produced, Some(statistics))
    storage.deleteResults()
    produced.foreach(uri => a[DocumentNotFoundException] should be thrownBy read(uri))
    read(statistics) shouldBe List(statistics.toString)

    storage.delete()
    a[DocumentNotFoundException] should be thrownBy read(statistics)
    folders.foreach(folder => eventually(hasFiles(folder) shouldBe false))
  }

  "an execution in a per-user warehouse" should "have its namespace there" in {
    val lakekeeper = new LakekeeperClient()
    val name = s"spec-9831-${System.currentTimeMillis()}"
    val warehouseId = lakekeeper.createWarehouse(name)
    val warehouse = Some(name)
    try {
      withExecution(warehouse) { execution =>
        val result = VFSURIFactory.resultURI(portBase(execution, "op", warehouse))
        store(result)

        exists(execution, warehouse) shouldBe true
        exists(execution) shouldBe false
        read(result) shouldBe List(result.toString)
        folderOf(execution, warehouse)._2 should startWith(name)

        // As in another warehouse, there is no such namespace to drop.
        namespaces.drop(execution, None) shouldBe false
        namespaces.drop(execution, warehouse) shouldBe true
        exists(execution, warehouse) shouldBe false
      }
      // Deleting a warehouse deletes the namespaces of all executions in it.
      val left = ExecutionIdentity(nextId.getAndIncrement())
      namespaces.create(left, warehouse)
      store(statisticsOf(left, warehouse))
    } finally lakekeeper.deleteWarehouseEmptyFirst(warehouseId)
  }

  "deleting what an execution keeps" should "delete its large binaries with its tables" in {
    S3StorageClient.createBucketIfNotExist(LargeBinaryManager.DEFAULT_BUCKET)
    def binariesOf(execution: ExecutionIdentity): (String, String) =
      (StorageConfig.s3LargeBinariesBucket, s"objects/${execution.id}")
    def storeBinary(execution: ExecutionIdentity): Unit =
      S3StorageClient.uploadObject(
        LargeBinaryManager.DEFAULT_BUCKET,
        s"objects/${execution.id}/a-binary",
        new ByteArrayInputStream(Array.fill(10)(1.toByte))
      )

    withExecution() { deleted =>
      withExecution() { kept =>
        Seq(deleted, kept).foreach { execution =>
          store(VFSURIFactory.resultURI(portBase(execution, "op")))
          store(statisticsOf(execution))
          storeBinary(execution)
        }

        new ExecutionStorage(deleted, None, Seq.empty, None).delete()
        exists(deleted) shouldBe false
        hasFiles(binariesOf(deleted)) shouldBe false

        exists(kept) shouldBe true
        hasFiles(binariesOf(kept)) shouldBe true
        new ExecutionStorage(kept, None, Seq.empty, None).deleteResults()
        hasFiles(binariesOf(kept)) shouldBe false
        DocumentFactory.documentExists(statisticsOf(kept)) shouldBe true
      }
    }
  }
}
