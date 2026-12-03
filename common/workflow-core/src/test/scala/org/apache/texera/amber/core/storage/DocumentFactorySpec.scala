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

import org.apache.texera.amber.core.storage.model.{
  LakeFSFileDocument,
  OnVersionedFileResource,
  ReadonlyLocalFileDocument,
  VirtualDocument
}
import org.apache.texera.amber.core.storage.result.iceberg.IcebergDocument
import org.apache.texera.amber.core.tuple.{AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.apache.texera.amber.util.IcebergUtil
import org.apache.texera.common.config.StorageConfig
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}
import org.scalamock.scalatest.MockFactory
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.nio.file.{Files, Paths}
import java.util.UUID
import scala.jdk.CollectionConverters._

/**
  * Unit tests for `DocumentFactory`.
  *
  * The first group pins `createOrReuseDocument`, the create-or-reuse decision
  * behind output-port storage provisioning, using injected `exists`/`open`/`create`
  * spies -- no iceberg backend, no live region.
  *
  * The remaining groups exercise the scheme-dispatch surface of
  * `openReadonlyDocument` / `openDocument` / `createDocument` / `documentExists`:
  * the dataset / file / vfs scheme arms, the unsupported-scheme guards, and the
  * vfs create/open/exists happy paths against a local Hadoop-backed Iceberg
  * catalog installed via [[LocalHadoopIcebergCatalog]].
  */
class DocumentFactorySpec
    extends AnyFlatSpec
    with Matchers
    with MockFactory
    with BeforeAndAfterAll {

  private val uri = new URI("vfs:///wf/result/loop-end")
  private val schema = Schema()

  override def beforeAll(): Unit = {
    super.beforeAll()
    // "wh-test" is registered explicitly so the warehouse-scoped case resolves to
    // this local catalog instead of reaching for a live REST catalog under the
    // default (`rest`) config -- otherwise the case would pass or fail according to
    // the machine's catalog type rather than the code under test.
    LocalHadoopIcebergCatalog.ensure("wh-test")
  }

  // ---------------------------------------------------------------------------
  // createOrReuseDocument
  // ---------------------------------------------------------------------------

  private def stubDoc: VirtualDocument[Tuple] =
    new VirtualDocument[Tuple] {
      override def getURI: URI = uri
      override def clear(): Unit = ()
    }
  private val opened: VirtualDocument[_] = stubDoc
  private val created: VirtualDocument[_] = stubDoc

  /** Run with spies; return (document handed back, which path was taken). */
  private def run(reuseExisting: Boolean, exists: Boolean): (VirtualDocument[_], String) = {
    var path = ""
    val doc = DocumentFactory.createOrReuseDocument(
      uri,
      schema,
      reuseExisting,
      _ => exists,
      _ => { path = "open"; opened },
      (_, _) => { path = "create"; created }
    )
    (doc, path)
  }

  "createOrReuseDocument" should
    "open and return the existing document when the port reuses storage and one exists" in {
    val (doc, path) = run(reuseExisting = true, exists = true)
    path shouldBe "open"
    doc should be theSameInstanceAs opened
  }

  it should "create when the port reuses storage but none exists yet" in {
    val (doc, path) = run(reuseExisting = true, exists = false)
    path shouldBe "create"
    doc should be theSameInstanceAs created
  }

  it should "always create when the port does not reuse storage, even if one exists" in {
    val (doc, path) = run(reuseExisting = false, exists = true)
    path shouldBe "create"
    doc should be theSameInstanceAs created
  }

  it should "not probe existence when the port does not reuse storage" in {
    var probed = false
    DocumentFactory.createOrReuseDocument(
      uri,
      schema,
      reuseExisting = false,
      _ => { probed = true; true },
      _ => opened,
      (_, _) => created
    )
    probed shouldBe false
  }

  // ---------------------------------------------------------------------------
  // openReadonlyDocument -- scheme dispatch
  // ---------------------------------------------------------------------------

  private val versionHash = "97fd4c2a755b69b7c66d322eab40b7e5c2ad5d10"

  "openReadonlyDocument" should "return a dataset-typed LakeFSFileDocument for the dataset scheme" in {
    val datasetUri = new URI(s"dataset:///repo/$versionHash/file.txt")
    val doc = DocumentFactory.openReadonlyDocument(datasetUri)
    doc shouldBe a[LakeFSFileDocument]
    doc.asInstanceOf[LakeFSFileDocument].resourceType shouldBe ResourceType.Dataset
    doc.getURI shouldBe datasetUri
  }

  it should "return a model-typed LakeFSFileDocument for the model scheme and parse its URI components" in {
    val modelUri = new URI(s"model:///model-1/$versionHash/weights/model.pt")
    val doc = DocumentFactory.openReadonlyDocument(modelUri)
    doc shouldBe a[LakeFSFileDocument]
    doc.asInstanceOf[LakeFSFileDocument].resourceType shouldBe ResourceType.Model
    doc.getURI shouldBe modelUri

    val resource = doc.asInstanceOf[OnVersionedFileResource]
    resource.getRepositoryName() shouldBe "model-1"
    resource.getVersionHash() shouldBe versionHash
    resource.getFileRelativePath() shouldBe Paths.get("weights", "model.pt").toString
  }

  it should "return a ReadonlyLocalFileDocument for the file scheme" in {
    val tempFile = Files.createTempFile("doc-factory-spec", ".txt")
    try {
      val doc = DocumentFactory.openReadonlyDocument(tempFile.toUri)
      doc shouldBe a[ReadonlyLocalFileDocument]
      doc.getURI shouldBe tempFile.toUri
    } finally {
      Files.deleteIfExists(tempFile)
    }
  }

  it should "reject an unsupported scheme with a descriptive message" in {
    val thrown = intercept[UnsupportedOperationException] {
      DocumentFactory.openReadonlyDocument(new URI("ftp://host/path"))
    }
    thrown.getMessage should include("ftp")
    thrown.getMessage should include("ReadonlyDocument")
  }

  // ---------------------------------------------------------------------------
  // openDocument / createDocument / documentExists -- unsupported schemes
  // ---------------------------------------------------------------------------

  "openDocument" should "return a dataset-typed LakeFSFileDocument and no schema for the dataset scheme" in {
    val datasetUri = new URI(s"dataset:///repo/$versionHash/file.txt")
    val (doc, schemaOpt) = DocumentFactory.openDocument(datasetUri)
    doc shouldBe a[LakeFSFileDocument]
    doc.asInstanceOf[LakeFSFileDocument].resourceType shouldBe ResourceType.Dataset
    schemaOpt shouldBe None
  }

  it should "return a model-typed LakeFSFileDocument and no schema for the model scheme" in {
    val modelUri = new URI(s"model:///model-1/$versionHash/weights/model.pt")
    val (doc, schemaOpt) = DocumentFactory.openDocument(modelUri)
    doc shouldBe a[LakeFSFileDocument]
    doc.asInstanceOf[LakeFSFileDocument].resourceType shouldBe ResourceType.Model
    schemaOpt shouldBe None
  }

  it should "reject an unsupported scheme" in {
    val thrown = intercept[UnsupportedOperationException] {
      DocumentFactory.openDocument(new URI("ftp://host/path"))
    }
    thrown.getMessage should include("opening the document")
  }

  "createDocument" should "reject an unsupported scheme" in {
    val thrown = intercept[UnsupportedOperationException] {
      DocumentFactory.createDocument(
        new URI("file:///tmp/x"),
        Schema().add("v", AttributeType.INTEGER)
      )
    }
    thrown.getMessage should include("creating the document")
  }

  "documentExists" should "reject an unsupported scheme" in {
    val thrown = intercept[UnsupportedOperationException] {
      DocumentFactory.documentExists(new URI("file:///tmp/x"))
    }
    thrown.getMessage should include("checking document existence")
  }

  // ---------------------------------------------------------------------------
  // vfs scheme -- create / open / exists against a local Iceberg catalog
  // ---------------------------------------------------------------------------

  private val vfsSchema: Schema = Schema().add("v", AttributeType.INTEGER)

  private def freshResultURI(opIdPrefix: String = "op"): URI = {
    val base = VFSURIFactory.createPortBaseURI(
      WorkflowIdentity(0),
      ExecutionIdentity(0),
      GlobalPortIdentity(
        PhysicalOpIdentity(
          logicalOpId =
            OperatorIdentity(s"$opIdPrefix-${UUID.randomUUID().toString.replace("-", "")}"),
          layerName = "main"
        ),
        PortIdentity()
      )
    )
    VFSURIFactory.resultURI(base)
  }

  "createDocument" should "create an IcebergDocument for a vfs result URI" in {
    val vfsUri = freshResultURI()
    val doc = DocumentFactory.createDocument(vfsUri, vfsSchema)
    doc shouldBe an[IcebergDocument[_]]
    DocumentFactory.documentExists(vfsUri) shouldBe true
  }

  it should "create a state document for a vfs state URI (STATE namespace arm)" in {
    val base = VFSURIFactory.createPortBaseURI(
      WorkflowIdentity(0),
      ExecutionIdentity(0),
      GlobalPortIdentity(
        PhysicalOpIdentity(
          logicalOpId = OperatorIdentity(s"op-${UUID.randomUUID().toString.replace("-", "")}"),
          layerName = "main"
        ),
        PortIdentity()
      )
    )
    val stateUri = VFSURIFactory.stateURI(base)
    val doc = DocumentFactory.createDocument(stateUri, vfsSchema)
    doc shouldBe an[IcebergDocument[_]]
    DocumentFactory.documentExists(stateUri) shouldBe true
  }

  it should "create + find a document for a warehouse-scoped vfs URI (the /wh/ segment is stripped from the storage key)" in {
    val base = VFSURIFactory.createPortBaseURI(
      WorkflowIdentity(0),
      ExecutionIdentity(0),
      GlobalPortIdentity(
        PhysicalOpIdentity(
          logicalOpId = OperatorIdentity(s"op-${UUID.randomUUID().toString.replace("-", "")}"),
          layerName = "main"
        ),
        PortIdentity()
      ),
      warehouse = Some("wh-test")
    )
    val vfsUri = VFSURIFactory.resultURI(base)
    vfsUri.getPath should startWith("/wh/wh-test/")

    val doc = DocumentFactory.createDocument(vfsUri, vfsSchema)
    doc shouldBe an[IcebergDocument[_]]
    DocumentFactory.documentExists(vfsUri) shouldBe true
  }

  "documentExists" should "report false before creation and true after for a vfs URI" in {
    val vfsUri = freshResultURI()
    DocumentFactory.documentExists(vfsUri) shouldBe false
    DocumentFactory.createDocument(vfsUri, vfsSchema)
    DocumentFactory.documentExists(vfsUri) shouldBe true
  }

  it should "resolve the CONSOLE_MESSAGES namespace" in {
    val consoleUri = VFSURIFactory.createConsoleMessagesURI(
      WorkflowIdentity(0),
      ExecutionIdentity(0),
      OperatorIdentity(s"op-${UUID.randomUUID().toString.replace("-", "")}")
    )
    DocumentFactory.documentExists(consoleUri) shouldBe false
  }

  it should "resolve the RUNTIME_STATISTICS namespace" in {
    val statsUri = VFSURIFactory.createRuntimeStatisticsURI(
      WorkflowIdentity(0),
      ExecutionIdentity(0)
    )
    DocumentFactory.documentExists(statsUri) shouldBe false
  }

  "openDocument" should "open a created vfs document and return its schema" in {
    val vfsUri = freshResultURI()
    DocumentFactory.createDocument(vfsUri, vfsSchema)
    val (doc, schemaOpt) = DocumentFactory.openDocument(vfsUri)
    doc shouldBe an[IcebergDocument[_]]
    schemaOpt shouldBe defined
    schemaOpt.get.getAttributes.map(_.getName) should contain("v")
  }

  // The message names the URI as given: non-ASCII kept, percent escapes not decoded.
  it should "throw a DocumentNotFoundException naming a vfs URI with no backing storage" in {
    Seq("op", "op-café", "op-caf%C3%A9%20x").foreach { prefix =>
      withClue(s"opId prefix $prefix: ") {
        val missing = freshResultURI(prefix)
        val thrown = intercept[DocumentNotFoundException] {
          DocumentFactory.openDocument(missing)
        }
        thrown.getMessage should include("No storage is found")
        thrown.getMessage should include(missing.toString)
        // Callers that catch the type it has always been still match.
        thrown shouldBe an[IllegalArgumentException]
      }
    }
  }

  // ---------------------------------------------------------------------------
  // vfs scheme -- the namespace of a table
  // ---------------------------------------------------------------------------

  private def catalog: Catalog with SupportsNamespaces =
    IcebergCatalogInstance.getInstance().asInstanceOf[Catalog with SupportsNamespaces]

  private def tablesIn(namespace: String): Set[String] =
    catalog.listTables(Namespace.of(namespace)).asScala.map(_.name()).toSet

  /** The URI of one table of each kind that the execution may have. */
  private def urisOfEachKind(eid: Long): Map[VFSResourceType.Value, URI] = {
    val (workflow, execution) = (WorkflowIdentity(7), ExecutionIdentity(eid))
    val operator = OperatorIdentity("op")
    val portBase = VFSURIFactory.createPortBaseURI(
      workflow,
      execution,
      GlobalPortIdentity(PhysicalOpIdentity(operator, "main"), PortIdentity())
    )
    Map(
      VFSResourceType.RESULT -> VFSURIFactory.resultURI(portBase),
      VFSResourceType.STATE -> VFSURIFactory.stateURI(portBase),
      VFSResourceType.CONSOLE_MESSAGES ->
        VFSURIFactory.createConsoleMessagesURI(workflow, execution, operator),
      VFSResourceType.RUNTIME_STATISTICS ->
        VFSURIFactory.createRuntimeStatisticsURI(workflow, execution)
    )
  }

  /**
    * Makes the table at `uri` as it was made before executions had namespaces of their own: with the
    * same name, in the namespace that all executions shared for tables of this kind.
    */
  private def createSharedTable(uri: URI, schema: Schema = vfsSchema): TableIdentifier = {
    val namespace = VFSURIFactory.decodeURI(uri).resourceType match {
      case VFSResourceType.RESULT           => StorageConfig.icebergTableResultNamespace
      case VFSResourceType.STATE            => StorageConfig.icebergTableStateNamespace
      case VFSResourceType.CONSOLE_MESSAGES => StorageConfig.icebergTableConsoleMessagesNamespace
      case VFSResourceType.RUNTIME_STATISTICS =>
        StorageConfig.icebergTableRuntimeStatisticsNamespace
    }
    val name = uri.getPath.stripPrefix("/").replace("/", "_")
    IcebergUtil.createTable(
      catalog,
      namespace,
      name,
      IcebergUtil.toIcebergSchema(schema),
      overrideIfExists = true
    )
    TableIdentifier.of(namespace, name)
  }

  "createDocument" should "create every table of an execution in the namespace of the execution" in {
    val uris = urisOfEachKind(983101)

    uris.values.foreach(DocumentFactory.createDocument(_, vfsSchema))

    // All of them, each under the name its URI gives it, and no table besides.
    tablesIn("execution-983101") shouldBe
      uris.values.map(_.getPath.stripPrefix("/").replace("/", "_")).toSet
  }

  it should "keep the tables of two executions of one workflow apart" in {
    val (first, second) = (urisOfEachKind(983102), urisOfEachKind(983103))

    DocumentFactory.createDocument(first(VFSResourceType.RESULT), vfsSchema)
    DocumentFactory.createDocument(second(VFSResourceType.RESULT), vfsSchema)

    tablesIn("execution-983102") should have size 1
    tablesIn("execution-983103") should have size 1
    tablesIn("execution-983102").intersect(tablesIn("execution-983103")) shouldBe empty
  }

  "openDocument" should "find the tables of an execution made before executions had namespaces" in {
    urisOfEachKind(983104).foreach {
      case (kind, uri) =>
        withClue(s"$kind: ") {
          val table = createSharedTable(uri)

          val (document, schema) = DocumentFactory.openDocument(uri)
          schema shouldBe Some(vfsSchema)

          // The document is the table where it was found, not one in a namespace it never had.
          document.clear()
          catalog.tableExists(table) shouldBe false
          a[DocumentNotFoundException] should be thrownBy DocumentFactory.openDocument(uri)
        }
    }
    catalog.namespaceExists(Namespace.of("execution-983104")) shouldBe false
  }

  it should "look for a table in the namespace of its execution first" in {
    val uri = urisOfEachKind(983105)(VFSResourceType.RESULT)
    createSharedTable(uri, Schema().add("shared", AttributeType.INTEGER))
    DocumentFactory.createDocument(uri, vfsSchema)

    DocumentFactory.openDocument(uri)._2 shouldBe Some(vfsSchema)
  }

  // It is for an execution that makes its tables, and those are only ever in its own namespace.
  "documentExists" should "only look in the namespace of the execution" in {
    val uri = urisOfEachKind(983108)(VFSResourceType.RESULT)
    createSharedTable(uri)
    DocumentFactory.documentExists(uri) shouldBe false

    DocumentFactory.createDocument(uri, vfsSchema)
    DocumentFactory.documentExists(uri) shouldBe true
  }

  "findTable" should "ask the catalog once for a table in the namespace of its execution" in {
    val location =
      DocumentFactory.resolveIcebergLocation(urisOfEachKind(983106)(VFSResourceType.RESULT))
    val table = mock[Table]
    // The mock fails the test on any call but these.
    val newExecution = mock[Catalog]
    (newExecution.loadTable _)
      .expects(TableIdentifier.of("execution-983106", location.storageKey))
      .returning(table)
      .once()

    DocumentFactory.findTable(newExecution, location) shouldBe Some(("execution-983106", table))
  }

  it should "not take a catalog that cannot answer for a table that is not there" in {
    val location =
      DocumentFactory.resolveIcebergLocation(urisOfEachKind(983107)(VFSResourceType.RESULT))
    val unreachable = mock[Catalog]
    (unreachable.loadTable _).expects(*).throwing(new RuntimeException("no answer")).once()

    // Otherwise a table in the shared namespace would be opened in place of the execution's own.
    intercept[RuntimeException](
      DocumentFactory.findTable(unreachable, location)
    ).getMessage shouldBe
      "no answer"
  }
}
