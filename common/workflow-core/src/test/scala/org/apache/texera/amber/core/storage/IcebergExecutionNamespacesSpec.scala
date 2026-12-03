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

import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.CatalogProperties
import org.apache.iceberg.catalog.{Catalog, Namespace, TableIdentifier}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.apache.texera.amber.util.IcebergUtil
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/**
  * [[IcebergExecutionNamespaces]] on a real catalog, in a local folder of its own for each test. What
  * the other catalogs do is in `ExecutionNamespacesIntegrationSpec` of amber.
  */
class IcebergExecutionNamespacesSpec extends AnyFlatSpec with Matchers {

  private val workflow = WorkflowIdentity(7)

  /** A catalog in which a spec can let a call fail, or let something happen around it. */
  private class TestCatalog(val folder: Path) extends HadoopCatalog {
    setConf(new Configuration())
    initialize(
      "execution-namespaces-spec",
      Map(CatalogProperties.WAREHOUSE_LOCATION -> folder.toString).asJava
    )

    var beforeDropNamespace: () => Unit = () => ()
    var failToDrop: Set[String] = Set.empty

    override def dropTable(identifier: TableIdentifier, purge: Boolean): Boolean =
      if (failToDrop(identifier.name())) throw new IllegalStateException(s"cannot drop $identifier")
      else super.dropTable(identifier, purge)

    override def dropNamespace(namespace: Namespace): Boolean = {
      beforeDropNamespace()
      super.dropNamespace(namespace)
    }

    def namespaces: Set[String] = listNamespaces().asScala.map(_.toString).toSet

    def tables(eid: Long): Set[String] =
      listTables(Namespace.of(s"execution-$eid")).asScala.map(_.name()).toSet
  }

  private def withCatalog(test: (TestCatalog, IcebergExecutionNamespaces) => Unit): Unit = {
    val catalog = new TestCatalog(Files.createTempDirectory("execution-namespaces-spec"))
    try test(catalog, new IcebergExecutionNamespaces(_ => catalog, retryDelayMillis = 0))
    finally catalog.close()
  }

  /** The names of the tables of an execution with one operator, by kind. */
  private def tableNames(
      eid: Long,
      operator: OperatorIdentity = OperatorIdentity("op")
  ): Map[VFSResourceType.Value, String] = {
    val execution = ExecutionIdentity(eid)
    val port = VFSURIFactory.createPortBaseURI(
      workflow,
      execution,
      GlobalPortIdentity(PhysicalOpIdentity(operator, "main"), PortIdentity())
    )
    Map(
      VFSResourceType.RESULT -> VFSURIFactory.resultURI(port),
      VFSResourceType.STATE -> VFSURIFactory.stateURI(port),
      VFSResourceType.CONSOLE_MESSAGES ->
        VFSURIFactory.createConsoleMessagesURI(workflow, execution, operator),
      VFSResourceType.RUNTIME_STATISTICS ->
        VFSURIFactory.createRuntimeStatisticsURI(workflow, execution)
    ).view.mapValues(DocumentFactory.resolveIcebergLocation(_).storageKey).toMap
  }

  private def createTable(catalog: Catalog, eid: Long, name: String): Unit =
    IcebergUtil.createTable(
      catalog,
      s"execution-$eid",
      name,
      IcebergUtil.toIcebergSchema(Schema().add("v", AttributeType.INTEGER)),
      overrideIfExists = true
    )

  "create" should "make an empty namespace for the execution" in withCatalog {
    (catalog, namespaces) =>
      namespaces.create(ExecutionIdentity(42), None) shouldBe "execution-42"

      catalog.namespaces shouldBe Set("execution-42")
      catalog.tables(42) shouldBe empty
  }

  it should "keep a namespace that is already there" in withCatalog { (catalog, namespaces) =>
    createTable(catalog, 42, "a_table")

    namespaces.create(ExecutionIdentity(42), None)

    catalog.tables(42) shouldBe Set("a_table")
  }

  "drop" should "drop the namespace of the execution with every table and file in it" in withCatalog {
    (catalog, namespaces) =>
      // Also a table of a kind that this code does not know.
      val names = tableNames(42).values.toSet + "wid_7_eid_42_somethingnew"
      names.foreach(createTable(catalog, 42, _))
      // Their names start alike.
      Seq(4L, 420L).foreach(eid => tableNames(eid).values.foreach(createTable(catalog, eid, _)))

      namespaces.drop(ExecutionIdentity(42), None) shouldBe true

      catalog.namespaces shouldBe Set("execution-4", "execution-420")
      Files.exists(catalog.folder.resolve("execution-42")) shouldBe false
      Seq(4L, 420L).foreach(eid => catalog.tables(eid) shouldBe tableNames(eid).values.toSet)
  }

  it should "say that an execution has no namespace" in withCatalog { (catalog, namespaces) =>
    namespaces.drop(ExecutionIdentity(42), None) shouldBe false

    namespaces.create(ExecutionIdentity(42), None)
    namespaces.drop(ExecutionIdentity(42), None) shouldBe true
    namespaces.drop(ExecutionIdentity(42), None) shouldBe false
    catalog.namespaces shouldBe empty
  }

  it should "also drop a table that the execution makes meanwhile" in withCatalog {
    (catalog, namespaces) =>
      createTable(catalog, 42, "first")
      val late = mutable.Queue("second", "third")
      catalog.beforeDropNamespace =
        () => late.removeHeadOption().foreach(createTable(catalog, 42, _))

      namespaces.drop(ExecutionIdentity(42), None) shouldBe true

      late shouldBe empty
      catalog.namespaces shouldBe empty
  }

  it should "drop what it can, and fail, when a table cannot be dropped" in withCatalog {
    (catalog, namespaces) =>
      val names = tableNames(42)
      names.values.foreach(createTable(catalog, 42, _))
      catalog.failToDrop = Set(names(VFSResourceType.RESULT))

      val failure = intercept[RuntimeException](namespaces.drop(ExecutionIdentity(42), None))

      failure.getMessage should include("execution-42")
      catalog.tables(42) shouldBe catalog.failToDrop
  }

  "dropResults" should "drop what the execution produced and keep its statistics" in withCatalog {
    (catalog, namespaces) =>
      // An operator may have the name of a kind of table.
      Seq("op", "runtimestatistics", "result").foreach(operator =>
        tableNames(42, OperatorIdentity(operator)).values.foreach(createTable(catalog, 42, _))
      )
      createTable(catalog, 42, "wid_7_eid_42_somethingnew")
      tableNames(43).values.foreach(createTable(catalog, 43, _))

      namespaces.dropResults(ExecutionIdentity(42), None) shouldBe true

      catalog.tables(42) shouldBe
        Set(tableNames(42)(VFSResourceType.RUNTIME_STATISTICS), "wid_7_eid_42_somethingnew")
      catalog.tables(43) shouldBe tableNames(43).values.toSet

      // Nothing is left to drop, which is as good.
      namespaces.dropResults(ExecutionIdentity(42), None) shouldBe true
  }

  it should "say that an execution has no namespace" in withCatalog { (catalog, namespaces) =>
    namespaces.dropResults(ExecutionIdentity(42), None) shouldBe false
    catalog.namespaces shouldBe empty
  }

  it should "drop what it can, and fail, when a table cannot be dropped" in withCatalog {
    (catalog, namespaces) =>
      val names = tableNames(42)
      names.values.foreach(createTable(catalog, 42, _))
      catalog.failToDrop = Set(names(VFSResourceType.STATE))

      val failure =
        intercept[IllegalStateException](namespaces.dropResults(ExecutionIdentity(42), None))

      failure.getMessage should include(names(VFSResourceType.STATE))
      catalog.tables(42) shouldBe
        Set(names(VFSResourceType.STATE), names(VFSResourceType.RUNTIME_STATISTICS))
  }

  "every method" should "use the warehouse of the execution" in withCatalog { (catalog, _) =>
    val warehouses = mutable.Buffer[Option[String]]()
    val namespaces = new IcebergExecutionNamespaces(warehouse => {
      warehouses += warehouse
      catalog
    })

    namespaces.create(ExecutionIdentity(42), Some("user-1-1"))
    namespaces.dropResults(ExecutionIdentity(42), Some("user-1-2"))
    namespaces.drop(ExecutionIdentity(42), None)

    warehouses shouldBe Seq(Some("user-1-1"), Some("user-1-2"), None)
  }
}
