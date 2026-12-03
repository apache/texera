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

package org.apache.texera.amber.storage

import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.exceptions.NoSuchNamespaceException
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.util.IcebergUtil
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.util.UUID

class PostgresCatalogSpec extends AnyFlatSpec with Matchers {

  // As Lakekeeper does. An execution that was deleted while it runs must not get its namespace back.
  "the Postgres catalog" should "refuse a table in a namespace that does not exist" in {
    val catalog =
      IcebergUtil.createPostgresCatalog(
        "texera_iceberg",
        Files.createTempDirectory("postgres-spec")
      )
    val namespace = s"postgres-spec-${UUID.randomUUID()}"
    def createTable(): Unit =
      IcebergUtil.createTable(
        catalog,
        namespace,
        "a_table",
        IcebergUtil.toIcebergSchema(Schema().add("v", AttributeType.INTEGER)),
        overrideIfExists = true
      )
    try {
      a[NoSuchNamespaceException] should be thrownBy createTable()
      catalog.namespaceExists(Namespace.of(namespace)) shouldBe false

      IcebergUtil.createNamespace(catalog, namespace)
      createTable()
      catalog.listTables(Namespace.of(namespace)) should have size 1
    } finally {
      catalog.listTables(Namespace.of(namespace)).forEach(table => catalog.dropTable(table, true))
      catalog.dropNamespace(Namespace.of(namespace))
      catalog.close()
    }
  }
}
