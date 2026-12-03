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

package org.apache.texera.amber.util

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.texera.amber.core.tuple.{AttributeType, LargeBinary, Schema, Tuple}
import org.apache.texera.amber.util.IcebergUtil.toIcebergSchema
import org.apache.texera.auth.CatalogToken
import org.apache.hadoop.fs.FileSystem
import org.apache.iceberg.catalog.{Catalog, TableIdentifier}
import org.apache.iceberg.data.GenericRecord
import org.apache.iceberg.exceptions.{
  AlreadyExistsException,
  NoSuchNamespaceException,
  NoSuchTableException,
  RESTException
}
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.types.Types
import org.apache.iceberg.{Schema => IcebergSchema}
import org.scalamock.scalatest.MockFactory
import org.scalatest.flatspec.AnyFlatSpec

import java.net.{InetSocketAddress, URI}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.Timestamp
import java.time.{LocalDateTime, ZoneId}
import java.util.TimeZone
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters._

class IcebergUtilSpec extends AnyFlatSpec with MockFactory {

  val texeraSchema: Schema = Schema()
    .add("test-1", AttributeType.INTEGER)
    .add("test-2", AttributeType.LONG)
    .add("test-3", AttributeType.BOOLEAN)
    .add("test-4", AttributeType.DOUBLE)
    .add("test-5", AttributeType.TIMESTAMP)
    .add("test-6", AttributeType.STRING)
    .add("test-7", AttributeType.BINARY)

  val icebergSchema: IcebergSchema = new IcebergSchema(
    List(
      Types.NestedField.optional(1, "test-1", Types.IntegerType.get()),
      Types.NestedField.optional(2, "test-2", Types.LongType.get()),
      Types.NestedField.optional(3, "test-3", Types.BooleanType.get()),
      Types.NestedField.optional(4, "test-4", Types.DoubleType.get()),
      Types.NestedField.optional(5, "test-5", Types.TimestampType.withoutZone()),
      Types.NestedField.optional(6, "test-6", Types.StringType.get()),
      Types.NestedField.optional(7, "test-7", Types.BinaryType.get())
    ).asJava
  )

  /** Converts the tuple of `fields` to a record, checks the record's fields `test-1` to `test-7`
    * against `expected` in order, then converts the record back to the same tuple.
    */
  private def verifyTupleRecordRoundTrip(fields: Array[Any], expected: Any*): Unit = {
    val tuple = Tuple.builder(texeraSchema).addSequentially(fields).build()
    val record = IcebergUtil.toGenericRecord(toIcebergSchema(tuple.schema), tuple)
    assert(expected.size == texeraSchema.getAttributes.size)
    expected.zipWithIndex.foreach {
      case (value, index) =>
        val field = s"test-${index + 1}"
        withClue(s"$field: ")(assert(record.getField(field) == value))
    }
    assert(IcebergUtil.fromRecord(record, texeraSchema) == tuple)
  }

  private def withTempHadoopCatalog(warehousePrefix: String, catalogName: String)(
      run: (HadoopCatalog, Path) => Unit
  ): Unit = {
    val warehouse = Files.createTempDirectory(warehousePrefix)
    val catalog = IcebergUtil.createHadoopCatalog(catalogName, warehouse)
    try run(catalog, warehouse)
    finally catalog.close()
  }

  behavior of "IcebergUtil"

  it should "convert from AttributeType to Iceberg Type correctly" in {
    assert(IcebergUtil.toIcebergType(AttributeType.INTEGER) == Types.IntegerType.get())
    assert(IcebergUtil.toIcebergType(AttributeType.LONG) == Types.LongType.get())
    assert(IcebergUtil.toIcebergType(AttributeType.BOOLEAN) == Types.BooleanType.get())
    assert(IcebergUtil.toIcebergType(AttributeType.DOUBLE) == Types.DoubleType.get())
    assert(IcebergUtil.toIcebergType(AttributeType.TIMESTAMP) == Types.TimestampType.withoutZone())
    assert(IcebergUtil.toIcebergType(AttributeType.STRING) == Types.StringType.get())
    assert(IcebergUtil.toIcebergType(AttributeType.BINARY) == Types.BinaryType.get())
  }

  it should "reject ANY when converting to an Iceberg Type" in {
    val exception = intercept[IllegalArgumentException] {
      IcebergUtil.toIcebergType(AttributeType.ANY)
    }

    assert(exception.getMessage == "ANY type is not supported in Iceberg")
  }

  it should "convert from Iceberg Type to AttributeType correctly" in {
    assert(IcebergUtil.fromIcebergType(Types.IntegerType.get()) == AttributeType.INTEGER)
    assert(IcebergUtil.fromIcebergType(Types.LongType.get()) == AttributeType.LONG)
    assert(IcebergUtil.fromIcebergType(Types.BooleanType.get()) == AttributeType.BOOLEAN)
    assert(IcebergUtil.fromIcebergType(Types.DoubleType.get()) == AttributeType.DOUBLE)
    assert(
      IcebergUtil.fromIcebergType(Types.TimestampType.withoutZone()) == AttributeType.TIMESTAMP
    )
    assert(IcebergUtil.fromIcebergType(Types.StringType.get()) == AttributeType.STRING)
    assert(IcebergUtil.fromIcebergType(Types.BinaryType.get()) == AttributeType.BINARY)
  }

  it should "reject unsupported primitive Iceberg types" in {
    val exception = intercept[IllegalArgumentException] {
      IcebergUtil.fromIcebergType(Types.DateType.get())
    }

    assert(exception.getMessage == "Unsupported Iceberg type: date")
  }

  it should "convert from Texera Schema to Iceberg Schema correctly" in {
    assert(IcebergUtil.toIcebergSchema(texeraSchema).sameSchema(icebergSchema))
  }

  it should "convert from Iceberg Schema to Texera Schema correctly" in {
    assert(IcebergUtil.fromIcebergSchema(icebergSchema) == texeraSchema)
  }

  it should "convert Texera Tuple to Iceberg GenericRecord correctly" in {
    verifyTupleRecordRoundTrip(
      Array(
        Int.box(42),
        Long.box(123456789L),
        Boolean.box(true),
        Double.box(3.14),
        new Timestamp(10000L),
        "hello world",
        Array[Byte](1, 2, 3, 4)
      ),
      42,
      123456789L,
      true,
      3.14,
      new Timestamp(10000L).toLocalDateTime,
      "hello world",
      ByteBuffer.wrap(Array[Byte](1, 2, 3, 4))
    )
  }

  // Los Angeles kept local mean time, -7:52:58, until 1883. A zone with no such
  // history, as UTC has, would let the old conversion pass.
  it should "store a timestamp before 1883 at the wall clock it holds" in {
    val zone = TimeZone.getDefault
    TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"))
    try {
      val schema = Schema().add("ts", AttributeType.TIMESTAMP)
      Seq("1600-06-15 08:30:00", "1677-09-21 00:00:00").foreach { text =>
        val ts = Timestamp.valueOf(text)
        val tuple = Tuple.builder(schema).addSequentially(Array(ts)).build()
        val record = IcebergUtil.toGenericRecord(toIcebergSchema(schema), tuple)
        assert(record.getField("ts") == ts.toLocalDateTime)
        assert(IcebergUtil.fromRecord(record, schema) == tuple)
      }
    } finally TimeZone.setDefault(zone)
  }

  it should "convert Texera Tuple with null values to Iceberg GenericRecord correctly" in {
    verifyTupleRecordRoundTrip(
      Array(
        Int.box(42), // Non-null
        null, // Null Long
        Boolean.box(true), // Non-null
        null, // Null Double
        null, // Null Timestamp
        "hello world", // Non-null String
        null // Null Binary
      ),
      42,
      null,
      true,
      null,
      null,
      "hello world",
      null
    )
  }

  it should "convert a fully null Texera Tuple to Iceberg GenericRecord correctly" in {
    verifyTupleRecordRoundTrip(
      Array(
        null, // Null Integer
        null, // Null Long
        null, // Null Boolean
        null, // Null Double
        null, // Null Timestamp
        null, // Null String
        null // Null Binary
      ),
      null,
      null,
      null,
      null,
      null,
      null,
      null
    )
  }

  it should "convert Iceberg GenericRecord to Texera Tuple correctly" in {
    val record = GenericRecord.create(icebergSchema)
    record.setField("test-1", 42)
    record.setField("test-2", 123456789L)
    record.setField("test-3", true)
    record.setField("test-4", 3.14)
    record.setField(
      "test-5",
      LocalDateTime.ofInstant(new Timestamp(10000L).toInstant, ZoneId.systemDefault())
    )
    record.setField("test-6", "hello world")
    record.setField("test-7", ByteBuffer.wrap(Array[Byte](1, 2, 3, 4)))

    val tuple = IcebergUtil.fromRecord(record, texeraSchema)

    assert(tuple.getField[Integer]("test-1") == 42)
    assert(tuple.getField[Long]("test-2") == 123456789L)
    assert(tuple.getField[Boolean]("test-3") == true)
    assert(tuple.getField[Double]("test-4") == 3.14)
    assert(tuple.getField[Timestamp]("test-5") == new Timestamp(10000L))
    assert(tuple.getField[String]("test-6") == "hello world")
    assert(tuple.getField[Array[Byte]]("test-7") sameElements Array[Byte](1, 2, 3, 4))
  }

  // LARGE_BINARY type tests

  it should "convert LARGE_BINARY type correctly between Texera and Iceberg" in {
    // LARGE_BINARY stored as StringType with field name suffix
    assert(IcebergUtil.toIcebergType(AttributeType.LARGE_BINARY) == Types.StringType.get())
    assert(IcebergUtil.fromIcebergType(Types.StringType.get(), "field") == AttributeType.STRING)
    assert(
      IcebergUtil.fromIcebergType(
        Types.StringType.get(),
        "field__texera_large_binary_ptr"
      ) == AttributeType.LARGE_BINARY
    )
  }

  it should "convert schemas with LARGE_BINARY fields correctly" in {
    val texeraSchema = Schema()
      .add("id", AttributeType.INTEGER)
      .add("large_data", AttributeType.LARGE_BINARY)

    val icebergSchema = IcebergUtil.toIcebergSchema(texeraSchema)

    // LARGE_BINARY field gets encoded name with suffix
    assert(icebergSchema.findField("large_data__texera_large_binary_ptr") != null)
    assert(
      icebergSchema.findField("large_data__texera_large_binary_ptr").`type`() == Types.StringType
        .get()
    )

    // Round-trip preserves schema
    val roundTripSchema = IcebergUtil.fromIcebergSchema(icebergSchema)
    assert(roundTripSchema.getAttribute("large_data").getType == AttributeType.LARGE_BINARY)
  }

  it should "convert tuples with LARGE_BINARY to records and back correctly" in {
    val schema = Schema()
      .add("id", AttributeType.INTEGER)
      .add("large_data", AttributeType.LARGE_BINARY)

    val tuple = Tuple
      .builder(schema)
      .addSequentially(Array(Int.box(42), new LargeBinary("s3://bucket/object/key.data")))
      .build()

    val record = IcebergUtil.toGenericRecord(toIcebergSchema(schema), tuple)

    // LARGE_BINARY stored as URI string with encoded field name
    assert(record.getField("id") == 42)
    assert(record.getField("large_data__texera_large_binary_ptr") == "s3://bucket/object/key.data")

    // Round-trip preserves data
    val roundTripTuple = IcebergUtil.fromRecord(record, schema)
    assert(roundTripTuple == tuple)

    // LargeBinary properties are accessible
    val largeBinary = roundTripTuple.getField[LargeBinary]("large_data")
    assert(largeBinary.getUri == "s3://bucket/object/key.data")
    assert(largeBinary.getBucketName == "bucket")
    assert(largeBinary.getObjectKey == "object/key.data")
  }

  it should "handle null LARGE_BINARY values correctly" in {
    val schema = Schema().add("data", AttributeType.LARGE_BINARY)

    val tupleWithNull = Tuple.builder(schema).addSequentially(Array(null)).build()
    val record = IcebergUtil.toGenericRecord(toIcebergSchema(schema), tupleWithNull)

    assert(record.getField("data__texera_large_binary_ptr") == null)
    assert(IcebergUtil.fromRecord(record, schema) == tupleWithNull)
  }

  it should "handle multiple LARGE_BINARY fields and mixed types correctly" in {
    val schema = Schema()
      .add("int_field", AttributeType.INTEGER)
      .add("large_binary_1", AttributeType.LARGE_BINARY)
      .add("string_field", AttributeType.STRING)
      .add("large_binary_2", AttributeType.LARGE_BINARY)

    val tuple = Tuple
      .builder(schema)
      .addSequentially(
        Array(
          Int.box(123),
          new LargeBinary("s3://bucket1/file1.dat"),
          "normal string",
          null // null LARGE_BINARY
        )
      )
      .build()

    val record = IcebergUtil.toGenericRecord(toIcebergSchema(schema), tuple)

    assert(record.getField("int_field") == 123)
    assert(record.getField("large_binary_1__texera_large_binary_ptr") == "s3://bucket1/file1.dat")
    assert(record.getField("string_field") == "normal string")
    assert(record.getField("large_binary_2__texera_large_binary_ptr") == null)

    assert(IcebergUtil.fromRecord(record, schema) == tuple)
  }

  it should "select WinutilsFreeLocalFileSystem when winutils is unavailable on Windows" in {
    val conf = IcebergUtil.newLocalHadoopConf(useWinutilsFreeLocalFs = true)
    assert(conf.get("fs.file.impl") == classOf[WinutilsFreeLocalFileSystem].getName)
    assert(conf.getBoolean("fs.file.impl.disable.cache", false))
    assert(
      FileSystem.get(URI.create("file:///"), conf).isInstanceOf[WinutilsFreeLocalFileSystem]
    )
  }

  it should "leave the Hadoop configuration untouched when winutils is not needed" in {
    val conf = IcebergUtil.newLocalHadoopConf(useWinutilsFreeLocalFs = false)
    assert(conf.get("fs.file.impl") == null)
    assert(!conf.getBoolean("fs.file.impl.disable.cache", false))
  }

  it should "create and load tables via createHadoopCatalog in a local warehouse on every platform" in {
    withTempHadoopCatalog("iceberg-local-warehouse", "local_test") { (catalog, warehouse) =>
      // On Windows hosts without a winutils.exe installation, this used to fail with
      // "Hadoop bin directory does not exist": Hadoop's default local file system
      // shells out to winutils for chmod on every file/directory creation.
      IcebergUtil.createTable(
        catalog,
        "test_namespace",
        "test_table",
        IcebergUtil.toIcebergSchema(Schema().add("id", AttributeType.INTEGER)),
        overrideIfExists = true
      )

      assert(
        Files.exists(warehouse.resolve("test_namespace").resolve("test_table").resolve("metadata")),
        "table metadata must be written through the local file system"
      )
      assert(IcebergUtil.loadTableMetadata(catalog, "test_namespace", "test_table").nonEmpty)
      assert(IcebergUtil.loadTableMetadata(catalog, "test_namespace", "missing_table").isEmpty)
    }
  }

  it should "reject catalogs that do not support namespaces" in {
    val catalog = mock[Catalog]

    val exception = intercept[IllegalArgumentException] {
      IcebergUtil.createNamespace(catalog, "test_namespace")
    }

    assert(
      exception.getMessage ==
        s"Catalog ${catalog.getClass.getName} does not support namespaces"
    )
  }

  it should "drop and recreate an existing table when override is enabled" in {
    withTempHadoopCatalog("iceberg-override-warehouse", "override_test") { (catalog, _) =>
      val originalSchema = IcebergUtil.toIcebergSchema(Schema().add("id", AttributeType.INTEGER))
      val replacementSchema =
        IcebergUtil.toIcebergSchema(Schema().add("value", AttributeType.STRING))

      IcebergUtil.createTable(
        catalog,
        "test_namespace",
        "test_table",
        originalSchema,
        overrideIfExists = false
      )
      val recreatedTable = IcebergUtil.createTable(
        catalog,
        "test_namespace",
        "test_table",
        replacementSchema,
        overrideIfExists = true
      )

      assert(recreatedTable.schema().sameSchema(replacementSchema))
      assert(
        catalog
          .loadTable(TableIdentifier.of("test_namespace", "test_table"))
          .schema()
          .sameSchema(replacementSchema)
      )
    }
  }

  it should "preserve an existing table when override is disabled" in {
    withTempHadoopCatalog("iceberg-preserve-warehouse", "preserve_test") { (catalog, _) =>
      val originalSchema = IcebergUtil.toIcebergSchema(Schema().add("id", AttributeType.INTEGER))
      val replacementSchema =
        IcebergUtil.toIcebergSchema(Schema().add("value", AttributeType.STRING))

      IcebergUtil.createTable(
        catalog,
        "test_namespace",
        "test_table",
        originalSchema,
        overrideIfExists = false
      )

      intercept[AlreadyExistsException] {
        IcebergUtil.createTable(
          catalog,
          "test_namespace",
          "test_table",
          replacementSchema,
          overrideIfExists = false
        )
      }
      assert(
        catalog
          .loadTable(TableIdentifier.of("test_namespace", "test_table"))
          .schema()
          .sameSchema(originalSchema)
      )
    }
  }

  it should "return None when the table or its namespace does not exist" in {
    val identifier = TableIdentifier.of("test_namespace", "test_table")
    Seq(new NoSuchTableException("no table"), new NoSuchNamespaceException("no namespace"))
      .foreach { missing =>
        val catalog = mock[Catalog]
        (catalog.loadTable _).expects(identifier).throwing(missing)

        assert(IcebergUtil.loadTableMetadata(catalog, "test_namespace", "test_table").isEmpty)
      }
  }

  it should "throw rather than return None when loading table metadata fails" in {
    val catalog = mock[Catalog]
    val identifier = TableIdentifier.of("test_namespace", "test_table")
    (catalog.loadTable _)
      .expects(identifier)
      .throwing(new RuntimeException("catalog unavailable"))

    val error = intercept[RuntimeException] {
      IcebergUtil.loadTableMetadata(catalog, "test_namespace", "test_table")
    }
    assert(error.getMessage == "catalog unavailable")
  }

  /**
    * Runs `test` with the address of a REST catalog that has one warehouse and no table, and with
    * the requests it got so far: the path, and the header that says who is calling.
    */
  private def withStubRestCatalog(
      test: (String, () => Seq[(String, Option[String])]) => Unit
  ): Unit = {
    val requests = new ConcurrentLinkedQueue[(String, Option[String])]
    val server = HttpServer.create(new InetSocketAddress("localhost", 0), 0)
    server.createContext(
      "/catalog",
      (exchange: HttpExchange) => {
        val path = exchange.getRequestURI.getPath.stripPrefix("/catalog")
        requests.add(path -> Option(exchange.getRequestHeaders.getFirst("Authorization")))
        val (status, body) =
          if (path == "/v1/config")
            (200, """{"defaults": {"prefix": "a-warehouse"}, "overrides": {}}""")
          else
            (404, """{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}""")
        val bytes = body.getBytes(StandardCharsets.UTF_8)
        exchange.getResponseHeaders.add("Content-Type", "application/json")
        exchange.sendResponseHeaders(status, bytes.length)
        exchange.getResponseBody.write(bytes)
        exchange.close()
      }
    )
    server.start()
    try test(s"http://localhost:${server.getAddress.getPort}/catalog", () => requests.asScala.toSeq)
    finally server.stop(0)
  }

  it should "sign in to the REST catalog with the token it is given, on every request" in {
    withStubRestCatalog { (uri, requests) =>
      val catalog =
        IcebergUtil.createRestCatalog("test", "texera", Some(CatalogToken("token-of-42")), uri)
      try {
        assert(IcebergUtil.loadTableMetadata(catalog, "execution-42", "a-table").isEmpty)
        // The warehouse's settings and the table, and no attempt to exchange the token for another.
        assert(
          requests() == Seq(
            "/v1/config" -> Some("Bearer token-of-42"),
            "/v1/a-warehouse/namespaces/execution-42/tables/a-table" -> Some("Bearer token-of-42")
          )
        )
      } finally catalog.close()
    }
  }

  it should "not sign in to the REST catalog without a token" in {
    withStubRestCatalog { (uri, requests) =>
      val catalog = IcebergUtil.createRestCatalog("test", "texera", uri = uri)
      try {
        assert(IcebergUtil.loadTableMetadata(catalog, "a-namespace", "a-table").isEmpty)
        assert(requests().map { case (_, authorization) => authorization } == Seq(None, None))
      } finally catalog.close()
    }
  }

  it should "surface RESTException when createRestCatalog cannot reach the REST endpoint" in {
    // Property Map is built before any network call. With or without
    // Lakekeeper reachable, .initialize surfaces a RESTException — the
    // failure is on the server side, not from Map composition.
    intercept[RESTException] {
      IcebergUtil.createRestCatalog("test", "non-existent-warehouse")
    }
  }
}
