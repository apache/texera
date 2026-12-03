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

package org.apache.texera.amber.core.storage.result.iceberg

import org.apache.texera.amber.core.storage.IcebergCatalogInstance
import org.apache.texera.amber.core.storage.LocalHadoopIcebergCatalog
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.tuple.{AttributeType, LargeBinary, Schema, Tuple}
import org.apache.texera.amber.util.IcebergUtil
import org.apache.iceberg.catalog.{Catalog, TableIdentifier}
import org.apache.iceberg.data.Record
import org.apache.iceberg.exceptions.NoSuchTableException
import org.apache.iceberg.io.CloseableIterator
import org.apache.iceberg.{FileScanTask, Table, Schema => IcebergSchema}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Timestamp
import java.util.UUID
import java.util.zip.ZipInputStream
import scala.util.Using

/**
  * Unit-level tests for [[IcebergDocument]] running against a local Hadoop-backed
  * Iceberg catalog (temp `file:/` warehouse) installed into the shared
  * `IcebergCatalogInstance` singleton via [[LocalHadoopIcebergCatalog]].
  *
  * `IcebergDocument` reads its catalog from `IcebergCatalogInstance.getInstance`,
  * so the catalog must be installed before any document access. Each test creates a
  * fresh, uniquely-named table so the read/write/count/clear paths are isolated.
  */
class IcebergDocumentSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val tableNamespace = "iceberg_doc_spec"

  private val amberSchema: Schema = Schema()
    .add("id", AttributeType.INTEGER)
    .add("amount", AttributeType.LONG)
    .add("score", AttributeType.DOUBLE)
    .add("name", AttributeType.STRING)
    .add("ts", AttributeType.TIMESTAMP)

  private val icebergSchema: IcebergSchema = IcebergUtil.toIcebergSchema(amberSchema)

  private val serde: (IcebergSchema, Tuple) => Record = IcebergUtil.toGenericRecord
  private val deserde: (IcebergSchema, Record) => Tuple =
    (schema, record) => IcebergUtil.fromRecord(record, IcebergUtil.fromIcebergSchema(schema))

  override def beforeAll(): Unit = {
    super.beforeAll()
    LocalHadoopIcebergCatalog.ensure()
  }

  private def freshTableName(): String =
    s"tbl_${UUID.randomUUID().toString.replace("-", "")}"

  private def createBackingTable(tableName: String, schema: IcebergSchema = icebergSchema): Unit =
    IcebergUtil.createTable(
      IcebergCatalogInstance.getInstance(namespace = None),
      tableNamespace,
      tableName,
      schema,
      overrideIfExists = true
    )

  /** A document for `tableName`, without creating its table. */
  private def newDocumentHandle(
      tableName: String = freshTableName(),
      schema: IcebergSchema = icebergSchema
  ): IcebergDocument[Tuple] =
    new IcebergDocument[Tuple](tableNamespace, tableName, schema, serde, deserde)

  /** Create the backing table and return a document handle for it. */
  private def newDocument(
      tableName: String = freshTableName(),
      schema: IcebergSchema = icebergSchema
  ): IcebergDocument[Tuple] = {
    createBackingTable(tableName, schema)
    newDocumentHandle(tableName, schema)
  }

  /**
    * A document over a new table holding `rows`. Each range is written in its own writer
    * session, so it becomes one committed file.
    */
  private def newDocumentWith(rows: Range*): IcebergDocument[Tuple] = {
    val doc = newDocument()
    rows.foreach(r => write(doc, r.map(tuple)))
    doc
  }

  private def tuple(id: Int): Tuple =
    Tuple
      .builder(amberSchema)
      .add("id", AttributeType.INTEGER, Int.box(id))
      .add("amount", AttributeType.LONG, Long.box(id.toLong * 100L))
      .add("score", AttributeType.DOUBLE, Double.box(id.toDouble + 0.5))
      .add("name", AttributeType.STRING, s"name-$id")
      .add("ts", AttributeType.TIMESTAMP, new Timestamp(1_600_000_000_000L + id))
      .build()

  /**
    * An [[IcebergDocument]] that counts the Parquet readers it opens and every
    * `close()` call made on them, so a spec can pin reader lifetimes directly
    * instead of inferring them from finalizer warnings.
    */
  private class ReaderCountingDocument(tableName: String)
      extends IcebergDocument[Tuple](tableNamespace, tableName, icebergSchema, serde, deserde) {
    var opens = 0
    var closes = 0

    override protected def openDataFile(
        task: FileScanTask,
        schema: IcebergSchema,
        table: Table
    ): CloseableIterator[Record] = {
      val reader = super.openDataFile(task, schema, table)
      opens += 1
      new CloseableIterator[Record] {
        override def hasNext: Boolean = reader.hasNext
        override def next(): Record = reader.next()
        override def close(): Unit = {
          closes += 1
          reader.close()
        }
      }
    }
  }

  /**
    * A reader-counting document over a new table holding `rows`. Each range is written in
    * its own writer session, so it becomes one committed file.
    */
  private def newCountingDocument(rows: Range*): ReaderCountingDocument = {
    val tableName = freshTableName()
    createBackingTable(tableName)
    val doc = new ReaderCountingDocument(tableName)
    rows.foreach(r => write(doc, r.map(tuple)))
    doc
  }

  /** Write the given tuples through a single writer session (one committed file). */
  private def write(doc: IcebergDocument[Tuple], tuples: Seq[Tuple]): Unit = {
    val writer = doc.writer(UUID.randomUUID().toString)
    writer.open()
    tuples.foreach(writer.putOne)
    writer.close()
  }

  private def idsOf(tuples: Iterator[Tuple]): List[Int] =
    tuples.toList.map(_.getField[Int]("id"))

  "IcebergDocument" should "resolve the table location through getURI for an existing table" in {
    val doc = newDocument()
    // getURI loads the table metadata and wraps table.location() in URI.create.
    // On a local `file:/` warehouse the location string carries the table name.
    // On Windows the warehouse resolves to a raw `C:\...` path that URI.create
    // rejects; in that case the method still executes its whole body (metadata
    // load + location() + URI.create) before throwing, so it still pins the
    // existing-table branch. The IllegalArgumentException escape is therefore
    // allowed ONLY on Windows — elsewhere getURI must return a valid URI.
    val isWindows = System.getProperty("os.name").toLowerCase.contains("win")
    try {
      doc.getURI.toString should include(doc.tableName)
    } catch {
      case _: IllegalArgumentException if isWindows => succeed
    }
  }

  it should "throw NoSuchTableException from getURI when the table does not exist" in {
    val doc = newDocumentHandle()
    intercept[NoSuchTableException] {
      doc.getURI
    }
  }

  it should "return count 0 for a freshly created, empty table" in {
    val doc = newDocument()
    doc.getCount shouldBe 0L
    doc.get().hasNext shouldBe false
  }

  it should "return count 0 for a table that was never created" in {
    newDocumentHandle().getCount shouldBe 0L
  }

  it should "count and read back all written records" in {
    val doc = newDocumentWith(0 until 10)

    doc.getCount shouldBe 10L
    val read = idsOf(doc.get())
    read should have size 10
    read.toSet shouldBe (0 until 10).toSet
  }

  it should "read records in file-sequence order within a single committed file" in {
    val doc = newDocumentWith(0 until 6)

    idsOf(doc.get()) shouldBe (0 until 6).toList
  }

  it should "return only the requested range via getRange" in {
    val doc = newDocumentWith(0 until 10)

    idsOf(doc.getRange(2, 5)) shouldBe List(2, 3, 4)
  }

  it should "return records from an offset (inclusive) via getAfter" in {
    val doc = newDocumentWith(0 until 5)

    idsOf(doc.getAfter(3)) shouldBe List(3, 4)
  }

  it should "project only the requested columns via getRange" in {
    val doc = newDocumentWith(0 until 4)

    idsOf(doc.getRange(0, 4, Some(Seq("id")))) shouldBe List(0, 1, 2, 3)
  }

  /** A document over a new table of an `id` and a LARGE_BINARY `image`, holding `ids`. */
  private def documentWithImages(ids: Seq[Int]): IcebergDocument[Tuple] = {
    val schema = Schema().add("id", AttributeType.INTEGER).add("image", AttributeType.LARGE_BINARY)
    val doc = newDocument(schema = IcebergUtil.toIcebergSchema(schema))
    write(
      doc,
      ids.map(id =>
        Tuple
          .builder(schema)
          .addSequentially(Array(Int.box(id), new LargeBinary(s"s3://bucket/image-$id.png")))
          .build()
      )
    )
    doc
  }

  it should "page a LARGE_BINARY column by its attribute name" in {
    // Both result readers page by the attribute names of the result's schema.
    val page = documentWithImages(1 to 2).getRange(0, 2, Some(Seq("id", "image"))).toList
    page.map(_.getSchema.getAttributeNames) shouldBe List.fill(2)(List("id", "image"))
    page.head.getField[LargeBinary]("image").getUri shouldBe "s3://bucket/image-1.png"
  }

  it should "key a LARGE_BINARY column's statistics by its attribute name" in {
    documentWithImages(1 to 2).getTableStatistics.keySet shouldBe Set("id", "image")
  }

  it should "read incrementally across multiple committed files" in {
    val doc = newDocumentWith(0 until 5, 5 until 10)

    doc.getCount shouldBe 10L
    idsOf(doc.get()).toSet shouldBe (0 until 10).toSet
  }

  it should "throw NoSuchElementException when advancing an exhausted iterator" in {
    val doc = newDocumentWith(1 to 1)
    val it = doc.get()
    it.next()
    it.hasNext shouldBe false
    intercept[NoSuchElementException] {
      it.next()
    }
  }

  it should "open no reader when an iterator is only probed with hasNext" in {
    val doc = newCountingDocument(0 until 5)

    doc.get().hasNext shouldBe true
    doc.getRange(1, 3).hasNext shouldBe true
    doc.getAfter(2).hasNext shouldBe true
    doc.get().nonEmpty shouldBe true
    doc.get().isEmpty shouldBe false

    doc.opens shouldBe 0
    doc.closes shouldBe 0
  }

  it should "close the reader exactly once when the final getRange element is consumed" in {
    val doc = newCountingDocument(0 until 5)

    val it = doc.getRange(0, 2)
    it.next().getField[Int]("id") shouldBe 0
    doc.opens shouldBe 1
    doc.closes shouldBe 0

    // The last in-range record releases the reader at once, with no further
    // hasNext call, even though the file still holds unread records.
    it.next().getField[Int]("id") shouldBe 1
    doc.closes shouldBe 1

    // Later calls see the limit and do not close the reader a second time.
    it.hasNext shouldBe false
    it.hasNext shouldBe false
    doc.opens shouldBe 1
    doc.closes shouldBe 1
  }

  it should "close the reader when a getRange result is collected with toList" in {
    val doc = newCountingDocument(0 until 10)

    idsOf(doc.getRange(2, 5)) shouldBe List(2, 3, 4)
    doc.opens shouldBe 1
    doc.closes shouldBe 1
  }

  it should "open and close one reader per file on a full read across files" in {
    val doc = newCountingDocument(0 until 3, 3 until 6)

    idsOf(doc.get()).toSet shouldBe (0 until 6).toSet
    doc.opens shouldBe 2
    doc.closes shouldBe 2
  }

  it should "skip whole files by metadata without opening them" in {
    val doc = newCountingDocument(0 until 3, 3 until 6)

    idsOf(doc.getAfter(4)) shouldBe List(4, 5)
    doc.opens shouldBe 1
    doc.closes shouldBe 1
  }

  it should "compute per-field statistics for numeric, string and timestamp columns" in {
    val doc = newDocumentWith(1 to 5)

    val stats = doc.getTableStatistics
    stats.keySet should contain allOf ("id", "amount", "score", "name", "ts")

    // Numeric fields expose min/max plus a not-null count.
    stats("id")("min").asInstanceOf[Double] shouldBe 1.0
    stats("id")("max").asInstanceOf[Double] shouldBe 5.0
    stats("id")("not_null_count").asInstanceOf[Long] shouldBe 5L
    stats("amount")("min").asInstanceOf[Double] shouldBe 100.0
    stats("amount")("max").asInstanceOf[Double] shouldBe 500.0
    stats("score")("max").asInstanceOf[Double] shouldBe 5.5

    // String field only carries the not-null count (no min/max keys).
    stats("name")("not_null_count").asInstanceOf[Long] shouldBe 5L
    stats("name").contains("min") shouldBe false

    // Timestamp field exposes min/max as ISO local-date strings.
    stats("ts") should contain key "min"
    stats("ts") should contain key "max"
  }

  it should "report no min or max for a column no data file bounds, as in an empty result" in {
    val stats = newDocument().getTableStatistics
    Seq("id", "amount", "score", "ts").foreach { field =>
      stats(field) shouldBe Map("not_null_count" -> 0L)
    }
  }

  it should "take a column's min and max only from the data files that bound it" in {
    val doc = newDocument()
    // One file whose scores are all null, so it bounds every column but that one.
    write(
      doc,
      (1 to 3).map { id =>
        Tuple
          .builder(amberSchema)
          .addSequentially(
            Array(
              Int.box(id),
              Long.box(id * 100L),
              null,
              s"name-$id",
              new Timestamp(1_600_000_000_000L + id)
            )
          )
          .build()
      }
    )
    doc.getTableStatistics("score") shouldBe Map("not_null_count" -> 0L)

    write(doc, (4 to 5).map(tuple))
    val stats = doc.getTableStatistics
    stats("score")("min") shouldBe 4.5
    stats("score")("max") shouldBe 5.5
    stats("id")("min") shouldBe 1.0
    stats("id")("max") shouldBe 5.0
  }

  it should "throw NoSuchTableException from getTableStatistics when the table is missing" in {
    val doc = newDocumentHandle()
    intercept[NoSuchTableException] {
      doc.getTableStatistics
    }
  }

  it should "report a positive total file size after writes and throw when missing" in {
    val doc = newDocumentWith(0 until 8)
    doc.getTotalFileSize should be > 0L

    val missing = newDocumentHandle()
    intercept[NoSuchTableException] {
      missing.getTotalFileSize
    }
  }

  it should "expose an empty stream for an empty table via asInputStream" in {
    val doc = newDocument()
    Using.resource(doc.asInputStream())(_.readAllBytes() shouldBe empty)
  }

  it should "expose written rows as a non-empty ZIP archive via asInputStream" in {
    val doc = newDocumentWith(0 until 3)

    Using.resource(doc.asInputStream()) { stream =>
      val bytes = stream.readAllBytes()
      bytes.length should be > 0
      // ZIP local-file-header magic bytes: 0x50 0x4B ("PK").
      bytes(0) shouldBe 0x50.toByte
      bytes(1) shouldBe 0x4b.toByte
    }

    // The archive should carry at least one .parquet entry, named by its zero-padded index.
    Using.resource(new ZipInputStream(doc.asInputStream())) { zip =>
      val entry = zip.getNextEntry
      entry should not be null
      entry.getName shouldBe "part-00000.parquet"
    }
  }

  it should "drop the table on clear so it no longer exists and counts as empty" in {
    val doc = newDocumentWith(0 until 4)
    doc.getCount shouldBe 4L

    doc.clear()

    IcebergCatalogInstance
      .getInstance(namespace = None)
      .tableExists(TableIdentifier.of(tableNamespace, doc.tableName)) shouldBe false
    doc.getCount shouldBe 0L
  }

  it should "be a no-op when clearing a table that does not exist" in {
    noException should be thrownBy newDocumentHandle().clear()
  }

  it should "expose the constructed table identity and behave as a VirtualDocument" in {
    val name = freshTableName()
    val doc: VirtualDocument[Tuple] = newDocument(name)
    doc.asInstanceOf[IcebergDocument[Tuple]].tableNamespace shouldBe tableNamespace
    doc.asInstanceOf[IcebergDocument[Tuple]].tableName shouldBe name
  }

  /**
    * A document of `tableName` that reads through `through`. It overrides its catalog rather than
    * replacing a shared one: outside `rest`, every warehouse shares one entry.
    */
  private def documentThrough(through: Catalog, tableName: String): IcebergDocument[Tuple] =
    new IcebergDocument[Tuple](tableNamespace, tableName, icebergSchema, serde, deserde) {
      override def catalog: Catalog = through
    }

  /**
    * Writes `rows` rows, and returns a document that reads them through a catalog which lets
    * `succeeding` `loadTable` calls through before it fails.
    */
  private def documentOnFailingCatalog(rows: Int, succeeding: Int): IcebergDocument[Tuple] = {
    val tableName = freshTableName()
    write(newDocument(tableName), (0 until rows).map(tuple))
    documentThrough(
      new FailingCatalog(IcebergCatalogInstance.getInstance(namespace = None), succeeding),
      tableName
    )
  }

  it should "throw rather than count 0 rows when its catalog is unavailable" in {
    val error = intercept[RuntimeException](documentOnFailingCatalog(3, 0).getCount)
    error.getMessage shouldBe "catalog unavailable"
  }

  it should "throw rather than read as empty when its catalog is unavailable" in {
    val error = intercept[RuntimeException](documentOnFailingCatalog(3, 0).get().toList)
    error.getMessage shouldBe "catalog unavailable"
  }

  it should "keep the rows it has read when its catalog fails while it looks for newer ones" in {
    // The first call resolves the table; the second is the look for files committed since, made
    // once every row of that snapshot has been returned.
    documentOnFailingCatalog(3, 1).get().toList should have size 3
  }

  it should "re-resolve its catalog on every seek, keeping a polling reader's entry live" in {
    // #7290 review: a reader that refreshed a pinned Table never touched the catalog
    // cache again, so a long poll looked idle -- expiry could close the catalog under
    // it. Per-seek re-resolution touches the cache at iterator construction AND every
    // seek; the pinned-refresh implementation stopped at the construction touch.
    val tableName = freshTableName()
    write(newDocument(tableName), (1 to 3).map(tuple))
    val counting = new CountingCatalog(IcebergCatalogInstance.getInstance(namespace = None))

    documentThrough(counting, tableName).get().toList should have size 3

    // Exactly the construction-time seek and the final exhausted-files seek resolve
    // through the catalog: the pinned-refresh implementation touched it only once,
    // and an eager constructor-time load would add a wasted third round trip.
    counting.loadTableCalls.get() shouldBe 2
  }
}
