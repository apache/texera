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

import org.apache.iceberg.Table
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.result.iceberg.FailingCatalog
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

object ExecutionLogStoreSpec {
  // Shared by the specs of one JVM, whose tables are all in one catalog.
  private val nextExecutionId = new AtomicLong(1)
}

class ExecutionLogStoreSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val warehouse = "execution-log-spec"

  override def beforeAll(): Unit = {
    super.beforeAll()
    LocalHadoopIcebergCatalog.ensure(warehouse)
  }

  private def freshLogUri(warehouse: Option[String] = None): URI =
    VFSURIFactory.createExecutionLogURI(
      WorkflowIdentity(9832),
      ExecutionIdentity(ExecutionLogStoreSpec.nextExecutionId.getAndIncrement()),
      warehouse
    )

  private def createdLog(warehouse: Option[String] = None): URI = {
    val uri = freshLogUri(warehouse)
    ExecutionLogStore.create(uri)
    uri
  }

  private def tableOf(uri: URI): Table = DocumentFactory.loadTable(uri).get

  private def snapshotCount(uri: URI): Int = tableOf(uri).snapshots().asScala.size

  /** The rows of the log, read as those of any other document. */
  private def rowsOf(uri: URI): List[ExecutionLogEntry] =
    DocumentFactory
      .openDocument(uri)
      ._1
      .asInstanceOf[VirtualDocument[Tuple]]
      .get()
      .map(row => ExecutionLogEntry(row.getField[Long]("timeMs"), row.getField[String]("status")))
      .toList

  private val ready = ExecutionLogEntry(1000, "READY")
  private val running = ExecutionLogEntry(2000, "RUNNING")
  private val completed = ExecutionLogEntry(3000, "COMPLETED")

  "A new log" should "have no status and no sign of life yet" in {
    val uri = createdLog()

    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(None, 0))
    rowsOf(uri) shouldBe empty
  }

  it should "replace what an earlier database left at the same place" in {
    val uri = createdLog()
    ExecutionLogStore.append(uri, Seq(ready, completed), nowMs = 3000)

    ExecutionLogStore.create(uri)

    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(None, 0))
    rowsOf(uri) shouldBe empty
  }

  "append" should "add a row for each change of the status, and repeat the last one in the head" in {
    val uri = createdLog()

    ExecutionLogStore.append(uri, Seq(ready), nowMs = 1001)
    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(Some(ready), 1001))

    ExecutionLogStore.append(uri, Seq(running, completed), nowMs = 3001)
    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(Some(completed), 3001))
    rowsOf(uri) shouldBe List(ready, running, completed)
  }

  it should "change the rows and the head in one commit" in {
    val uri = createdLog()
    val versionsBefore = versionsOf(uri).size

    ExecutionLogStore.append(uri, Seq(ready, running), nowMs = 2000)

    versionsOf(uri) should have size versionsBefore + 1
    snapshotCount(uri) shouldBe 1
  }

  it should "refuse an append of nothing" in {
    val uri = createdLog()
    an[IllegalArgumentException] should be thrownBy ExecutionLogStore.append(uri, Nil, nowMs = 1)
  }

  "signOfLife" should "move the time of the last sign of life and nothing else" in {
    val uri = createdLog()
    ExecutionLogStore.append(uri, Seq(running), nowMs = 2000)

    ExecutionLogStore.signOfLife(uri, nowMs = 32000)

    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(Some(running), 32000))
    rowsOf(uri) shouldBe List(running)
    // An execution of a day shows a few thousand signs of life: none of them may add a file that
    // readers of the log have to go through.
    snapshotCount(uri) shouldBe 1
  }

  it should "not leave a file for each time" in {
    val uri = createdLog()
    ExecutionLogStore.append(uri, Seq(running), nowMs = 2000)

    (1 to 30).foreach(second => ExecutionLogStore.signOfLife(uri, nowMs = 2000 + second * 1000))

    versionsOf(uri) should have size 11
    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(Some(running), 32000))
    rowsOf(uri) shouldBe List(running)
  }

  "A check whether the log can be written" should "not change what it says" in {
    val uri = createdLog()
    ExecutionLogStore.append(uri, Seq(running), nowMs = 2000)
    val versionsBefore = versionsOf(uri).size

    ExecutionLogStore.requireWritable(uri, nowMs = 90000)

    versionsOf(uri) should have size versionsBefore + 1
    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(Some(running), 2000))
    rowsOf(uri) shouldBe List(running)
  }

  it should "fail when the files of the log cannot be written, although it can be read" in {
    val uri = createdLog()
    ExecutionLogStore.append(uri, Seq(running), nowMs = 2000)
    val metadata = metadataOf(uri).toFile
    assume(metadata.setWritable(false))
    try {
      assume(!Files.isWritable(metadata.toPath), "this user may write everywhere")
      a[RuntimeException] should be thrownBy ExecutionLogStore.requireWritable(uri, nowMs = 90000)
      ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(Some(running), 2000))
    } finally metadata.setWritable(true)
  }

  "A log in a user's warehouse" should "be written and read there" in {
    val uri = createdLog(Some(warehouse))
    uri.toString should startWith(s"vfs:///wh/$warehouse/wid/9832/eid/")

    ExecutionLogStore.append(uri, Seq(running), nowMs = 2000)

    ExecutionLogStore.head(uri) shouldBe Some(ExecutionLogHead(Some(running), 2000))
    rowsOf(uri) shouldBe List(running)
  }

  "A log that does not exist" should "have no head" in {
    ExecutionLogStore.head(freshLogUri()) shouldBe None
  }

  it should "not be made by a write, since it was deleted with its execution" in {
    val uri = freshLogUri()
    a[DocumentNotFoundException] should be thrownBy
      ExecutionLogStore.append(uri, Seq(ready), nowMs = 1000)
    a[DocumentNotFoundException] should be thrownBy ExecutionLogStore.signOfLife(uri, nowMs = 1000)
    ExecutionLogStore.head(uri) shouldBe None
  }

  "A catalog that cannot answer" should "fail a read, and not be taken for a log that does not exist" in {
    val unavailable = "execution-log-spec-unavailable"
    IcebergCatalogInstance
      .replaceInstance(new FailingCatalog(null, succeeding = 0), Some(unavailable))
    val uri = freshLogUri(Some(unavailable))

    the[RuntimeException] thrownBy ExecutionLogStore.head(uri) should
      have message "catalog unavailable"
  }

  /** The folder with the metadata of the table, which each commit writes to. */
  private def metadataOf(uri: URI): Path =
    Path.of(URI.create(tableOf(uri).location()).getPath, "metadata")

  /** The files with the versions of the table: each commit makes one. */
  private def versionsOf(uri: URI): Seq[String] = {
    val files = Files.list(metadataOf(uri))
    try files
      .iterator()
      .asScala
      .map(_.getFileName.toString)
      .filter(_.matches("v\\d+\\.metadata\\.json"))
      .toSeq
    finally files.close()
  }
}
