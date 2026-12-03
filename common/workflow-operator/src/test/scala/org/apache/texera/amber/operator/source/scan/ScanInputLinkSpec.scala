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

package org.apache.texera.amber.operator.source.scan

import com.sun.net.httpserver.HttpServer
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.{ExampleParquetWriter, GroupWriteSupport}
import org.apache.parquet.schema.MessageTypeParser
import org.apache.texera.amber.core.executor.{
  ExecFactory,
  ExecutorInputs,
  InputFile,
  OpExecWithClassName,
  OperatorInputs,
  SourceOperatorExecutor
}
import org.apache.texera.amber.core.storage.InputLink
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.operator.source.scan.arrow.{ArrowSourceFixtures, ArrowSourceOpDesc}
import org.apache.texera.amber.operator.source.scan.csv.{
  CSVScanSourceOpDesc,
  ParallelCSVScanSourceOpDesc
}
import org.apache.texera.amber.operator.source.scan.csvOld.CSVOldScanSourceOpDesc
import org.apache.texera.amber.operator.source.scan.file.FileScanSourceOpDesc
import org.apache.texera.amber.operator.source.scan.json.JSONLScanSourceOpDesc
import org.apache.texera.amber.operator.source.scan.parquet.ParquetScanSourceOpDesc
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks

import java.io.{File, IOException}
import java.net.{InetSocketAddress, URI}
import java.nio.file.{Files, Path}
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.DurationInt
import scala.util.Using

/**
  * Every scan reads its file through the link in its plan, and asks nobody for anything else: here
  * is only an object store (a server of this JVM), and neither LakeFS nor a database.
  */
class ScanInputLinkSpec
    extends AnyFlatSpec
    with Matchers
    with Eventually
    with BeforeAndAfterAll
    with TableDrivenPropertyChecks {

  private val directory: Path = Files.createTempDirectory("scan-input-link-spec")
  private val requests = new ConcurrentLinkedQueue[String]()
  private val store = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
  private lazy val storeEndpoint = s"http://127.0.0.1:${store.getAddress.getPort}"

  /** Each scan, with its file of two rows. */
  private val scans = Table[String, ScanSourceOpDesc, Path](
    ("scan", "descriptor", "file"),
    ("CSV", new CSVScanSourceOpDesc, write("a.csv", "id,name\n1,Ada\n2,Grace\n")),
    ("parallel CSV", new ParallelCSVScanSourceOpDesc, write("b.csv", "id,name\n1,Ada\n2,Grace\n")),
    ("old CSV", new CSVOldScanSourceOpDesc, write("c.csv", "id,name\n1,Ada\n2,Grace\n")),
    ("JSONL", new JSONLScanSourceOpDesc, write("d.jsonl", "{\"id\":1}\n{\"id\":2}\n")),
    ("Arrow", new ArrowSourceOpDesc, arrow("e.arrow")),
    ("Parquet", new ParquetScanSourceOpDesc, parquet("f.parquet")),
    ("file", new FileScanSourceOpDesc, write("g.txt", "line 1\nline 2\n"))
  )

  private def write(name: String, content: String): Path =
    Files.writeString(directory.resolve(name), content)

  private def arrow(name: String): Path = {
    val file = ArrowSourceFixtures.writeArrowFile(
      Schema(List(new Attribute("id", AttributeType.INTEGER))),
      Seq(Array[Any](1), Array[Any](2))
    )
    Files.move(file.toPath, directory.resolve(name))
  }

  private def parquet(name: String): Path = {
    val messageType = MessageTypeParser.parseMessageType("message m { required int32 id; }")
    val conf = new Configuration()
    GroupWriteSupport.setSchema(messageType, conf)
    val path = directory.resolve(name)
    Using.resource(
      ExampleParquetWriter
        .builder(new HadoopPath(path.toString))
        .withConf(conf)
        .withType(messageType)
        .build()
    ) { writer =>
      Seq(1, 2).foreach { id =>
        writer.write(new SimpleGroupFactory(messageType).newGroup().append("id", id))
      }
    }
    path
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    store.createContext(
      "/",
      exchange =>
        try {
          requests.add(exchange.getRequestURI.toString)
          val bytes =
            Files.readAllBytes(directory.resolve(exchange.getRequestURI.getPath.stripPrefix("/")))
          exchange.sendResponseHeaders(200, bytes.length.toLong)
          exchange.getResponseBody.write(bytes)
        } finally exchange.close()
    )
    store.start()
  }

  override def afterAll(): Unit = {
    store.stop(0)
    directory.toFile.listFiles().foreach(_.delete())
    Files.delete(directory)
    super.afterAll()
  }

  /** The physical op of `desc`, once the name of its file is resolved. */
  private def planOf(desc: ScanSourceOpDesc, file: Path): PhysicalOp = {
    desc.setResolvedFileName(new URI(s"dataset:///dataset-12/97fd4c2a/${file.getFileName}"))
    desc.getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1))
  }

  private def linkTo(file: Path, lastsMs: Long = 60 * 1000): InputLink =
    InputLink(
      s"$storeEndpoint/${file.getFileName}?X-Amz-Signature=5ecr3t",
      System.currentTimeMillis() + lastsMs
    )

  private def linked(op: PhysicalOp, link: InputLink): ExecutorInputs =
    new ExecutorInputs(
      op.inputs
        .copy(files = op.inputs.files.map(_.copy(url = link.url, expiresAtMs = link.expiresAtMs))),
      storeEndpoint
    )

  /** The rows that a worker gets from the executor of `op`. */
  private def execute(op: PhysicalOp, inputs: ExecutorInputs): Seq[Seq[Any]] = {
    val OpExecWithClassName(className, descString) = op.opExecInitInfo: @unchecked
    val exec = ExecFactory
      .newExecFromJavaClassName(className, descString, inputs = inputs)
      .asInstanceOf[SourceOperatorExecutor]
    exec.open()
    try exec.produceTuple().map(_.getFields.toSeq).toList
    finally exec.close()
  }

  // Other suites can have copies in the same folder for a moment, so the specs wait for them to go.
  private def copies: Set[String] =
    new File(System.getProperty("java.io.tmpdir")).list().filter(_.startsWith("inputFile")).toSet

  "Every scan" should "name its file in the plan" in {
    forAll(scans) { (_, desc, file) =>
      planOf(desc, file).inputs.files shouldBe
        Seq(InputFile(s"dataset:///dataset-12/97fd4c2a/${file.getFileName}"))
    }
  }

  it should "read its file through the link in the plan, and leave no copy of it behind" in {
    forAll(scans) { (_, desc, file) =>
      val op = planOf(desc, file)
      val before = copies
      requests.clear()

      execute(op, linked(op, linkTo(file))) should have size 2

      requests should not be empty
      requests.forEach(_ shouldBe s"/${file.getFileName}?X-Amz-Signature=5ecr3t")
      eventually(timeout(5.seconds))((copies -- before) shouldBe empty)
    }
  }

  it should "say why it cannot read its file" in {
    forAll(scans) { (_, desc, file) =>
      val op = planOf(desc, file)
      val name = file.getFileName

      intercept[IllegalStateException](
        execute(op, new ExecutorInputs(op.inputs))
      ).getMessage shouldBe
        s"Cannot read $name: the plan has no link to it."
      intercept[IOException](execute(op, linked(op, linkTo(file, lastsMs = -1)))).getMessage should
        startWith(s"The link to $name expired at ")
      intercept[IllegalArgumentException] {
        execute(
          op,
          linked(op, InputLink("http://127.0.0.1:1/x?X-Amz-Signature=5ecr3t", Long.MaxValue))
        )
      }.getMessage should startWith(s"Cannot read $name: its link does not point to $storeEndpoint")
    }
  }

  "A CSV scan" should "read its file under the limit in the plan" in {
    val file = write("wide.csv", "a,b,c,d,e\n1,2,3,4,5\n")
    val desc = new CSVScanSourceOpDesc
    val op = planOf(desc, file)
    def withLimit(limit: Int) =
      linked(op.withInputs(op.inputs.withCsvParserMaxColumns(limit)), linkTo(file))

    op.inputs.csvParserMaxColumns shouldBe Some(512)
    noException should be thrownBy execute(op, withLimit(5))
    intercept[RuntimeException](execute(op, withLimit(4))).getMessage shouldBe
      "Max columns of 4 exceeded."
  }

  "An operator that reads no file" should "have no inputs" in {
    new text.TextInputSourceOpDesc()
      .getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1))
      .inputs shouldBe OperatorInputs()
  }
}
