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

import org.apache.texera.amber.core.storage.VFSResourceType._
import org.apache.texera.amber.core.storage.model.{BufferedItemWriter, VirtualDocument}
import org.apache.texera.amber.core.storage.result.ResultSchema
import org.apache.texera.amber.core.tuple.{AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode.SET_DELTA
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI

class ExecutionTablesSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val warehouse = "execution-tables-spec"
  private val wid = WorkflowIdentity(98321)
  private val schema = Schema().add("text", AttributeType.STRING)

  override def beforeAll(): Unit = {
    super.beforeAll()
    LocalHadoopIcebergCatalog.ensure(warehouse)
  }

  private def portOf(operator: String, port: Int = 0): GlobalPortIdentity =
    GlobalPortIdentity(
      PhysicalOpIdentity(OperatorIdentity(operator), "main"),
      PortIdentity(port),
      input = false
    )

  private def baseUriOf(
      eid: ExecutionIdentity,
      port: GlobalPortIdentity,
      wh: Option[String] = None
  ) =
    VFSURIFactory.createPortBaseURI(wid, eid, port, wh)

  /** Makes the table at `uri`, with one commit for each of `commits`, of that many rows. */
  private def tableWith(uri: URI, schema: Schema, commits: Int*): Unit =
    fill(DocumentFactory.createDocument(uri, schema), schema, commits)

  private def fill(document: VirtualDocument[_], schema: Schema, commits: Seq[Int]): Unit = {
    val values =
      schema.getAttributes.map(_.getType match {
        case AttributeType.STRING    => "a value"
        case AttributeType.LONG      => Long.box(1)
        case AttributeType.INTEGER   => Int.box(1)
        case AttributeType.TIMESTAMP => new java.sql.Timestamp(0)
        case other                   => fail(s"no value for $other")
      })
    commits.zipWithIndex.foreach {
      case (rows, commit) =>
        val writer = document.writer(s"writer-$commit").asInstanceOf[BufferedItemWriter[Tuple]]
        writer.open()
        (1 to rows).foreach(_ => writer.putOne(Tuple(schema, values.toArray)))
        writer.close()
    }
  }

  private def bytesOf(uri: URI): Long = DocumentFactory.openDocument(uri)._1.getTotalFileSize

  "The tables of an execution" should "be found with what they hold" in {
    val eid = ExecutionIdentity(1)
    val (first, second) = (portOf("Filter-operator-1"), portOf("Split-operator-1", port = 1))
    val resultOfFirst = VFSURIFactory.resultURI(baseUriOf(eid, first))
    val resultOfSecond = VFSURIFactory.resultURI(baseUriOf(eid, second))
    val statistics = VFSURIFactory.createRuntimeStatisticsURI(wid, eid)
    val console =
      VFSURIFactory.createConsoleMessagesURI(wid, eid, OperatorIdentity("Python_UDF-operator_1"))
    fill(
      DocumentFactory
        .createDocument(resultOfFirst, schema, ExecutionTables.resultProperties(SET_DELTA)),
      schema,
      Seq(3, 4)
    )
    tableWith(resultOfSecond, schema)
    tableWith(statistics, ResultSchema.runtimeStatisticsSchema, 2)
    tableWith(console, ResultSchema.consoleMessagesSchema, 5)
    // Of these, the database keeps no record.
    tableWith(VFSURIFactory.stateURI(baseUriOf(eid, first)), schema, 1)
    ExecutionLogStore.create(VFSURIFactory.createExecutionLogURI(wid, eid))

    ExecutionTables.of(wid, eid, None) should contain theSameElementsAs Seq(
      ExecutionTable(
        RESULT,
        first.serializeAsString,
        resultOfFirst,
        7,
        bytesOf(resultOfFirst),
        Some(SET_DELTA)
      ),
      // A table that nothing was written to is there, too.
      ExecutionTable(RESULT, second.serializeAsString, resultOfSecond, 0, 0),
      ExecutionTable(RUNTIME_STATISTICS, "", statistics, 2, bytesOf(statistics)),
      ExecutionTable(CONSOLE_MESSAGES, "Python_UDF-operator_1", console, 5, bytesOf(console))
    )
    bytesOf(resultOfFirst) should be > 0L
  }

  it should "be looked for in the warehouse of the execution" in {
    val eid = ExecutionIdentity(2)
    val result = VFSURIFactory.resultURI(baseUriOf(eid, portOf("op"), Some(warehouse)))
    tableWith(result, schema, 1)

    ExecutionTables.of(wid, eid, Some(warehouse)).map(table => (table.uri, table.rowCount)) shouldBe
      List((result, 1))
  }

  "An execution that has no namespace" should "have no tables" in {
    ExecutionTables.of(wid, ExecutionIdentity(3), None) shouldBe empty
  }
}
