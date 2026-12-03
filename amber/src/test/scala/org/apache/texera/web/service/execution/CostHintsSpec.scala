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

package org.apache.texera.web.service.execution

import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.result.ResultSchema
import org.apache.texera.amber.core.storage.{IcebergExecutionNamespaces, VFSURIFactory}
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.storage.ExecutionDocuments
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.web.ExecutionDatabaseTestSupport

import java.net.URI
import java.sql.Timestamp
import java.util.UUID
import scala.collection.mutable

class CostHintsSpec extends DatabaseFlatSpec with ExecutionDatabaseTestSupport {

  private val wid = 8200
  private val otherWid = 8201
  private val uid = 8200
  private val completed = 3.toByte
  private val failed = 4.toByte

  private val namespaces = new IcebergExecutionNamespaces()
  private val withStatistics: mutable.Buffer[ExecutionIdentity] = mutable.Buffer()

  override protected def onBeforeEach(): Unit = {
    insertUser(uid, "cost_hints_spec", "cost_hints_spec@example.com")
    Seq(wid, otherWid).foreach(id => insertWorkflow(id, s"cost_hints_spec_$id"))
  }

  override protected def cleanup(): Unit = {
    withStatistics.foreach(namespaces.drop(_, warehouse = None))
    withStatistics.clear()
    cleanupWorkflowRecords(Seq(wid, otherWid), uids = Seq(uid))
  }

  /** Statistics with a row for each (operator, data nanoseconds, control nanoseconds). */
  private def statistics(rows: (String, Long, Long)*): URI = {
    // Its own execution id, since the specs of this JVM share a catalog.
    val execution = ExecutionIdentity(UUID.randomUUID().getMostSignificantBits & Int.MaxValue)
    val uri =
      VFSURIFactory.createRuntimeStatisticsURI(WorkflowIdentity(wid.toLong), execution)
    withStatistics += execution
    val writer = ExecutionDocuments
      .create(uri, ResultSchema.runtimeStatisticsSchema)
      .asInstanceOf[VirtualDocument[Tuple]]
      .writer("statistics")
    writer.open()
    rows.foreach {
      case (operatorId, data, control) =>
        writer.putOne(
          new Tuple(
            ResultSchema.runtimeStatisticsSchema,
            Array(operatorId, new Timestamp(0), 0L, 0L, 0L, 0L, data, control, 0L, 1, 0)
          )
        )
    }
    writer.close()
    uri
  }

  private def insertExecution(
      status: Byte,
      startedSecondsAgo: Long,
      statistics: Option[URI],
      ofWorkflow: Int = wid
  ): Unit =
    insertWorkflowExecution(
      vid = insertWorkflowVersion(ofWorkflow).getVid,
      uid = uid,
      status = status,
      runtimeStatsUri = statistics.map(_.toString),
      startOffsetMillis = Some(startedSecondsAgo * 1000)
    )

  private def hints: Map[String, Double] = CostHints.load(WorkflowIdentity(wid.toLong))

  "CostHints" should "be the time each operator took, which is the largest in its statistics" in {
    insertExecution(
      completed,
      startedSecondsAgo = 60,
      Some(
        statistics(
          ("scan", 1000000000L, 0L),
          ("udf", 250000000L, 250000000L),
          ("scan", 2000000000L, 500000000L),
          ("udf", 0L, 0L)
        )
      )
    )

    hints shouldBe Map("scan" -> 2.5, "udf" -> 0.5)
  }

  it should "come from the last execution that completed, of any version of the workflow" in {
    insertExecution(completed, startedSecondsAgo = 90, Some(statistics(("old", 1000000000L, 0L))))
    insertExecution(completed, startedSecondsAgo = 60, Some(statistics(("new", 1000000000L, 0L))))
    insertExecution(failed, startedSecondsAgo = 30, Some(statistics(("failed", 1000000000L, 0L))))
    insertExecution(
      completed,
      startedSecondsAgo = 10,
      Some(statistics(("other", 1000000000L, 0L))),
      ofWorkflow = otherWid
    )

    hints shouldBe Map("new" -> 1.0)
  }

  it should "be empty for a workflow that never completed, or that left no statistics" in {
    hints shouldBe empty

    insertExecution(failed, startedSecondsAgo = 60, Some(statistics(("failed", 1L, 0L))))
    hints shouldBe empty

    insertExecution(completed, startedSecondsAgo = 30, None)
    hints shouldBe empty

    insertExecution(completed, startedSecondsAgo = 10, Some(statistics()))
    hints shouldBe empty
  }

  it should "be empty when the statistics cannot be read" in {
    val gone = VFSURIFactory.createRuntimeStatisticsURI(
      WorkflowIdentity(wid.toLong),
      ExecutionIdentity(Int.MaxValue.toLong)
    )
    insertExecution(completed, startedSecondsAgo = 60, Some(gone))
    hints shouldBe empty

    insertExecution(completed, startedSecondsAgo = 30, Some(new URI("not-a-document")))
    hints shouldBe empty
  }

  it should "not be read from a warehouse of a user while those are disabled" in {
    insertExecution(
      completed,
      startedSecondsAgo = 60,
      Some(new URI("vfs:///wh/user-1-1/wid/8200/eid/1/runtimestatistics"))
    )

    hints shouldBe empty
  }
}
