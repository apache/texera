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

package org.apache.texera.web.service

import com.fasterxml.jackson.databind.node.ObjectNode
import io.reactivex.rxjava3.disposables.Disposable
import org.apache.pekko.actor.{ActorSystem, Cancellable}
import org.apache.texera.amber.core.executor.OpExecInitInfo
import org.apache.texera.amber.core.storage.model.BufferedItemWriter
import org.apache.texera.amber.core.storage.result.{OperatorResultMetadata, WorkflowResultStore}
import org.apache.texera.amber.core.storage.{VFSURIFactory, WarehouseUnavailableException}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema, Tuple}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode
import org.apache.texera.amber.core.workflow.{
  GlobalPortIdentity,
  OutputPort,
  PhysicalOp,
  PhysicalPlan,
  PortIdentity,
  WorkflowContext
}
import org.apache.texera.amber.engine.architecture.coordinator.{
  CoordinatorConfig,
  ExecutionStateUpdate,
  FatalError,
  OperatorPortResultUriAvailable
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.storage.ExecutionDocuments
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.web.model.websocket.event.{
  PaginatedResultEvent,
  TexeraWebSocketEvent,
  WebResultUpdateEvent
}
import org.apache.texera.web.model.websocket.request.ResultPaginationRequest
import org.apache.texera.web.service.ExecutionResultService.{
  PaginationMode,
  SetDeltaMode,
  SetSnapshotMode,
  WebDataUpdate,
  WebPaginationUpdate
}
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import java.net.URI
import java.util.concurrent.atomic.AtomicLong
import scala.collection.immutable.ListMap
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag
import java.util.UUID
import scala.concurrent.Await
import scala.concurrent.duration.DurationInt

/**
  * The results of an execution, as the computing unit that holds it serves them: from where its engine
  * reported them, without a database.
  */
class ExecutionResultServiceSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with BeforeAndAfterEach {

  // Fixed (not random) so a failure replays identically.
  private val testWid: Integer = 9001

  // The executions of the suite's tests, each with an id of its own: its result tables are
  // named after the workflow, the execution and the operator.
  private val executionIds = new AtomicLong(0)

  /** The execution a test made last, which `paginate` asks for a page. */
  private var latestExecution: Option[ExecutionIdentity] = None

  // AmberClient needs an ActorSystem to host its ClientActor. A bare one is enough:
  // the client is constructed over an empty PhysicalPlan, so its InitializeRequest
  // completes without an engine, and the subclass below never sends anything to it.
  private var system: ActorSystem = _

  override protected def beforeAll(): Unit = {
    // Suffixed so two ActorSystems can never contend for the same name if this spec is ever run
    // alongside another in one JVM.
    system = ActorSystem(s"ExecutionResultServiceSpec-${UUID.randomUUID()}")
  }

  override protected def afterAll(): Unit = {
    // terminate() is asynchronous; without the await the JVM can move on while the dispatcher
    // threads are still running, which is how this kind of fixture starts hanging.
    Await.ready(system.terminate(), 30.seconds)
  }

  /** Every ResultEvents subscription made during a test, disposed when that test ends. */
  private val openObservers = mutable.ArrayBuffer.empty[Disposable]

  /** The results a test stored, by execution: what the engine of the execution reports. */
  private val storedResults =
    mutable.Map.empty[ExecutionIdentity, mutable.ArrayBuffer[(GlobalPortIdentity, URI)]]

  override protected def afterEach(): Unit = {
    openObservers.foreach(_.dispose())
    openObservers.clear()
    storedResults.clear()
    latestExecution = None
  }

  "WebOutputMode serialization" should "tag each mode with its discriminator" in {
    objectMapper
      .valueToTree[ObjectNode](PaginationMode())
      .get("type")
      .asText() shouldBe "PaginationMode"
    objectMapper
      .valueToTree[ObjectNode](SetSnapshotMode())
      .get("type")
      .asText() shouldBe "SetSnapshotMode"
    objectMapper
      .valueToTree[ObjectNode](SetDeltaMode())
      .get("type")
      .asText() shouldBe "SetDeltaMode"
  }

  "WebPaginationUpdate serialization" should "carry the total count, dirty pages, and mode discriminator" in {
    val json =
      objectMapper.valueToTree[ObjectNode](WebPaginationUpdate(PaginationMode(), 7L, List(1, 3)))
    json.get("mode").get("type").asText() shouldBe "PaginationMode"
    json.get("totalNumTuples").asLong() shouldBe 7L
    json.get("dirtyPageIndices").elements().asScala.map(_.asInt()).toList shouldBe List(1, 3)
  }

  "WebDataUpdate serialization" should "carry the mode discriminator and the table rows" in {
    val row = objectMapper.createObjectNode()
    row.put("k", "v")
    val json = objectMapper.valueToTree[ObjectNode](WebDataUpdate(SetSnapshotMode(), List(row)))
    json.get("mode").get("type").asText() shouldBe "SetSnapshotMode"
    val table = json.get("table")
    table.size() shouldBe 1
    table.get(0).get("k").asText() shouldBe "v"
  }

  // ==========================================================================
  // The service instance: handleResultPagination, and the callbacks / result
  // diff handler that attachToExecution wires up.
  //
  // Two seams make this reachable without an engine:
  //   * `client` is a parameter of attachToExecution and `registerCallback` is
  //     overridable, so `RecordingAmberClient` captures the callbacks the
  //     service registers and each test fires one directly.
  //   * the result-polling `Cancellable` is created by AmberRuntime's scheduler
  //     once the execution reaches RUNNING. AmberRuntime holds its ActorSystem
  //     in a private var that only a started pekko cluster fills in, so the
  //     service's own private field is set directly (`setPollingCancellable`)
  //     to reproduce the post-RUNNING state, in which the terminal-state,
  //     fatal-error and re-attach paths have a poll to stop. Nothing global is
  //     mutated, and no RUNNING state is ever pushed through the metadata store.
  //
  // The result documents are real Iceberg tables. Their storage key is derived
  // from the URI path, and creating one overwrites whatever is already there, so
  // every logical operator id below carries an `erss-` prefix that is unique in
  // the repository -- sbt runs amber suites in parallel inside one JVM.
  // ==========================================================================

  private val paginationRequest =
    ResultPaginationRequest(requestID = "req-1", operatorID = "", pageIndex = 1, pageSize = 3)

  "handleResultPagination" should "return the rows of the requested page" in {
    val executionId = newExecution()
    val schema = new Schema(
      List(new Attribute("id", AttributeType.INTEGER), new Attribute("label", AttributeType.STRING))
    )
    storeResult(
      executionId,
      "erss-page-rows",
      schema,
      (0 until 7).map(i =>
        Tuple
          .builder(schema)
          .add("id", AttributeType.INTEGER, i)
          .add("label", AttributeType.STRING, s"row-$i")
          .build()
      )
    )

    val event = paginate(
      paginationRequest.copy(operatorID = "erss-page-rows", pageIndex = 2, pageSize = 3)
    )

    // Page 2 of size 3 is the half-open range [3, 6): both the `pageSize *
    // (pageIndex - 1)` origin and the `from + pageSize` bound are pinned by the
    // exact id list, which shifts under an off-by-one on either end.
    event.table.map(_.get("id").asInt()) shouldBe List(3, 4, 5)
    event.table.map(_.get("label").asText()) shouldBe List("row-3", "row-4", "row-5")
    // The request fields are echoed back so the frontend can match the reply to
    // the outstanding page request.
    event.requestID shouldBe "req-1"
    event.operatorID shouldBe "erss-page-rows"
    event.pageIndex shouldBe 2
    event.schema.map(_.getName) shouldBe List("id", "label")
  }

  it should "clamp the last page to the rows that exist" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    storeResult(
      executionId,
      "erss-page-rows",
      schema,
      (0 until 7).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )

    val event = paginate(
      paginationRequest.copy(operatorID = "erss-page-rows", pageIndex = 3, pageSize = 3)
    )

    event.table.map(_.get("id").asInt()) shouldBe List(6)
  }

  it should "return an empty page with the stored schema past the end of the result" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    storeResult(
      executionId,
      "erss-page-rows",
      schema,
      (0 until 7).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )

    val event = paginate(
      paginationRequest.copy(operatorID = "erss-page-rows", pageIndex = 4, pageSize = 3)
    )

    event.table shouldBe empty
    event.schema.map(_.getName) shouldBe List("id")
  }

  it should "report the stored columns of a result with no rows" in {
    val executionId = newExecution()
    val schema = new Schema(
      List(new Attribute("id", AttributeType.INTEGER), new Attribute("label", AttributeType.STRING))
    )
    storeResult(executionId, "erss-no-rows", schema, List.empty)

    val event = paginate(paginationRequest.copy(operatorID = "erss-no-rows"))

    event.table shouldBe empty
    event.schema.map(a => (a.getName, a.getType)) shouldBe
      List(("id", AttributeType.INTEGER), ("label", AttributeType.STRING))
  }

  it should "match a column search case-insensitively" in {
    val executionId = newExecution()
    val schema = new Schema(
      List(
        new Attribute("userName", AttributeType.STRING),
        new Attribute("UserAge", AttributeType.STRING),
        new Attribute("city", AttributeType.STRING)
      )
    )
    storeResult(
      executionId,
      "erss-col-search",
      schema,
      List(
        Tuple
          .builder(schema)
          .add("userName", AttributeType.STRING, "ada")
          .add("UserAge", AttributeType.STRING, "36")
          .add("city", AttributeType.STRING, "london")
          .build()
      )
    )

    // "eRNa" matches "userName" only when BOTH sides are lower-cased: dropping
    // the column's `.toLowerCase` leaves "userName".contains("erna") false, and
    // dropping the search term's leaves "username".contains("eRNa") false.
    val event = paginate(
      paginationRequest
        .copy(operatorID = "erss-col-search", columnSearch = Some("eRNa"))
    )

    event.table.map(_.fieldNames().asScala.toList) shouldBe List(List("userName"))
    event.table.head.get("userName").asText() shouldBe "ada"
    event.schema.map(_.getName) shouldBe List("userName")
  }

  it should "slice the projected columns by offset and limit" in {
    val executionId = newExecution()
    val columnNames = List("c0", "c1", "c2", "c3")
    val schema = new Schema(columnNames.map(new Attribute(_, AttributeType.STRING)))
    storeResult(
      executionId,
      "erss-col-slice",
      schema,
      List(
        columnNames
          .foldLeft(Tuple.builder(schema))((b, c) => b.add(c, AttributeType.STRING, s"v-$c"))
          .build()
      )
    )

    // slice's second argument is an end index, not a count: `slice(offset, limit)`
    // would return only "c1" here.
    val event = paginate(
      paginationRequest.copy(operatorID = "erss-col-slice", columnOffset = 1, columnLimit = 2)
    )

    event.table.map(_.fieldNames().asScala.toList) shouldBe List(List("c1", "c2"))
    event.schema.map(_.getName) shouldBe List("c1", "c2")
  }

  it should "read the output port the request names, and count that port's rows" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    val rows = (n: Int, offset: Int) =>
      (0 until n).map(i =>
        Tuple.builder(schema).add("id", AttributeType.INTEGER, offset + i).build()
      )
    // Two output ports of one operator, as a Split keeps them, with different row counts.
    storeResult(executionId, "erss-two-ports", schema, rows(2, 0))
    storeResult(executionId, "erss-two-ports", schema, rows(5, 100), port = PortIdentity(1))

    val first = paginate(paginationRequest.copy(operatorID = "erss-two-ports", pageSize = 10))
    val second = paginate(
      paginationRequest.copy(operatorID = "erss-two-ports", pageSize = 3, portIndex = 1)
    )

    // Without a port, the first one is read, as before.
    first.table.map(_.get("id").asInt()) shouldBe List(0, 1)
    first.portIndex shouldBe 0
    first.totalTuples shouldBe 2
    // The second port's rows, and its own count, which pages the port past this first page.
    second.table.map(_.get("id").asInt()) shouldBe List(100, 101, 102)
    second.portIndex shouldBe 1
    second.totalTuples shouldBe 5
  }

  it should "return an empty page when the operator has no stored result" in {
    newExecution()

    val event = paginate(
      paginationRequest.copy(operatorID = "erss-never-stored", pageIndex = 2)
    )

    // The reply still has to identify the request it answers, otherwise the
    // frontend cannot retire the pending page.
    event.requestID shouldBe "req-1"
    event.operatorID shouldBe "erss-never-stored"
    event.pageIndex shouldBe 2
    event.table shouldBe empty
    event.schema shouldBe empty
  }

  it should "answer an empty page while it holds no execution, though one of the workflow stored the result" in {
    // As on a unit that was restarted since the workflow was last executed.
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    val stored = newExecution()
    storeResult(
      stored,
      "erss-unattached",
      schema,
      (0 until 3).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )
    val request = paginationRequest.copy(operatorID = "erss-unattached", pageIndex = 1)

    val event =
      new ExecutionResultService(WorkflowIdentity(testWid.longValue()), new WorkflowStateStore)
        .handleResultPagination(request)

    event shouldBe PaginatedResultEvent(request, List.empty, List.empty)
    // The same request, with the execution that stored the result.
    paginate(request).table.map(_.get("id").asInt()) shouldBe List(0, 1, 2)
  }

  it should "read the execution it attached to, though a newer one of the workflow stored the same operator's result" in {
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    def rows(ids: Range): Seq[Tuple] =
      ids.map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    val attached = newExecution()
    storeResult(attached, "erss-attached", schema, rows(0 until 3))
    // A newer execution of the workflow, with a result of the same operator, as an execution
    // made and not yet started, or another session's, would be.
    val newer = newExecution()
    storeResult(newer, "erss-attached", schema, rows(100 until 102))
    val request = paginationRequest.copy(operatorID = "erss-attached", pageSize = 10)

    withAttached(
      planOf(physicalOp(attached, "erss-attached", PortIdentity() -> OutputMode.SET_SNAPSHOT)),
      attached
    ) { fixture =>
      fixture.service.handleResultPagination(request) match {
        case event: PaginatedResultEvent =>
          event.table.map(_.get("id").asInt()) shouldBe List(0, 1, 2)
          event.totalTuples shouldBe 3
        case other => fail(s"expected a PaginatedResultEvent, got $other")
      }
    }
  }

  it should "refuse to read a result whose warehouse the URI cannot resolve" in {
    val executionId = newExecution()
    // Only the URI is needed: the guard has to reject before the document is
    // opened, and no table was ever created for this warehouse. An unresolvable
    // /wh/ prefix is what the guard refuses in *either* flag state, so this pins
    // the wiring — that paginate consults the guard at all — without depending on
    // the shipping default. WarehouseReadGuardSpec pins the enabled and disabled
    // behaviour of the guard itself.
    val resolvable = resultUriOf(executionId, "erss-warehouse", Some("byo"))
    reportResult(
      executionId,
      "erss-warehouse",
      new URI(resolvable.toString.replace("/wh/byo/", "/wh/a%2Fb/"))
    )

    a[WarehouseUnavailableException] should be thrownBy paginate(
      paginationRequest.copy(operatorID = "erss-warehouse")
    )
  }

  // -- attachToExecution: the result-store diff handler -----------------------

  "the result diff handler" should "send a pagination update for a SET_SNAPSHOT output port" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    storeResult(
      executionId,
      "erss-snapshot",
      schema,
      (0 until 7).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )
    // The internal port is listed FIRST so that dropping the `!portId.internal`
    // filter would read SET_DELTA's mode instead of the external port's.
    val plan = planOf(
      physicalOp(
        executionId,
        "erss-snapshot",
        PortIdentity(1, internal = true) -> OutputMode.SET_DELTA,
        PortIdentity() -> OutputMode.SET_SNAPSHOT
      )
    )

    withAttached(plan, executionId) { fixture =>
      val events = new ResultEvents(fixture.workflowStateStore)
      fixture.setResultCounts("erss-snapshot" -> 7)

      // 7 rows at the default page size of 5 dirty two pages; the count sent to
      // the frontend is the new count, not the old one.
      events.updates.map(_.updates) shouldBe List(
        Map("erss-snapshot" -> WebPaginationUpdate(PaginationMode(), 7L, List(1, 2)))
      )
    }
  }

  it should "send the per-column statistics of a table-mode result" in {
    val executionId = newExecution()
    val schema = new Schema(
      List(new Attribute("id", AttributeType.INTEGER), new Attribute("name", AttributeType.STRING))
    )
    storeResult(
      executionId,
      "erss-snapshot-stats",
      schema,
      List(
        Tuple
          .builder(schema)
          .add("id", AttributeType.INTEGER, 1)
          .add("name", AttributeType.STRING, "ada")
          .build()
      )
    )
    val plan = planOf(
      physicalOp(executionId, "erss-snapshot-stats", PortIdentity() -> OutputMode.SET_SNAPSHOT)
    )

    withAttached(plan, executionId) { fixture =>
      val events = new ResultEvents(fixture.workflowStateStore)
      fixture.setResultCounts("erss-snapshot-stats" -> 1)

      events.updates.head.tableStats.keySet shouldBe Set("erss-snapshot-stats")
      events.updates.head.tableStats("erss-snapshot-stats").keySet shouldBe Set("id", "name")
    }
  }

  it should "send the whole untruncated snapshot, and no statistics, for a SINGLE_SNAPSHOT port" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("html", AttributeType.STRING)))
    val html = "a" * 150
    // Two rows, so that reading only the head of the document would be visible.
    storeResult(
      executionId,
      "erss-single",
      schema,
      List(html, "<p>second</p>")
        .map(Tuple.builder(schema).add("html", AttributeType.STRING, _).build())
    )
    val plan =
      planOf(physicalOp(executionId, "erss-single", PortIdentity() -> OutputMode.SINGLE_SNAPSHOT))

    withAttached(plan, executionId) { fixture =>
      val events = new ResultEvents(fixture.workflowStateStore)
      fixture.setResultCounts("erss-single" -> 2)

      val update = dataUpdate(events.updates.head.updates("erss-single"))
      update.mode shouldBe SetSnapshotMode()
      // SINGLE_SNAPSHOT carries rendered HTML, so the 100-character string
      // truncation must be switched off for it.
      update.table.map(_.get("html").asText()) shouldBe List(html, "<p>second</p>")
      // A SINGLE_SNAPSHOT port's document is not a table, so no statistics are
      // gathered for it -- while the data update itself is still sent.
      events.updates.head.tableStats shouldBe empty
    }
  }

  it should "send only the rows added since the previous update for a SET_DELTA port" in {
    val executionId = newExecution()
    val schema = new Schema(
      List(new Attribute("id", AttributeType.INTEGER), new Attribute("note", AttributeType.STRING))
    )
    val longNote = "b" * 150
    storeResult(
      executionId,
      "erss-delta",
      schema,
      (0 until 5).map(i =>
        Tuple
          .builder(schema)
          .add("id", AttributeType.INTEGER, i)
          .add("note", AttributeType.STRING, longNote)
          .build()
      )
    )
    val plan = planOf(physicalOp(executionId, "erss-delta", PortIdentity() -> OutputMode.SET_DELTA))

    withAttached(plan, executionId) { fixture =>
      val events = new ResultEvents(fixture.workflowStateStore)

      fixture.setResultCounts("erss-delta" -> 2)
      fixture.setResultCounts("erss-delta" -> 5)

      val tables =
        events.updates.map(e => dataUpdate(e.updates("erss-delta")).table.map(_.get("id").asInt()))
      // The delta is read from the PREVIOUS count, so the second update repeats
      // nothing: reading from the new count would send an empty table, and
      // reading from zero would resend rows 0 and 1.
      tables shouldBe List(List(0, 1, 2, 3, 4), List(2, 3, 4))

      val deltaUpdate = dataUpdate(events.updates.head.updates("erss-delta"))
      deltaUpdate.mode shouldBe SetDeltaMode()
      // Unlike SINGLE_SNAPSHOT, a delta is table data, so long strings are
      // truncated for display.
      deltaUpdate.table.head.get("note").asText() shouldBe ("b" * 100 + "...")
    }
  }

  it should "send an empty pagination update when the result is not stored yet" in {
    val executionId = newExecution()
    val plan =
      planOf(physicalOp(executionId, "erss-unstored", PortIdentity() -> OutputMode.SET_SNAPSHOT))

    withAttached(plan, executionId) { fixture =>
      val events = new ResultEvents(fixture.workflowStateStore)
      fixture.setResultCounts("erss-unstored" -> 4)

      // Storage only exists once the operator's region has been scheduled. Until
      // then the reported count is zero, not the count the engine reported.
      events.updates.map(_.updates) shouldBe List(
        Map("erss-unstored" -> WebPaginationUpdate(PaginationMode(), 0L, List.empty))
      )
    }
  }

  it should "reject an output mode it does not recognize" in {
    val executionId = newExecution()
    val plan = planOf(
      physicalOp(executionId, "erss-bad-mode", PortIdentity() -> OutputMode.Unrecognized(99))
    )

    withAttached(plan, executionId) { fixture =>
      val events = new ResultEvents(fixture.workflowStateStore)
      fixture.setResultCounts("erss-bad-mode" -> 1)

      events.updates shouldBe empty
      // The unrecognized enum value renders as "UNRECOGNIZED", so the workflow id
      // is the only thing in the message that identifies what failed.
      events.errors.map(_.getMessage) shouldBe List(
        s"Unrecognized output mode: UNRECOGNIZED for workflow $testWid"
      )
    }
  }

  it should "update only the operators whose tuple count changed" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    val rows = List(Tuple.builder(schema).add("id", AttributeType.INTEGER, 1).build())
    storeResult(executionId, "erss-changed-a", schema, rows)
    storeResult(executionId, "erss-changed-b", schema, rows)
    val plan = planOf(
      physicalOp(executionId, "erss-changed-a", PortIdentity() -> OutputMode.SET_SNAPSHOT),
      physicalOp(executionId, "erss-changed-b", PortIdentity() -> OutputMode.SET_SNAPSHOT)
    )

    withAttached(plan, executionId) { fixture =>
      val events = new ResultEvents(fixture.workflowStateStore)
      fixture.setResultCounts("erss-changed-a" -> 1, "erss-changed-b" -> 1)
      fixture.setResultCounts("erss-changed-a" -> 1, "erss-changed-b" -> 2)

      // Recomputing an unchanged operator would re-read its whole document on
      // every poll, so the second diff must mention only the operator that moved.
      events.updates.map(_.updates.keySet) shouldBe List(
        Set("erss-changed-a", "erss-changed-b"),
        Set("erss-changed-b")
      )
    }
  }

  // -- attachToExecution: the engine callbacks -------------------------------

  "the OperatorPortResultUriAvailable callback" should "keep the URI for the attached execution" in {
    val executionId = newExecution()
    withAttached(planOf(), executionId) { fixture =>
      val globalPortId = globalPortIdOf("erss-callback")
      val uri = resultUriOf(executionId, "erss-callback")
      fixture.stateStore.resultUris.all shouldBe empty

      fixture.client.fire(
        OperatorPortResultUriAvailable(globalPortId, uri, OutputMode.SET_SNAPSHOT)
      )

      fixture.stateStore.resultUris.all shouldBe Map(globalPortId -> uri)
    }
  }

  it should "let the results be found at once, from what the engine reported" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    val uri = storeResult(
      executionId,
      "erss-in-memory",
      schema,
      (0 until 4).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )
    // Only the table is there: the engine has not reported it yet.
    storedResults.clear()
    val plan = planOf(
      physicalOp(executionId, "erss-in-memory", PortIdentity() -> OutputMode.SET_SNAPSHOT)
    )
    val request = paginationRequest.copy(operatorID = "erss-in-memory", pageSize = 10)

    withAttached(plan, executionId) { fixture =>
      def page(): PaginatedResultEvent =
        fixture.service.handleResultPagination(request) match {
          case event: PaginatedResultEvent => event
          case other                       => fail(s"expected a PaginatedResultEvent, got $other")
        }
      // Before the engine reports the port, there is no result to page.
      page().table shouldBe empty

      fixture.client.fire(
        OperatorPortResultUriAvailable(
          globalPortIdOf("erss-in-memory"),
          uri,
          OutputMode.SET_SNAPSHOT
        )
      )

      // A page, a result update and the poll's last word all find the result the engine reported.
      page().table.map(_.get("id").asInt()) shouldBe List(0, 1, 2, 3)
      val events = new ResultEvents(fixture.workflowStateStore)
      fixture.setResultCounts("erss-in-memory" -> 4)
      events.updates.map(_.updates) shouldBe List(
        Map("erss-in-memory" -> WebPaginationUpdate(PaginationMode(), 4L, List(1)))
      )
      fixture.client.fire(ExecutionStateUpdate(WorkflowAggregatedState.COMPLETED))
      fixture.workflowStateStore.resultStore.getState
        .resultInfo(OperatorIdentity("erss-in-memory"))
        .tupleCount shouldBe 4
    }
  }

  "the ExecutionStateUpdate callback" should
    "stop polling and run one final update when the execution terminates" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    storeResult(
      executionId,
      "erss-final-snapshot",
      schema,
      (0 until 3).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )
    storeResult(
      executionId,
      "erss-final-delta",
      schema,
      (0 until 2).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )
    val plan = planOf(
      physicalOp(executionId, "erss-final-snapshot", PortIdentity() -> OutputMode.SET_SNAPSHOT),
      physicalOp(executionId, "erss-final-delta", PortIdentity() -> OutputMode.SET_DELTA)
    )

    withAttached(plan, executionId) { fixture =>
      val polling = new RecordingCancellable
      setPollingCancellable(fixture.service, polling)

      fixture.client.fire(ExecutionStateUpdate(WorkflowAggregatedState.COMPLETED))

      polling.cancelCount shouldBe 1
      val resultInfo = fixture.workflowStateStore.resultStore.getState.resultInfo
      resultInfo.keySet.map(_.id) shouldBe Set("erss-final-snapshot", "erss-final-delta")
      // Counts come from the documents themselves, so the two operators must not
      // be reported with the same count.
      resultInfo(OperatorIdentity("erss-final-snapshot")).tupleCount shouldBe 3
      resultInfo(OperatorIdentity("erss-final-delta")).tupleCount shouldBe 2
      // A SET_SNAPSHOT result is replaced wholesale, so its content can change
      // without its count changing; the random change detector is what makes the
      // frontend re-read it. A delta is append-only and needs no such nudge.
      resultInfo(OperatorIdentity("erss-final-snapshot")).changeDetector should not be empty
      resultInfo(OperatorIdentity("erss-final-delta")).changeDetector shouldBe ""
    }
  }

  it should "report an operator with two output ports by its first port's count" in {
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    val rows = (n: Int) =>
      (0 until n).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    storeResult(executionId, "erss-final-two-ports", schema, rows(3))
    storeResult(executionId, "erss-final-two-ports", schema, rows(8), port = PortIdentity(1))
    val plan = planOf(
      physicalOp(
        executionId,
        "erss-final-two-ports",
        PortIdentity() -> OutputMode.SET_SNAPSHOT,
        PortIdentity(1) -> OutputMode.SET_SNAPSHOT
      )
    )

    withAttached(plan, executionId) { fixture =>
      fixture.client.fire(ExecutionStateUpdate(WorkflowAggregatedState.COMPLETED))

      // The update for an operator reads its first port, so its count has to come from there
      // too; the second port's 8 rows must not stand in for the first port's 3.
      val resultInfo = fixture.workflowStateStore.resultStore.getState.resultInfo
      resultInfo(OperatorIdentity("erss-final-two-ports")).tupleCount shouldBe 3
    }
  }

  it should "run the final update of an execution that ends before its polling started" in {
    // Should the engine report the end of an execution that this service never saw RUNNING, there
    // is no polling to stop, and the results are still read once.
    val executionId = newExecution()
    val schema = new Schema(List(new Attribute("id", AttributeType.INTEGER)))
    storeResult(
      executionId,
      "erss-final-unpolled",
      schema,
      (0 until 4).map(i => Tuple.builder(schema).add("id", AttributeType.INTEGER, i).build())
    )
    val plan = planOf(
      physicalOp(executionId, "erss-final-unpolled", PortIdentity() -> OutputMode.SET_SNAPSHOT)
    )

    withAttached(plan, executionId) { fixture =>
      Seq(
        WorkflowAggregatedState.COMPLETED,
        WorkflowAggregatedState.FAILED,
        WorkflowAggregatedState.KILLED,
        WorkflowAggregatedState.TERMINATED
      ).foreach { ended =>
        withClue(s"$ended: ") {
          fixture.workflowStateStore.resultStore.updateState(_ => WorkflowResultStore())

          noException should be thrownBy fixture.client.fire(ExecutionStateUpdate(ended))

          val resultInfo = fixture.workflowStateStore.resultStore.getState.resultInfo
          resultInfo(OperatorIdentity("erss-final-unpolled")).tupleCount shouldBe 4
        }
      }
    }
  }

  it should "leave polling running while the execution has not terminated" in {
    val executionId = newExecution()
    withAttached(planOf(), executionId) { fixture =>
      val polling = new RecordingCancellable
      setPollingCancellable(fixture.service, polling)

      fixture.client.fire(ExecutionStateUpdate(WorkflowAggregatedState.PAUSED))

      polling.cancelCount shouldBe 0
      fixture.workflowStateStore.resultStore.getState.resultInfo shouldBe empty
    }
  }

  "the FatalError callback" should "stop polling" in {
    val executionId = newExecution()
    withAttached(planOf(), executionId) { fixture =>
      val polling = new RecordingCancellable
      setPollingCancellable(fixture.service, polling)

      fixture.client.fire(FatalError(new RuntimeException("boom")))

      polling.cancelCount shouldBe 1
    }
  }

  it should "tolerate a fatal error raised before polling ever started" in {
    val executionId = newExecution()
    withAttached(planOf(), executionId) { fixture =>
      // A workflow can fail during initialization, i.e. before it reaches RUNNING
      // and creates a polling handle: there is no polling to stop, and nothing in
      // the error path may fail on that and mask the original failure.
      noException should be thrownBy fixture.client.fire(FatalError(new RuntimeException("boom")))
    }
  }

  "attachToExecution" should "cancel the previous execution's polling" in {
    val executionId = newExecution()
    withAttached(planOf(), executionId) { fixture =>
      val polling = new RecordingCancellable
      setPollingCancellable(fixture.service, polling)

      fixture.service.attachToExecution(new ExecutionStateStore, planOf(), fixture.client)

      // Two cancels, from two different places: attachToExecution's own guard,
      // and then the freshly registered metadata subscription, which replays the
      // store's current (non-RUNNING) state immediately and cancels on it. The
      // next case pins the guard by removing its contribution.
      polling.cancelCount shouldBe 2
    }
  }

  it should "not re-cancel polling that is already cancelled" in {
    val executionId = newExecution()
    withAttached(planOf(), executionId) { fixture =>
      val polling = new RecordingCancellable(initiallyCancelled = true)
      setPollingCancellable(fixture.service, polling)

      fixture.service.attachToExecution(new ExecutionStateStore, planOf(), fixture.client)

      // Only the metadata subscription's cancel is left: attachToExecution's guard
      // skips a handle that reports itself already cancelled.
      polling.cancelCount shouldBe 1
    }
  }

  // ---------------------------------------------------------------- fixtures

  /** An AmberClient that records the callbacks the service registers, so tests can fire them. */
  private final class RecordingAmberClient
      extends AmberClient(
        system,
        new WorkflowContext(),
        PhysicalPlan(Set.empty, Set.empty),
        CoordinatorConfig(None, None, None, None),
        _ => ()
      ) {
    private val callbacks = mutable.Map.empty[Class[_], Any => Unit]

    override def registerCallback[T](callback: T => Unit)(implicit ct: ClassTag[T]): Disposable = {
      callbacks(ct.runtimeClass) = callback.asInstanceOf[Any => Unit]
      Disposable.empty()
    }

    /** Delivers `event` to the callback registered for its type; fails if there is none. */
    def fire[T <: AnyRef](event: T): Unit =
      callbacks
        .getOrElse(
          event.getClass,
          fail(s"no callback registered for ${event.getClass.getSimpleName}")
        )
        .apply(event)
  }

  /** A Cancellable that counts cancellations, standing in for AmberRuntime's scheduled poll. */
  private final class RecordingCancellable(initiallyCancelled: Boolean = false)
      extends Cancellable {

    /** Counts calls, not successful cancellations -- the tests assert how often production asks. */
    var cancelCount = 0
    private var cancelled = initiallyCancelled

    // Follows Cancellable's contract: true only if THIS call did the cancelling. Returning true
    // unconditionally would quietly diverge from the real scheduler if production ever branches on
    // the result.
    override def cancel(): Boolean = {
      cancelCount += 1
      val didCancel = !cancelled
      cancelled = true
      didCancel
    }

    override def isCancelled: Boolean = cancelled
  }

  private final class Fixture(
      val client: RecordingAmberClient,
      val service: ExecutionResultService,
      val workflowStateStore: WorkflowStateStore,
      val stateStore: ExecutionStateStore
  ) {

    /** Publishes one engine-reported tuple count per operator, as the poller does. */
    def setResultCounts(counts: (String, Int)*): Unit =
      workflowStateStore.resultStore.updateState(_ =>
        WorkflowResultStore(counts.map {
          case (opId, count) => OperatorIdentity(opId) -> OperatorResultMetadata(count)
        }.toMap)
      )
  }

  /** Collects what the result store's diff handler emits, and any error it raises. */
  private final class ResultEvents(workflowStateStore: WorkflowStateStore) {
    private val collected = mutable.ArrayBuffer.empty[TexeraWebSocketEvent]
    val errors: mutable.ArrayBuffer[Throwable] = mutable.ArrayBuffer.empty[Throwable]

    // Held and disposed in afterEach: an observer left subscribed keeps collecting into this
    // buffer after its test has finished, and retains the buffer with it.
    private val subscription: Disposable =
      workflowStateStore.resultStore.getWebsocketEventObservable.subscribe(
        (evts: Iterable[TexeraWebSocketEvent]) => collected ++= evts,
        (err: Throwable) => errors += err
      )

    openObservers += subscription

    def updates: List[WebResultUpdateEvent] =
      collected.collect { case e: WebResultUpdateEvent => e }.toList
  }

  /**
    * Calls `body` with a service that is attached to an execution, whose engine has reported the
    * results that the test stored for it.
    */
  private def withAttached(physicalPlan: PhysicalPlan, executionId: ExecutionIdentity)(
      body: Fixture => Unit
  ): Unit = {
    val client = new RecordingAmberClient
    val workflowStateStore = new WorkflowStateStore
    val service =
      new ExecutionResultService(WorkflowIdentity(testWid.longValue()), workflowStateStore)
    val stateStore = new ExecutionStateStore
    try {
      service.attachToExecution(stateStore, physicalPlan, client)
      storedResults.getOrElse(executionId, Nil).foreach {
        case (port, uri) => stateStore.resultUris.add(port, uri)
      }
      body(new Fixture(client, service, workflowStateStore, stateStore))
    } finally {
      service.unsubscribeAll()
      client.shutdown()
    }
  }

  /**
    * Asks a service for a page that is attached to the execution the test made last, whose engine
    * has reported the results that the test stored for it.
    */
  private def paginate(request: ResultPaginationRequest): PaginatedResultEvent = {
    val executionId = latestExecution.getOrElse(fail("the test made no execution"))
    var page: Option[PaginatedResultEvent] = None
    withAttached(planOf(), executionId) { fixture =>
      page = Some(fixture.service.handleResultPagination(request) match {
        case event: PaginatedResultEvent => event
        case other                       => fail(s"expected a PaginatedResultEvent, got $other")
      })
    }
    page.get
  }

  private def dataUpdate(update: ExecutionResultService.WebResultUpdate): WebDataUpdate =
    update match {
      case dataUpdate: WebDataUpdate => dataUpdate
      case other                     => fail(s"expected a WebDataUpdate, got $other")
    }

  /** An execution of the suite's workflow, with an id of its own. */
  private def newExecution(): ExecutionIdentity = {
    val executionId = ExecutionIdentity(executionIds.incrementAndGet())
    latestExecution = Some(executionId)
    executionId
  }

  private def globalPortIdOf(
      operatorId: String,
      port: PortIdentity = PortIdentity()
  ): GlobalPortIdentity =
    GlobalPortIdentity(
      PhysicalOpIdentity(OperatorIdentity(operatorId), "main"),
      port,
      input = false
    )

  /** The result URI of output port `port` of `operatorId`, as the engine names it. */
  private def resultUriOf(
      executionId: ExecutionIdentity,
      operatorId: String,
      warehouse: Option[String] = None,
      port: PortIdentity = PortIdentity()
  ): URI =
    VFSURIFactory.resultURI(
      VFSURIFactory.createPortBaseURI(
        WorkflowIdentity(testWid.longValue()),
        executionId,
        globalPortIdOf(operatorId, port),
        warehouse
      )
    )

  /**
    * Records `uri` as what the engine of `executionId` reports for an output port of `operatorId`
    * (`withAttached`).
    */
  private def reportResult(
      executionId: ExecutionIdentity,
      operatorId: String,
      uri: URI,
      port: PortIdentity = PortIdentity()
  ): Unit =
    storedResults.getOrElseUpdate(executionId, mutable.ArrayBuffer.empty) +=
      ((globalPortIdOf(operatorId, port), uri))

  /**
    * Creates a real Iceberg result table holding `tuples`, and records its URI as what the engine
    * of `executionId` reports ([[reportResult]]).
    */
  private def storeResult(
      executionId: ExecutionIdentity,
      operatorId: String,
      schema: Schema,
      tuples: Seq[Tuple],
      port: PortIdentity = PortIdentity()
  ): URI = {
    val uri = resultUriOf(executionId, operatorId, port = port)
    val document = ExecutionDocuments.create(uri, schema)
    val writer = document.writer("erss").asInstanceOf[BufferedItemWriter[Tuple]]
    writer.open()
    tuples.foreach(writer.putOne)
    writer.close()
    reportResult(executionId, operatorId, uri, port)
    uri
  }

  /**
    * A single-layer physical op whose output ports are declared in the given order --
    * a ListMap, because convertWebResultUpdate reads the FIRST external port's mode.
    */
  private def physicalOp(
      executionId: ExecutionIdentity,
      operatorId: String,
      ports: (PortIdentity, OutputMode)*
  ): PhysicalOp =
    PhysicalOp(
      id = PhysicalOpIdentity(OperatorIdentity(operatorId), "main"),
      workflowId = WorkflowIdentity(testWid.longValue()),
      executionId = executionId,
      opExecInitInfo = OpExecInitInfo.Empty,
      outputPorts = ListMap.from(ports.map {
        case (portId, mode) =>
          portId -> (OutputPort(id = portId, mode = mode), List.empty, Right(Schema()))
      })
    )

  private def planOf(ops: PhysicalOp*): PhysicalPlan = PhysicalPlan(ops.toSet, Set.empty)

  /**
    * Sets the private polling handle. AmberRuntime creates it once the execution
    * reaches RUNNING, from an ActorSystem it keeps in a private var that only a
    * started pekko cluster fills in; the terminal-state, fatal-error and re-attach
    * paths then have a poll to stop.
    */
  private def setPollingCancellable(
      service: ExecutionResultService,
      cancellable: Cancellable
  ): Unit = {
    val field = classOf[ExecutionResultService].getDeclaredField("resultUpdateCancellable")
    field.setAccessible(true)
    field.set(service, cancellable)
  }
}
