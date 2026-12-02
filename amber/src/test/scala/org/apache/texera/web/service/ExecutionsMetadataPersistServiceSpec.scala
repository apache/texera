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

import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.amber.engine.common.executionruntimestate.ExecutionMetadataStore
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.Tables.USER_WAREHOUSE
import org.apache.texera.dao.jooq.generated.enums.UserWarehouseFlavorEnum
import org.apache.texera.web.ExecutionDatabaseTestSupport
import org.apache.texera.web.storage.ExecutionStateStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import java.net.URI
import java.util.UUID

class ExecutionsMetadataPersistServiceSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with BeforeAndAfterEach
    with MockTexeraDB
    with ExecutionDatabaseTestSupport {

  // Randomise the seeded wid/uid so a parallel run of unrelated specs that
  // happen to seed the same ids wouldn't collide on the embedded postgres.
  private val testWid = 7000 + scala.util.Random.nextInt(1000)
  private val testUid = 7000 + scala.util.Random.nextInt(1000)

  private var seededVid: Integer = _
  private var seededCuid: Integer = _

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
  }

  override protected def afterAll(): Unit = {
    closeConnectionPool()
  }

  override protected def beforeEach(): Unit = {
    cleanup()
    insertUser(testUid, "metadata_persist_spec_user", s"user_${UUID.randomUUID()}@example.com")
    insertWorkflow(testWid, s"wf_${UUID.randomUUID().toString.substring(0, 8)}")

    // Seed one version explicitly so insertNewExecution's getLatestVersion
    // takes the happy "max(existing)" branch instead of falling into the
    // back-compat "insert one for you" branch (which would drag in
    // WorkflowVersionResource.insertNewVersion's diff/aggregate logic).
    seededVid = insertWorkflowVersion(testWid).getVid

    // workflow_executions.cuid has a FK to workflow_computing_unit; seed one
    // so insertNewExecution's setCuid(...) call doesn't trip the constraint.
    seededCuid =
      insertComputingUnit(testUid, "test-cu", unitType = None, uri = None, resource = None).getCuid
  }

  override protected def afterEach(): Unit = cleanup()

  private def cleanup(): Unit =
    cleanupWorkflowRecords(Seq(testWid), uids = Seq(testUid), includeComputingUnits = true)

  // Helper: insert an execution row tied to the seeded version and return its eid.
  private def seedExecution(status: Byte = 0): Integer =
    insertWorkflowExecution(
      vid = seededVid,
      uid = testUid,
      status = status,
      name = "seeded execution"
    ).getEid

  // -- reserveExecutionId ------------------------------------------------------

  "reserveExecutionId" should "take an id that no other execution gets" in {
    val reserved = ExecutionsMetadataPersistService.reserveExecutionId()

    ExecutionsMetadataPersistService.reserveExecutionId().id should be > reserved.id
    seedExecution().longValue() should be > reserved.id
    workflowExecutionsDao.fetchOneByEid(reserved.id.toInt) shouldBe null
  }

  // -- insertNewExecution -----------------------------------------------------

  private def insertNewExecution(
      uid: Integer = testUid,
      executionName: String = "named-execution",
      warehouseId: Option[Int] = None,
      logLocation: Option[URI] = None
  ): ExecutionIdentity = {
    val id = ExecutionsMetadataPersistService.reserveExecutionId()
    ExecutionsMetadataPersistService.insertNewExecution(
      id,
      WorkflowIdentity(testWid.toLong),
      uid,
      executionName,
      engineVersion = "1.2.3",
      computingUnitId = seededCuid,
      warehouseId,
      logLocation
    )
    id
  }

  "insertNewExecution" should "insert a row tied to the latest workflow version" in {
    val id = insertNewExecution()

    val stored = workflowExecutionsDao.fetchOneByEid(id.id.toInt)
    stored should not be null
    stored.getVid shouldBe seededVid
    stored.getUid shouldBe testUid
    stored.getName shouldBe "named-execution"
    // The key is part of the stored format.
    stored.getEnvironmentVersion shouldBe """{"engine_version":"1.2.3"}"""
    stored.getCuid shouldBe seededCuid
    stored.getLogLocation shouldBe null
    // The column's default would say that the execution is running.
    stored.getStatus shouldBe maptoStatusCode(WorkflowAggregatedState.UNINITIALIZED)
  }

  it should "skip setName when executionName is the empty string" in {
    val id = insertNewExecution(executionName = "")
    val stored = workflowExecutionsDao.fetchOneByEid(id.id.toInt)
    // The DDL default for workflow_executions.name is 'Untitled Execution'
    // (sql/texera_ddl.sql). The production code path explicitly does not
    // call setName for an empty string, so the row should fall back to the
    // DDL default rather than persisting "".
    stored.getName shouldBe "Untitled Execution"
  }

  it should "record where the execution writes its replay log" in {
    val id = insertNewExecution(logLocation = Some(new URI("file:///logs/1/2/")))

    workflowExecutionsDao.fetchOneByEid(id.id.toInt).getLogLocation shouldBe "file:///logs/1/2/"
  }

  it should "let the DB NOT NULL constraint reject a null uid (surfaced as a readable error)" in {
    // No more pre-insert require: a null uid is passed straight to jOOQ and the
    // DB's NOT NULL constraint rejects it. insertNewExecution catches the
    // resulting DataAccessException (SQLState 23502) and rethrows a readable
    // IllegalArgumentException. Assert both the readable message and that the
    // original DB exception is preserved as the cause, and that nothing was
    // written.
    val before = workflowExecutionsDao.fetchByVid(seededVid).size()

    val ex = intercept[IllegalArgumentException] {
      insertNewExecution(uid = null) // uid is NOT NULL in the DB
    }
    ex.getMessage should include("uid")
    ex.getCause shouldBe a[org.jooq.exception.DataAccessException]

    // The failed insert must not have persisted a row.
    workflowExecutionsDao.fetchByVid(seededVid).size() shouldBe before
  }

  private def insertWarehouse(name: String): Integer = {
    val row = getDSLContext.newRecord(USER_WAREHOUSE)
    row.setUid(testUid)
    row.setName(name)
    row.setLakekeeperWarehouseName(s"user-$testUid-$name")
    row.setLakekeeperWarehouseId(UUID.randomUUID())
    row.setFlavor(UserWarehouseFlavorEnum.local)
    row.store()
    row.getWhid
  }

  it should "record the chosen warehouse and leave it null when none is picked" in {
    val whid = insertWarehouse("exec-spec-warehouse")

    val withWarehouse = insertNewExecution(warehouseId = Some(whid))
    workflowExecutionsDao.fetchOneByEid(withWarehouse.id.toInt).getWhid shouldBe whid

    val withoutWarehouse = insertNewExecution()
    workflowExecutionsDao.fetchOneByEid(withoutWarehouse.id.toInt).getWhid shouldBe null
  }

  it should "keep execution history when its warehouse is deleted (whid SET NULL)" in {
    val whid = insertWarehouse("doomed-warehouse")
    val id = insertNewExecution(warehouseId = Some(whid))

    getDSLContext.deleteFrom(USER_WAREHOUSE).where(USER_WAREHOUSE.WHID.eq(whid)).execute()

    val stored = workflowExecutionsDao.fetchOneByEid(id.id.toInt)
    stored should not be null
    stored.getWhid shouldBe null
  }

  // -- markFailedToStart -------------------------------------------------------

  "markFailedToStart" should "record an execution that has not started as failed, now" in {
    val id = insertNewExecution()

    ExecutionsMetadataPersistService.markFailedToStart(id)

    val stored = workflowExecutionsDao.fetchOneByEid(id.id.toInt)
    stored.getStatus shouldBe maptoStatusCode(WorkflowAggregatedState.FAILED)
    stored.getLastUpdateTime.getTime should be >= stored.getStartingTime.getTime
  }

  it should "leave an execution alone that a computing unit has started" in {
    Seq(WorkflowAggregatedState.RUNNING, WorkflowAggregatedState.COMPLETED).foreach { state =>
      val eid = seedExecution(status = maptoStatusCode(state))
      ExecutionsMetadataPersistService.markFailedToStart(ExecutionIdentity(eid.longValue()))
      workflowExecutionsDao.fetchOneByEid(eid).getStatus shouldBe maptoStatusCode(state)
    }
  }

  // -- logLocationOf -----------------------------------------------------------

  "logLocationOf" should "find the replay log of an execution of the workflow" in {
    val id = insertNewExecution(logLocation = Some(new URI("file:///logs/1/2/")))
    val workflowId = WorkflowIdentity(testWid.toLong)

    ExecutionsMetadataPersistService.logLocationOf(id, workflowId) shouldBe
      Some("file:///logs/1/2/")
    ExecutionsMetadataPersistService.logLocationOf(id, WorkflowIdentity(1L)) shouldBe None
    ExecutionsMetadataPersistService.logLocationOf(insertNewExecution(), workflowId) shouldBe None
    // An id from a request can be larger than the ids of the database.
    ExecutionsMetadataPersistService.logLocationOf(
      ExecutionIdentity(Long.MaxValue),
      workflowId
    ) shouldBe None
  }

  // -- tryGetExistingExecution ------------------------------------------------

  "tryGetExistingExecution" should "return Some(row) for a known eid" in {
    val eid = seedExecution()
    val fetched = ExecutionsMetadataPersistService.tryGetExistingExecution(
      ExecutionIdentity(eid.longValue())
    )
    fetched shouldBe defined
    fetched.get.getEid shouldBe eid
  }

  it should "return None for an unknown eid" in {
    val fetched = ExecutionsMetadataPersistService.tryGetExistingExecution(
      ExecutionIdentity(-1L)
    )
    fetched shouldBe None
  }

  // -- tryUpdateExistingExecution ---------------------------------------------

  "tryUpdateExistingExecution" should "apply the update function to the stored row" in {
    val eid = seedExecution(status = 0)
    ExecutionsMetadataPersistService.tryUpdateExistingExecution(
      ExecutionIdentity(eid.longValue())
    ) { exec =>
      exec.setStatus(2.toByte) // PAUSED
      exec.setName("renamed via update")
    }
    val after = workflowExecutionsDao.fetchOneByEid(eid)
    after.getStatus shouldBe 2.toByte
    after.getName shouldBe "renamed via update"
  }

  it should "swallow the update error for an unknown eid and leave existing rows untouched" in {
    // Pin the silent-failure contract: fetchOneByEid returns null, the
    // update closure NPEs on it, the catch logs "Unable to update execution"
    // and continues. The seeded row stays untouched.
    val eid = seedExecution(status = 1)
    noException should be thrownBy
      ExecutionsMetadataPersistService.tryUpdateExistingExecution(
        ExecutionIdentity(-1L)
      ) { exec => exec.setStatus(9.toByte) }
    val after = workflowExecutionsDao.fetchOneByEid(eid)
    after.getStatus shouldBe 1.toByte
  }

  // -- ExecutionStateStore.updateWorkflowState --------------------------------
  //
  // updateWorkflowState wraps tryUpdateExistingExecution to also bump the
  // in-memory ExecutionMetadataStore's `state`. Exercising it here keeps the
  // DB-backed setup (workflow/version/execution rows) in one place; the
  // pure-logic ExecutionStateStoreSpec sibling has no DB dependency.

  "ExecutionStateStore.updateWorkflowState" should "set status via maptoStatusCode and return the metadata store with new state" in {
    val eid = seedExecution(status = 0)
    val before = workflowExecutionsDao.fetchOneByEid(eid)
    val beforeTs = before.getLastUpdateTime
    val store = ExecutionMetadataStore(
      state = WorkflowAggregatedState.UNINITIALIZED,
      executionId = ExecutionIdentity(eid.longValue())
    )
    val updated =
      ExecutionStateStore.updateWorkflowState(WorkflowAggregatedState.COMPLETED, store)
    updated.state shouldBe WorkflowAggregatedState.COMPLETED

    val after = workflowExecutionsDao.fetchOneByEid(eid)
    after.getStatus shouldBe maptoStatusCode(WorkflowAggregatedState.COMPLETED)
    // lastUpdateTime is set unconditionally to System.currentTimeMillis().
    // Asserting it advanced past the seeded null/older value catches a
    // regression that drops the setLastUpdateTime call.
    Option(beforeTs) match {
      case Some(t) => after.getLastUpdateTime.getTime should be >= t.getTime
      case None    => after.getLastUpdateTime should not be null
    }
  }

  it should "still return a metadataStore with the new state when the eid is unknown" in {
    // updateWorkflowState first calls tryUpdateExistingExecution (which
    // silently swallows the unknown-eid error) and then unconditionally
    // returns metadataStore.withState(state). Document this so a future
    // refactor that makes the failure surface (e.g. via Try / Either) has
    // a spec to migrate.
    val store = ExecutionMetadataStore(
      state = WorkflowAggregatedState.UNINITIALIZED,
      executionId = ExecutionIdentity(-1L)
    )
    val updated =
      ExecutionStateStore.updateWorkflowState(WorkflowAggregatedState.FAILED, store)
    updated.state shouldBe WorkflowAggregatedState.FAILED
  }
}
