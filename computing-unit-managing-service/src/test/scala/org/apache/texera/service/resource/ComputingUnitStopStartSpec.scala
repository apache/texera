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

package org.apache.texera.service.resource

import com.zaxxer.hikari.HikariDataSource
import io.fabric8.kubernetes.client.KubernetesClientException
import jakarta.ws.rs.{
  BadRequestException,
  ClientErrorException,
  ForbiddenException,
  NotFoundException
}
import org.apache.texera.auth.{JwtAuth, SessionUser}
import org.apache.texera.common.config.EnvironmentalVariable
import org.apache.texera.common.config.KubernetesConfig.maxNumOfRunningComputingUnitsPerUser
import org.apache.texera.dao.{DatabaseFlatSpec, SqlServer}
import org.apache.texera.dao.jooq.generated.enums.{
  PrivilegeEnum,
  UserRoleEnum,
  WorkflowComputingUnitTypeEnum
}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  ComputingUnitUserAccessDao,
  UserDao,
  WorkflowComputingUnitDao,
  WorkflowDao,
  WorkflowExecutionsDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  Workflow,
  WorkflowComputingUnit,
  WorkflowExecutions,
  WorkflowVersion
}
import org.apache.texera.service.util.{
  InsufficientComputingResource,
  InsufficientComputingUnitQuota,
  KubernetesClient
}
import org.jooq.SQLDialect
import org.jooq.impl.DSL
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyInt, eq => eqTo}
import org.mockito.Mockito.{
  doAnswer,
  doThrow,
  mock,
  never,
  times,
  verify,
  verifyNoInteractions,
  when
}
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime

import java.sql.Timestamp
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.util.Using

/** Stopping and starting a Kubernetes unit, against the embedded database and a stubbed cluster. */
class ComputingUnitStopStartSpec extends DatabaseFlatSpec() {

  import ComputingUnitManagingResourceSpec.{accessGrant, testUnit, testUser}

  private def session(uid: Int, name: String, role: UserRoleEnum = UserRoleEnum.REGULAR) =
    new SessionUser(testUser(name, s"$name@example.com", role, uid))

  private val owner = session(1000, "owner")
  private val writer = session(1001, "writer")
  private val reader = session(1002, "reader")
  private val admin = session(1003, "admin", UserRoleEnum.ADMIN)
  // Has as many running units as one user may have.
  private val fullUser = session(1004, "full")

  private val stoppedAt = new Timestamp(1000000L)
  private val testVid = 1000

  private lazy val unitDao = new WorkflowComputingUnitDao(getDSLContext.configuration())
  private lazy val executionsDao = new WorkflowExecutionsDao(getDSLContext.configuration())

  private val nextCuid = Iterator.from(1000)

  override protected def onBeforeAll(): Unit = {
    val userDao = new UserDao(getDSLContext.configuration())
    Seq(owner, writer, reader, admin, fullUser).foreach(user => userDao.insert(user.getUser))

    val workflow = new Workflow
    workflow.setWid(1000)
    workflow.setName("stop-start")
    workflow.setContent("{}")
    new WorkflowDao(getDSLContext.configuration()).insert(workflow)
    val version = new WorkflowVersion
    version.setVid(testVid)
    version.setWid(1000)
    version.setContent("{}")
    new WorkflowVersionDao(getDSLContext.configuration()).insert(version)

    // CuratedImageResource does not name the schema, which only production connections default to.
    getDSLContext.execute("CREATE VIEW public.cu_image AS SELECT * FROM texera_db.cu_image")
    getDSLContext.execute(
      "INSERT INTO texera_db.cu_image (iid, name, source_ref, source_digest, status) VALUES " +
        "(1, 'ready', 'example/ready:1', 'sha256:new', 'READY'), " +
        "(2, 'failed', 'example/failed:1', NULL, 'FAILED'), " +
        "(3, 'rechecking', 'example/rechecking:1', 'sha256:new', 'VALIDATING'), " +
        "(4, 'recheck-failed', 'example/recheck-failed:1', 'sha256:new', 'FAILED')"
    )
  }

  // Before each test, so that no test leaves the owner at the limit of running units.
  override protected def cleanup(): Unit = {
    getDSLContext.execute("DELETE FROM texera_db.workflow_executions")
    getDSLContext.execute("DELETE FROM texera_db.workflow_computing_unit")
  }

  /** Inserts a unit that `writer` may run on and `reader` may only see. */
  private def insertUnit(
      stopped: Boolean = false,
      ownerUid: Int = 1000,
      unitType: WorkflowComputingUnitTypeEnum = WorkflowComputingUnitTypeEnum.kubernetes,
      extraResource: String = ""","iid":null"""
  ): WorkflowComputingUnit = {
    val cuid = nextCuid.next()
    val unit = testUnit(cuid, ownerUid, unitType, s"unit-$cuid")
    unit.setUri(s"computing-unit-$cuid")
    unit.setResource(
      """{"cpuLimit":"2","memoryLimit":"4Gi","gpuLimit":"1","jvmMemorySize":"2G",""" +
        s""""shmSize":"64Mi"$extraResource}"""
    )
    if (stopped) unit.setStopTime(stoppedAt)
    unitDao.insert(unit)
    new ComputingUnitUserAccessDao(getDSLContext.configuration()).insert(
      accessGrant(cuid, writer.getUid, PrivilegeEnum.WRITE),
      accessGrant(cuid, reader.getUid, PrivilegeEnum.READ)
    )
    unit
  }

  private def insertRun(unit: WorkflowComputingUnit, status: Int): Integer = {
    val run = new WorkflowExecutions
    run.setVid(testVid)
    run.setUid(owner.getUid)
    run.setCuid(unit.getCuid)
    run.setStatus(status.toShort)
    run.setEnvironmentVersion("test")
    executionsDao.insert(run)
    run.getEid
  }

  private def statusOf(eid: Integer): Int = executionsDao.fetchOneByEid(eid).getStatus.toInt

  private def stored(unit: WorkflowComputingUnit): WorkflowComputingUnit =
    unitDao.fetchOneByCuid(unit.getCuid)

  private def resourceOn(k8s: => KubernetesClient) =
    new ComputingUnitManagingResource((_, _) => (), k8s, Map("BASE" -> "base"))

  /** A cluster with no pods, which accepts every request. */
  private def emptyCluster(): KubernetesClient = mock(classOf[KubernetesClient])

  /** Waits until another database session waits for a row lock. */
  private def awaitBlockedSession(): Unit =
    eventually(timeout(10.seconds), interval(20.millis)) {
      getDSLContext
        .fetchCount(
          DSL.table("pg_stat_activity"),
          DSL.condition("datname = current_database() AND wait_event_type = 'Lock'")
        ) should be > 0
    }

  private def verifyNoPodCreated(k8s: KubernetesClient): Unit =
    verify(k8s, never()).createPod(anyInt(), any(), any(), any(), any(), any(), any())

  "stopComputingUnit" should "delete the pod and keep the unit's identity and configuration" in {
    val unit = insertUnit()
    val k8s = emptyCluster()

    resourceOn(k8s).stopComputingUnit(unit.getCuid, owner).getStatus shouldBe 200

    verify(k8s).deletePod(unit.getCuid)
    val after = stored(unit)
    after.getStopTime should not be null
    after.getTerminateTime shouldBe null
    after.getName shouldBe unit.getName
    after.getUri shouldBe unit.getUri
    after.getResource shouldBe unit.getResource
  }

  it should "mark the unit's unfinished runs as killed and leave every other run alone" in {
    val unit = insertUnit()
    val unfinished = Seq(0, 1, 2, -1).map(insertRun(unit, _))
    val finished = Seq(3, 4, 5).map(status => insertRun(unit, status) -> status)
    val onAnotherUnit = insertRun(insertUnit(), 1)

    resourceOn(emptyCluster()).stopComputingUnit(unit.getCuid, owner)

    unfinished.map(statusOf) shouldBe Seq(5, 5, 5, 5)
    finished.foreach { case (eid, status) => statusOf(eid) shouldBe status }
    statusOf(onAnotherUnit) shouldBe 1
  }

  it should "let an admin stop a unit they do not own" in {
    val unit = insertUnit()

    resourceOn(emptyCluster()).stopComputingUnit(unit.getCuid, admin).getStatus shouldBe 200

    stored(unit).getStopTime should not be null
  }

  it should "refuse anyone else, whatever access was shared with them" in {
    val unit = insertUnit()
    val k8s = emptyCluster()

    Seq(writer, reader).foreach { user =>
      a[ForbiddenException] should be thrownBy
        resourceOn(k8s).stopComputingUnit(unit.getCuid, user)
    }

    verifyNoInteractions(k8s)
    stored(unit).getStopTime shouldBe null
  }

  it should "do nothing to a unit that is already stopped" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()

    resourceOn(k8s).stopComputingUnit(unit.getCuid, owner).getStatus shouldBe 200

    verifyNoInteractions(k8s)
    stored(unit).getStopTime shouldBe stoppedAt
  }

  it should "leave the unit running when its pod cannot be deleted" in {
    val unit = insertUnit()
    val run = insertRun(unit, 1)
    val k8s = emptyCluster()
    doThrow(new KubernetesClientException("no route to host")).when(k8s).deletePod(unit.getCuid)

    an[Exception] should be thrownBy resourceOn(k8s).stopComputingUnit(unit.getCuid, owner)

    stored(unit).getStopTime shouldBe null
    statusOf(run) shouldBe 1
  }

  it should "last when the unit is renamed at the same time" in {
    val unit = insertUnit()
    val k8s = emptyCluster()
    var rename: Future[Int] = null
    // The rename arrives while the stop still holds the row.
    doAnswer { _ =>
      rename = Future(
        resourceOn(k8s).renameComputingUnit(unit.getCuid, "renamed", owner).getStatus
      )
      awaitBlockedSession()
    }.when(k8s).deletePod(unit.getCuid)

    resourceOn(k8s).stopComputingUnit(unit.getCuid, owner)

    Await.result(rename, 10.seconds) shouldBe 200
    stored(unit).getName shouldBe "renamed"
    stored(unit).getStopTime should not be null
  }

  "startComputingUnit" should "launch the pod from the saved configuration" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()

    resourceOn(k8s).startComputingUnit(unit.getCuid, owner).getStatus shouldBe 200

    val env = launchedEnv(k8s, unit)
    env("BASE") shouldBe "base"
    env(EnvironmentalVariable.ENV_JAVA_OPTS) shouldBe "-Xmx2G"
    stored(unit).getStopTime shouldBe null
  }

  /** Checks that the unit's pod was launched once with its saved limits; returns its variables. */
  private def launchedEnv(
      k8s: KubernetesClient,
      unit: WorkflowComputingUnit,
      curatedImage: Option[String] = None
  ): Map[String, Any] = {
    val env: ArgumentCaptor[Map[String, Any]] = ArgumentCaptor.forClass(classOf[Map[String, Any]])
    verify(k8s, times(1)).createPod(
      eqTo(unit.getCuid.intValue()),
      eqTo("2"),
      eqTo("4Gi"),
      eqTo("1"),
      env.capture(),
      eqTo(Some("64Mi")),
      eqTo(curatedImage)
    )
    env.getValue
  }

  // The token decides whose datasets and results the pod can reach.
  it should "give the pod the owner's token when someone with write access starts it" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()

    resourceOn(k8s).startComputingUnit(unit.getCuid, writer).getStatus shouldBe 200

    val token = launchedEnv(k8s, unit)(EnvironmentalVariable.ENV_USER_JWT_TOKEN).toString
    JwtAuth.jwtConsumer.processToClaims(token).getClaimValue("userId") shouldBe 1000L
  }

  it should "let an admin start a unit they do not own" in {
    val unit = insertUnit(stopped = true)

    resourceOn(emptyCluster()).startComputingUnit(unit.getCuid, admin).getStatus shouldBe 200

    stored(unit).getStopTime shouldBe null
  }

  it should "refuse a user who may only read the unit" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()

    a[ForbiddenException] should be thrownBy
      resourceOn(k8s).startComputingUnit(unit.getCuid, reader)

    verifyNoInteractions(k8s)
    stored(unit).getStopTime shouldBe stoppedAt
  }

  it should "do nothing to a unit that is not stopped" in {
    val unit = insertUnit()
    val k8s = emptyCluster()

    resourceOn(k8s).startComputingUnit(unit.getCuid, owner).getStatus shouldBe 200

    verifyNoInteractions(k8s)
  }

  it should "answer 409 while the old pod is still shutting down" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()
    when(k8s.podExists(unit.getCuid)).thenReturn(true)

    val refused = the[ClientErrorException] thrownBy
      resourceOn(k8s).startComputingUnit(unit.getCuid, owner)

    refused.getResponse.getStatus shouldBe 409
    refused.getMessage should include("shutting down")
    // A start that failed halfway may have left the pod running.
    verify(k8s).deletePod(unit.getCuid)
    verifyNoPodCreated(k8s)
    stored(unit).getStopTime shouldBe stoppedAt
  }

  it should "keep the unit stopped when the cluster has no room for it" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()
    when(k8s.createPod(anyInt(), any(), any(), any(), any(), any(), any()))
      .thenThrow(new KubernetesClientException("exceeded quota: requests.nvidia.com/gpu"))

    the[InsufficientComputingResource] thrownBy
      resourceOn(k8s).startComputingUnit(unit.getCuid, owner) should have(
      Symbol("resourceType")("GPU")
    )

    stored(unit).getStopTime shouldBe stoppedAt
    // The cluster may have created the pod although the call failed.
    verify(k8s).deletePod(unit.getCuid)
  }

  it should "wait for a termination of the same unit, and then refuse" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()

    val start = Using.resource(newRawConnection()) { termination =>
      termination.setAutoCommit(false)
      termination
        .createStatement()
        .execute(
          "UPDATE texera_db.workflow_computing_unit SET terminate_time = now() " +
            s"WHERE cuid = ${unit.getCuid}"
        )
      val start = Future(resourceOn(k8s).startComputingUnit(unit.getCuid, owner))
      awaitBlockedSession()
      termination.commit()
      start
    }

    a[BadRequestException] should be thrownBy Await.result(start, 10.seconds)
    verifyNoPodCreated(k8s)
  }

  it should "let a termination of the same unit wait, and then delete the new pod" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()
    var termination: Future[Int] = null
    doAnswer { _ =>
      termination = Future(
        resourceOn(k8s).terminateComputingUnit(unit.getCuid, owner).getStatus
      )
      awaitBlockedSession()
      verify(k8s, never()).deletePod(unit.getCuid)
      null
    }.when(k8s).createPod(anyInt(), any(), any(), any(), any(), any(), any())

    resourceOn(k8s).startComputingUnit(unit.getCuid, owner)

    Await.result(termination, 10.seconds) shouldBe 200
    verify(k8s).deletePod(unit.getCuid)
    stored(unit).getTerminateTime should not be null
  }

  // If a start needed two connections, many starts could each hold one and wait for another.
  it should "need only one database connection" in {
    val unit = insertUnit(stopped = true, extraResource = ""","iid":1""")
    val config = createHikariConfig(getDBInstance.getJdbcUrl("postgres", uniqueDbName))
    config.setMaximumPoolSize(1)
    config.setConnectionTimeout(1000)

    Using.resource(new HikariDataSource(config)) { pool =>
      SqlServer.getInstance().replaceDSLContext(DSL.using(pool, SQLDialect.POSTGRES))
      resourceOn(emptyCluster()).startComputingUnit(unit.getCuid, writer).getStatus shouldBe 200
    }
  }

  it should "count the owner's running units, but not the stopped ones, against the limit" in {
    val units =
      Seq.fill(maxNumOfRunningComputingUnitsPerUser + 1)(
        insertUnit(stopped = true, ownerUid = fullUser.getUid)
      )
    val k8s = emptyCluster()

    units.init.foreach(unit =>
      resourceOn(k8s).startComputingUnit(unit.getCuid, writer).getStatus shouldBe 200
    )
    an[InsufficientComputingUnitQuota] should be thrownBy
      resourceOn(k8s).startComputingUnit(units.last.getCuid, writer)
    stored(units.last).getStopTime shouldBe stoppedAt

    // Stopping one unit makes room for another.
    resourceOn(k8s).stopComputingUnit(units.head.getCuid, fullUser)
    resourceOn(k8s).startComputingUnit(units.last.getCuid, writer).getStatus shouldBe 200
  }

  // An admin may check the image again while the unit is stopped. The last good digest stays until
  // the check has passed.
  it should "start from the last good version of its curated image" in {
    Seq(1 -> "ready", 3 -> "rechecking", 4 -> "recheck-failed").foreach {
      case (iid, name) =>
        val unit = insertUnit(
          stopped = true,
          extraResource = s""","iid":$iid,"curatedImage":"example/$name@sha256:old""""
        )
        val k8s = emptyCluster()

        resourceOn(k8s).startComputingUnit(unit.getCuid, owner).getStatus shouldBe 200

        launchedEnv(k8s, unit, curatedImage = Some(s"example/$name@sha256:new"))
    }
  }

  it should "refuse to start from a curated image that is no longer offered" in {
    Seq(2, 99999).foreach { iid =>
      val unit = insertUnit(stopped = true, extraResource = s""","iid":$iid""")
      val k8s = emptyCluster()

      a[ForbiddenException] should be thrownBy
        resourceOn(k8s).startComputingUnit(unit.getCuid, owner)

      verifyNoPodCreated(k8s)
      stored(unit).getStopTime shouldBe stoppedAt
    }
  }

  it should "mark a run that began while the old pod was shutting down as killed" in {
    val unit = insertUnit(stopped = true)
    val run = insertRun(unit, 1)

    resourceOn(emptyCluster()).startComputingUnit(unit.getCuid, owner)

    statusOf(run) shouldBe 5
  }

  "stopping and starting" should "refuse local, terminated and missing units" in {
    val k8s = emptyCluster()
    val local = insertUnit(unitType = WorkflowComputingUnitTypeEnum.local)
    val terminated = insertUnit(stopped = true)
    terminated.setTerminateTime(stoppedAt)
    unitDao.update(terminated)

    Seq[(Integer, SessionUser) => Any](
      resourceOn(k8s).stopComputingUnit,
      resourceOn(k8s).startComputingUnit
    ).foreach { call =>
      a[BadRequestException] should be thrownBy call(local.getCuid, owner)
      a[BadRequestException] should be thrownBy call(terminated.getCuid, owner)
      a[NotFoundException] should be thrownBy call(99999, admin)
    }
    verifyNoInteractions(k8s)
  }

  "The unit lists" should "keep their order when a unit is stopped" in {
    val owned = Seq.fill(3)(insertUnit(unitType = WorkflowComputingUnitTypeEnum.local))
    val cuids = owned.map(_.getCuid)
    // Any update makes the database store the row at another place.
    owned.head.setName("renamed")
    unitDao.update(owned.head)

    Seq(owner, writer).foreach { user =>
      resourceOn(emptyCluster())
        .listComputingUnits(user)
        .map(_.computingUnit.getCuid) shouldBe cuids
    }
    new AdminComputingUnitResource()
      .listAllComputingUnits(admin)
      .map(_.computingUnit.getCuid) shouldBe cuids
  }

  "terminateComputingUnit" should "end a stopped unit for good" in {
    val unit = insertUnit(stopped = true)
    val k8s = emptyCluster()

    resourceOn(k8s).terminateComputingUnit(unit.getCuid, owner).getStatus shouldBe 200

    stored(unit).getTerminateTime should not be null
    verify(k8s).deletePod(unit.getCuid)
  }
}
