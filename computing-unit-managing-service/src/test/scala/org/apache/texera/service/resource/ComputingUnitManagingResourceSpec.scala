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

import jakarta.ws.rs.{
  BadRequestException,
  ForbiddenException,
  NotFoundException,
  ServiceUnavailableException
}
import jakarta.ws.rs.core.Response
import org.apache.texera.common.config.EnvironmentalVariable
import org.apache.texera.auth.SessionUser
import org.apache.texera.common.config.KubernetesConfig.maxNumOfRunningComputingUnitsPerUser
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.tables.ComputingUnitUserAccess.COMPUTING_UNIT_USER_ACCESS
import org.apache.texera.dao.jooq.generated.enums.{
  PrivilegeEnum,
  UserRoleEnum,
  WorkflowComputingUnitTypeEnum
}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  ComputingUnitUserAccessDao,
  UserDao,
  WorkflowComputingUnitDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  ComputingUnitUserAccess,
  User,
  WorkflowComputingUnit
}
import org.apache.texera.service.resource.ComputingUnitManagingResource.{
  WorkflowComputingUnitCreationParams,
  WorkflowComputingUnitMetrics,
  WorkflowComputingUnitResourceLimit
}
import org.jooq.DSLContext

import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.CollectionHasAsScala

// Drives the per-user computing-unit endpoints against the embedded database using
// local units (so no Kubernetes calls are made).
class ComputingUnitManagingResourceSpec extends DatabaseFlatSpec() {

  import ComputingUnitManagingResourceSpec.{
    accessGrant,
    localUnitOwnedBy,
    moveStopTimeLast,
    testUser
  }

  private val uid = 800
  private lazy val user: SessionUser =
    new SessionUser(testUser("owner", "owner@example.com", uid = uid, avatar = "owner-avatar"))

  // Fixtures for the terminate tests. The units acted on are owned by "victim" (uid 901), not by
  // `user` (uid 800), so they never show up in listComputingUnits(user)'s exact-set assertion.
  private def makeUser(id: Int, name: String, role: UserRoleEnum): User =
    testUser(name, s"$name@example.com", role, id)

  private lazy val adminUser: SessionUser =
    new SessionUser(makeUser(900, "admin", UserRoleEnum.ADMIN))
  private lazy val strangerUser: SessionUser =
    new SessionUser(makeUser(902, "stranger", UserRoleEnum.REGULAR))
  private lazy val victimUser: SessionUser =
    new SessionUser(makeUser(901, "victim", UserRoleEnum.REGULAR))
  // Dedicated owner for the create tests, so the units they create never show up in
  // listComputingUnits(user)'s exact-set assertion.
  private lazy val creatorUser: SessionUser =
    new SessionUser(makeUser(903, "creator", UserRoleEnum.REGULAR))

  private def localUnit(cuid: Int, name: String): WorkflowComputingUnit =
    localUnitOwnedBy(cuid, uid, name)

  private def insertLocalUnit(cuid: Int, ownerUid: Int, name: String): Unit =
    new WorkflowComputingUnitDao(getDSLContext.configuration())
      .insert(localUnitOwnedBy(cuid, ownerUid, name))

  private def isTerminated(cuid: Int): Boolean =
    new WorkflowComputingUnitDao(getDSLContext.configuration())
      .fetchOneByCuid(cuid)
      .getTerminateTime != null

  private def unitName(cuid: Int): String =
    new WorkflowComputingUnitDao(getDSLContext.configuration())
      .fetchOneByCuid(cuid)
      .getName

  private def runningUnitCountOwnedBy(ownerUid: Int): Int =
    new WorkflowComputingUnitDao(getDSLContext.configuration())
      .fetchByUid(ownerUid)
      .asScala
      .count(_.getTerminateTime == null)

  /** Inserts an access row directly, bypassing the grant endpoint, to set up the rename tests. */
  private def grantAccess(cuid: Int, granteeUid: Int, privilege: PrivilegeEnum): Unit =
    new ComputingUnitUserAccessDao(getDSLContext.configuration())
      .insert(accessGrant(cuid, granteeUid, privilege))

  // The cpu/memory/gpu/jvm/shm quantities are ignored for local units, so the create tests only
  // vary the fields the local branch actually reads: name, unitType and uri.
  private def localCreationParams(
      name: String,
      uri: Option[String]
  ): WorkflowComputingUnitCreationParams =
    WorkflowComputingUnitCreationParams(
      name = name,
      unitType = "local",
      cpuLimit = "NaN",
      memoryLimit = "NaN",
      gpuLimit = "NaN",
      jvmMemorySize = "NaN",
      shmSize = "NaN",
      uri = uri
    )

  override protected def onBeforeAll(): Unit = {
    val userDao = new UserDao(getDSLContext.configuration())
    userDao.insert(user.getUser)
    userDao.insert(adminUser.getUser)
    userDao.insert(victimUser.getUser)
    userDao.insert(strangerUser.getUser)
    userDao.insert(creatorUser.getUser)
    val unitDao = new WorkflowComputingUnitDao(getDSLContext.configuration())
    unitDao.insert(localUnit(800, "cu-a"))
    unitDao.insert(localUnit(801, "cu-b"))
  }

  // A no-op notifier, so these tests never send real mail when SMTP is configured.
  private val resource = new ComputingUnitManagingResource((_, _) => ())

  "getComputingUnitInfo" should "return the owner's local unit with WRITE access and Running status" in {
    val info = resource.getComputingUnitInfo(800, user)

    info.computingUnit.getCuid shouldBe 800
    info.status shouldBe "Running"
    info.metrics shouldBe WorkflowComputingUnitMetrics("NaN", "NaN")
    info.isOwner shouldBe true
    info.accessPrivilege shouldBe PrivilegeEnum.WRITE
    info.ownerName shouldBe "owner"
    info.ownerAvatar shouldBe "owner-avatar"
  }

  it should "report READ access for a grantee holding READ access" in {
    insertLocalUnit(cuid = 950, ownerUid = 901, name = "shared-info-cu")
    grantAccess(950, granteeUid = 902, PrivilegeEnum.READ)

    val info = resource.getComputingUnitInfo(950, strangerUser)

    info.computingUnit.getCuid.intValue() shouldBe 950
    info.isOwner shouldBe false
    info.accessPrivilege shouldBe PrivilegeEnum.READ
    info.ownerName shouldBe "victim"
  }

  it should "report WRITE for the owner even when an access row says READ" in {
    insertLocalUnit(cuid = 9510, ownerUid = user.getUid, name = "owner-with-row-cu")
    grantAccess(9510, granteeUid = user.getUid, PrivilegeEnum.READ)
    try {
      resource.getComputingUnitInfo(9510, user).accessPrivilege shouldBe PrivilegeEnum.WRITE
    } finally {
      // Kept out of the owner's unit listing, which the tests below count.
      getDSLContext
        .deleteFrom(COMPUTING_UNIT_USER_ACCESS)
        .where(COMPUTING_UNIT_USER_ACCESS.CUID.eq(9510))
        .execute()
      new WorkflowComputingUnitDao(getDSLContext.configuration()).deleteById(9510)
    }
  }

  it should "throw NotFoundException for a nonexistent unit" in {
    a[NotFoundException] should be thrownBy resource.getComputingUnitInfo(99999, user)
  }

  "getComputingUnitMetricsEndpoint" should "return NaN metrics for an owned local unit" in {
    resource.getComputingUnitMetricsEndpoint("800", user) shouldBe
      WorkflowComputingUnitMetrics("NaN", "NaN")
  }

  it should "reject a non-owner with BadRequestException" in {
    a[BadRequestException] should be thrownBy
      resource.getComputingUnitMetricsEndpoint("800", strangerUser)
  }

  "listComputingUnits" should "return the caller's owned, non-terminated units" in {
    val result = resource.listComputingUnits(user)

    result.map(_.computingUnit.getCuid.intValue()) should contain theSameElementsAs Seq(800, 801)
    all(result.map(_.isOwner)) shouldBe true
    all(result.map(_.accessPrivilege)) shouldBe PrivilegeEnum.WRITE
    all(result.map(_.status)) shouldBe "Running"
  }

  it should "exclude terminated owned or shared units and preserve WRITE precedence when both owned and shared" in {
    moveStopTimeLast(getDSLContext)
    val lister = new SessionUser(makeUser(904, "lister", UserRoleEnum.REGULAR))
    val userDao = new UserDao(getDSLContext.configuration())
    userDao.insert(lister.getUser)

    val unitDao = new WorkflowComputingUnitDao(getDSLContext.configuration())
    val activeOwned = localUnitOwnedBy(960, lister.getUid, "active-owned")
    val terminatedOwned = localUnitOwnedBy(961, lister.getUid, "terminated-owned")
    terminatedOwned.setTerminateTime(new java.sql.Timestamp(System.currentTimeMillis()))
    val activeShared = localUnitOwnedBy(962, victimUser.getUid, "active-shared")
    val terminatedShared = localUnitOwnedBy(963, victimUser.getUid, "terminated-shared")
    terminatedShared.setTerminateTime(new java.sql.Timestamp(System.currentTimeMillis()))
    unitDao.insert(activeOwned, terminatedOwned, activeShared, terminatedShared)
    // Grant READ on both the shared unit and the caller's own unit (owned WRITE must win).
    grantAccess(960, granteeUid = lister.getUid, PrivilegeEnum.READ)
    grantAccess(962, granteeUid = lister.getUid, PrivilegeEnum.READ)
    grantAccess(963, granteeUid = lister.getUid, PrivilegeEnum.READ)

    val entries = resource
      .listComputingUnits(lister)
      .map(e => (e.computingUnit.getCuid.intValue(), e.isOwner, e.accessPrivilege))
    entries should contain theSameElementsAs Seq(
      (960, true, PrivilegeEnum.WRITE),
      (962, false, PrivilegeEnum.READ)
    )
  }

  private def checkTermination(cuid: Int, caller: SessionUser)(
      status: Int,
      terminated: Boolean
  ): Unit = {
    resource.terminateComputingUnit(cuid, caller).getStatus shouldBe status
    isTerminated(cuid) shouldBe terminated
  }

  "terminateComputingUnit" should "throw NotFoundException when terminating a missing unit" in {
    a[NotFoundException] should be thrownBy resource.terminateComputingUnit(99999, strangerUser)
    a[NotFoundException] should be thrownBy resource.terminateComputingUnit(99999, adminUser)
  }

  it should "let an admin terminate a unit it does not own" in {
    insertLocalUnit(cuid = 910, ownerUid = 901, name = "victim-cu")

    checkTermination(910, adminUser)(200, terminated = true)
  }

  it should "reject a non-admin acting on a unit it does not own with 400 and not terminate it" in {
    insertLocalUnit(cuid = 911, ownerUid = 901, name = "victim-cu-2")

    checkTermination(911, strangerUser)(400, terminated = false)
  }

  it should "let an owner terminate its own unit" in {
    insertLocalUnit(cuid = 912, ownerUid = 902, name = "stranger-own-cu")

    checkTermination(912, strangerUser)(200, terminated = true)
  }

  it should "reject a WRITE grantee with 400 and not terminate the unit" in {
    // Unlike rename, terminate requires strict ownership (or the ADMIN role), so
    // even a WRITE grantee is rejected.
    insertLocalUnit(cuid = 913, ownerUid = 901, name = "grantee-cannot-terminate")
    grantAccess(913, granteeUid = 902, PrivilegeEnum.WRITE)

    checkTermination(913, strangerUser)(400, terminated = false)
  }

  it should "return 404 when an admin terminates a nonexistent unit" in {
    a[NotFoundException] should be thrownBy resource.terminateComputingUnit(99999, adminUser)
  }

  // Records each notification and whether the termination had committed (cuids 914-919).
  private class RecordingNotifier extends ((WorkflowComputingUnit, User) => Unit) {
    val notified = ListBuffer.empty[(WorkflowComputingUnit, User)]
    var committedWhenNotified = false
    override def apply(unit: WorkflowComputingUnit, owner: User): Unit = {
      committedWhenNotified = isTerminated(unit.getCuid)
      notified += ((unit, owner))
    }
    def terminate(cuid: Int, by: SessionUser): Response =
      new ComputingUnitManagingResource(this).terminateComputingUnit(cuid, by)
  }

  it should "notify the owner after the commit when an admin terminates their unit" in {
    insertLocalUnit(cuid = 914, ownerUid = 901, name = "victim-cu-notified")
    val notifier = new RecordingNotifier

    notifier.terminate(914, adminUser).getStatus shouldBe 200

    notifier.notified.map(_._1.getCuid.intValue()) shouldBe Seq(914)
    notifier.notified.head._1.getTerminateTime should not be null
    notifier.notified.head._2.getEmail shouldBe "victim@example.com"
    notifier.committedWhenNotified shouldBe true
  }

  it should "still answer 200 when notifying the owner fails" in {
    insertLocalUnit(cuid = 918, ownerUid = 901, name = "victim-cu-notify-fails")
    val failing =
      new ComputingUnitManagingResource((_, _) => throw new RuntimeException("notifier down"))

    failing.terminateComputingUnit(918, adminUser).getStatus shouldBe 200
    isTerminated(918) shouldBe true
  }

  it should "not notify anyone when the caller owns the unit, admin or not" in {
    insertLocalUnit(cuid = 915, ownerUid = 902, name = "stranger-own-cu-2")
    insertLocalUnit(cuid = 916, ownerUid = 900, name = "admin-own-cu")
    val notifier = new RecordingNotifier

    notifier.terminate(915, strangerUser)
    notifier.terminate(916, adminUser)

    isTerminated(915) shouldBe true
    isTerminated(916) shouldBe true
    notifier.notified shouldBe empty
  }

  it should "not notify anyone when the termination is rejected or the unit is missing" in {
    insertLocalUnit(cuid = 917, ownerUid = 901, name = "victim-cu-rejected")
    val notifier = new RecordingNotifier

    notifier.terminate(917, strangerUser).getStatus shouldBe 400
    a[NotFoundException] should be thrownBy notifier.terminate(99999, adminUser)

    notifier.notified shouldBe empty
  }

  it should "not notify anyone when an admin terminates a unit its owner already terminated" in {
    // The admin page polls, so an admin can act on a row its owner removed seconds earlier.
    insertLocalUnit(cuid = 919, ownerUid = 901, name = "victim-cu-already-gone")
    resource.terminateComputingUnit(919, victimUser).getStatus shouldBe 200
    val notifier = new RecordingNotifier

    notifier.terminate(919, adminUser)

    notifier.notified shouldBe empty
  }

  // The kubernetes type is disabled in the test JVM (kubernetes.conf's enabled flag defaults to
  // false and is a load-time val), so createWorkflowComputingUnit rejects it at the supported-type
  // gate. The kubernetes-only validation behind that gate (cpu/memory/gpu limit options, shm
  // parsing and bounds, JVM-heap bound, and the running-unit quota throw) is unreachable here.

  private def checkCreationRejected(
      params: WorkflowComputingUnitCreationParams,
      message: String
  ): Unit = {
    val ex = the[ForbiddenException] thrownBy
      resource.createWorkflowComputingUnit(params, creatorUser)
    ex.getMessage should include(message)
  }

  "createWorkflowComputingUnit" should "create a local unit and report it as owned, Running and writable" in {
    val uri = "http://localhost:8085"

    val created =
      resource.createWorkflowComputingUnit(localCreationParams("local-cu", Some(uri)), creatorUser)

    val cuid = created.computingUnit.getCuid
    cuid.intValue() should be > 0
    created.computingUnit.getUid.intValue() shouldBe 903
    created.computingUnit.getName shouldBe "local-cu"
    created.computingUnit.getType shouldBe WorkflowComputingUnitTypeEnum.local
    created.computingUnit.getUri shouldBe uri
    created.computingUnit.getResource should include(s""""nodeAddresses":["$uri"]""")
    created.computingUnit.getResource should include(""""cpuLimit":"NaN"""")
    created.status shouldBe "Running"
    created.metrics shouldBe WorkflowComputingUnitMetrics("NaN", "NaN")
    created.isOwner shouldBe true
    created.accessPrivilege shouldBe PrivilegeEnum.WRITE
    created.ownerName shouldBe "creator"
    // makeUser sets no avatar, so the owner-avatar lookup resolves to null
    created.ownerAvatar shouldBe null

    // The unit is persisted, not just echoed back
    unitName(cuid) shouldBe "local-cu"
  }

  it should "reject a whitespace-only name with ForbiddenException and store nothing" in {
    val before = runningUnitCountOwnedBy(903)
    checkCreationRejected(
      localCreationParams("   ", Some("http://localhost:8085")),
      "name cannot be empty"
    )
    runningUnitCountOwnedBy(903) shouldBe before
  }

  it should "reject an unknown unit type with ForbiddenException" in {
    val params = localCreationParams("unknown-type-cu", Some("http://localhost:8085"))
      .copy(unitType = "quantum")

    checkCreationRejected(params, "Unit type 'quantum' is not allowed")
  }

  it should "reject the kubernetes type while it is disabled in the configuration" in {
    val params = localCreationParams("k8s-cu", None).copy(unitType = "kubernetes")

    checkCreationRejected(params, "Unit type 'kubernetes' is not allowed")
  }

  it should "reject a local unit without a URI" in {
    checkCreationRejected(localCreationParams("no-uri-cu", None), "URI is required")
  }

  it should "reject a local unit whose URI is blank" in {
    checkCreationRejected(localCreationParams("blank-uri-cu", Some("   ")), "URI is required")
  }

  it should "not apply the kubernetes running-unit quota to local units" in {
    // Fill the creator's quota with directly inserted local units (cuids in the 930s)
    val base = runningUnitCountOwnedBy(903)
    ((base + 1) to maxNumOfRunningComputingUnitsPerUser).foreach { i =>
      insertLocalUnit(cuid = 930 + i, ownerUid = 903, name = s"quota-filler-$i")
    }
    runningUnitCountOwnedBy(903) should be >= maxNumOfRunningComputingUnitsPerUser

    val created = resource.createWorkflowComputingUnit(
      localCreationParams("over-quota-local", Some("http://localhost:8085")),
      creatorUser
    )

    created.computingUnit.getName shouldBe "over-quota-local"
    unitName(created.computingUnit.getCuid) shouldBe "over-quota-local"
  }

  // Fixtures for the rename tests live in the 920s and are owned by "victim" (901) or
  // "stranger" (902), so they never show up in listComputingUnits(user)'s exact-set assertion.

  private def checkRename(cuid: Int, requestedName: String, caller: SessionUser)(
      status: Int,
      storedName: String
  ): Unit = {
    resource.renameComputingUnit(cuid, requestedName, caller).getStatus shouldBe status
    unitName(cuid) shouldBe storedName
  }

  "renameComputingUnit" should "let the owner rename its unit" in {
    insertLocalUnit(cuid = 920, ownerUid = 902, name = "before-rename")

    checkRename(920, "after-rename", strangerUser)(200, "after-rename")
  }

  it should "reject a non-owner without granted access with 403 and keep the name" in {
    insertLocalUnit(cuid = 921, ownerUid = 901, name = "victim-name")

    checkRename(921, "hijacked", strangerUser)(403, "victim-name")
  }

  it should "reject a grantee holding only READ access with 403 and keep the name" in {
    insertLocalUnit(cuid = 922, ownerUid = 901, name = "read-only-name")
    grantAccess(922, granteeUid = 902, PrivilegeEnum.READ)

    checkRename(922, "hijacked", strangerUser)(403, "read-only-name")
  }

  it should "let a grantee holding WRITE access rename the unit" in {
    insertLocalUnit(cuid = 923, ownerUid = 901, name = "shared-name")
    grantAccess(923, granteeUid = 902, PrivilegeEnum.WRITE)

    checkRename(923, "renamed-by-grantee", strangerUser)(200, "renamed-by-grantee")
  }

  it should "reject a blank name with 400 and keep the name" in {
    insertLocalUnit(cuid = 924, ownerUid = 902, name = "keep-me")

    checkRename(924, "   ", strangerUser)(400, "keep-me")
  }

  it should "reject an admin who neither owns nor was granted access with 403" in {
    // Unlike terminate, rename has no ADMIN bypass: the role is never consulted.
    insertLocalUnit(cuid = 951, ownerUid = 901, name = "admin-cannot-rename")

    checkRename(951, "hijacked", adminUser)(403, "admin-cannot-rename")
  }

  it should "return 404 for a nonexistent unit" in {
    a[NotFoundException] should be thrownBy
      resource.renameComputingUnit(99999, "new-name", strangerUser)
  }

  it should "propagate a database failure and keep the name" in {
    insertLocalUnit(cuid = 925, ownerUid = 902, name = "short-name")
    val oversized = "x" * 200 // the name column is VARCHAR(128)

    // The endpoint's `return Response(500)` inside the withTransaction lambda is a Scala
    // non-local return (a ControlThrowable, not a RuntimeException), so jOOQ's transaction
    // wraps it in DataAccessException("Rollback caused") and the intended 500 response is
    // never produced; this pins the actual behavior.
    a[org.jooq.exception.DataAccessException] should be thrownBy
      resource.renameComputingUnit(925, oversized, strangerUser)

    unitName(925) shouldBe "short-name"
  }

  "getComputingUnitTypes" should "list exactly the local type while kubernetes is disabled" in {
    resource.getComputingUnitTypes(user).typeOptions shouldBe List("local")
  }

  "getComputingUnitLimitOptions" should "return the configured cpu, memory and gpu options" in {
    // The values are kubernetes.conf's defaults; the test JVM does not override them.
    val options = resource.getComputingUnitLimitOptions(user)

    options.cpuLimitOptions shouldBe List("1", "2", "4")
    options.memoryLimitOptions shouldBe List("1Gi", "2Gi", "4Gi")
    options.gpuLimitOptions shouldBe List("0", "1", "2")
  }

  "getComputingUnitResourceLimit" should "return NaN limits for an owned local unit" in {
    resource.getComputingUnitResourceLimit("800", user) shouldBe
      WorkflowComputingUnitResourceLimit("NaN", "NaN", "NaN")
  }

  it should "reject a non-owner with BadRequestException" in {
    a[BadRequestException] should be thrownBy
      resource.getComputingUnitResourceLimit("800", strangerUser)
  }

  it should "throw NotFoundException for a nonexistent unit" in {
    a[NotFoundException] should be thrownBy
      resource.getComputingUnitResourceLimit("99999", user)
  }

  // Mirrors the private production list, so a name added or dropped there fails the all-set
  // case.
  private val requiredEnvNames = Seq(
    EnvironmentalVariable.ENV_FILE_SERVICE_GET_DATASET_PRESIGNED_URL_ENDPOINT,
    EnvironmentalVariable.ENV_FILE_SERVICE_UPLOAD_ONE_FILE_TO_DATASET_ENDPOINT,
    EnvironmentalVariable.ENV_AUTH_JWT_SECRET
  )

  private val payloadSize = EnvironmentalVariable.ENV_MAX_WORKFLOW_WEBSOCKET_REQUEST_PAYLOAD_SIZE_KB

  "requiredComputingUnitEnv" should "return every variable when all are set" in {
    val env = ComputingUnitManagingResource.requiredComputingUnitEnv(name => Some(s"value-$name"))
    env.keySet shouldBe requiredEnvNames.toSet
    env.values.foreach(_ should startWith("value-"))
  }

  // USER_SYS_ENABLED and SCHEDULE_GENERATOR_ENABLE_COST_BASED_SCHEDULE_GENERATOR lost their
  // conf keys (#3831, #3542); the payload size defaults to 1024 in application.conf. None of
  // the three stops a unit from starting, so none may refuse to create one.
  it should "not require a variable the unit does not need" in {
    val notNeeded = Seq(
      EnvironmentalVariable.ENV_USER_SYS_ENABLED,
      EnvironmentalVariable.ENV_SCHEDULE_GENERATOR_ENABLE_COST_BASED_SCHEDULE_GENERATOR,
      payloadSize
    )
    val env = ComputingUnitManagingResource.requiredComputingUnitEnv(name =>
      if (notNeeded.contains(name)) None else Some("set")
    )
    notNeeded.foreach(name => env.keySet should not contain name)
  }

  it should "name the missing variable and leave the ones that are set out of it" in {
    val absent = EnvironmentalVariable.ENV_AUTH_JWT_SECRET
    val thrown = intercept[ServiceUnavailableException] {
      ComputingUnitManagingResource.requiredComputingUnitEnv(name =>
        if (name == absent) None else Some("set")
      )
    }
    thrown.getMessage should include(absent)
    requiredEnvNames
      .filterNot(_ == absent)
      .foreach(name => thrown.getMessage should not include name)
  }

  // The chart renders every value as "{{ .value }}", so an unset one arrives as "".
  it should "treat a blank variable as missing" in {
    val blank = EnvironmentalVariable.ENV_AUTH_JWT_SECRET
    val thrown = intercept[ServiceUnavailableException] {
      ComputingUnitManagingResource.requiredComputingUnitEnv(name =>
        if (name == blank) Some("   ") else Some("set")
      )
    }
    thrown.getMessage should include(blank)
  }

  // AuthConfig does not trim, so a trimmed copy would verify against a different key. The
  // endpoints are trimmed by their own readers, so they need nothing here either.
  it should "hand on the value untrimmed" in {
    val env =
      ComputingUnitManagingResource.requiredComputingUnitEnv(_ => Some(" s3cret "))
    env(EnvironmentalVariable.ENV_AUTH_JWT_SECRET) shouldBe " s3cret "
  }

  // The variable is there in the pod's env, so calling it "missing" would read as wrong.
  it should "say unset or blank rather than missing" in {
    val thrown = intercept[ServiceUnavailableException] {
      ComputingUnitManagingResource.requiredComputingUnitEnv(_ => Some(" "))
    }
    thrown.getMessage should include("Unset or blank environment variable(s)")
  }

  it should "name every missing variable at once" in {
    val thrown = intercept[ServiceUnavailableException] {
      ComputingUnitManagingResource.requiredComputingUnitEnv(_ => None)
    }
    requiredEnvNames.foreach(name => thrown.getMessage should include(name))
  }

  // Spelled out rather than taken from EnvironmentalVariable, so changing the name the constant
  // holds (the one application.conf reads) fails here.
  private val stateCleanup = "WEB_SERVER_WORKFLOW_STATE_CLEANUP_IN_SECONDS"
  private val concurrentExecutions = "WEB_SERVER_MAX_CONCURRENT_EXECUTIONS"

  "optionalComputingUnitEnv" should "forward every override that is set" in {
    val set = Map(payloadSize -> "2048", stateCleanup -> "3600", concurrentExecutions -> "4")
    ComputingUnitManagingResource.optionalComputingUnitEnv(set.get) shouldBe set
  }

  // HOCON refuses " 2048" as an int, and the unit then dies at startup naming nothing.
  it should "trim what it forwards" in {
    ComputingUnitManagingResource.optionalComputingUnitEnv(_ => Some(" 2048\n")) shouldBe
      Map(payloadSize -> "2048", stateCleanup -> "2048", concurrentExecutions -> "2048")
  }

  // application.conf defaults each; forwarding "" would override a default with a value HOCON
  // cannot read as an int.
  it should "forward nothing when unset or blank" in {
    ComputingUnitManagingResource.optionalComputingUnitEnv(_ => None) shouldBe empty
    ComputingUnitManagingResource.optionalComputingUnitEnv(_ => Some("  ")) shouldBe empty
  }

  "observabilityComputingUnitEnv" should "forward collector settings and give the unit its own instance id when enabled" in {
    val enabled = Map(
      EnvironmentalVariable.ENV_OTEL_SDK_DISABLED -> "false",
      EnvironmentalVariable.ENV_OTEL_EXPORTER_OTLP_ENDPOINT -> "http://texera-otel-collector:4317",
      EnvironmentalVariable.ENV_TEXERA_OTEL_ALLOWED_HOSTS -> "texera-otel-collector",
      EnvironmentalVariable.ENV_OTEL_METRIC_EXPORT_INTERVAL -> "30000"
    )
    val env = ComputingUnitManagingResource.observabilityComputingUnitEnv(7, enabled.get)
    env(EnvironmentalVariable.ENV_OTEL_SDK_DISABLED) shouldBe "false"
    env(EnvironmentalVariable.ENV_OTEL_EXPORTER_OTLP_ENDPOINT) shouldBe
      "http://texera-otel-collector:4317"
    env(EnvironmentalVariable.ENV_OTEL_RESOURCE_ATTRIBUTES) shouldBe
      "service.instance.id=computing-unit-7"
  }

  // Each unit must be distinguishable, so a unit never inherits the manager's instance id.
  it should "replace an inherited service.instance.id with the unit's own, keeping other attributes" in {
    val lookup: String => Option[String] = Map(
      EnvironmentalVariable.ENV_OTEL_EXPORTER_OTLP_ENDPOINT -> "http://texera-otel-collector:4317",
      EnvironmentalVariable.ENV_OTEL_RESOURCE_ATTRIBUTES ->
        "deployment.environment=staging,service.instance.id=manager,service.namespace=texera"
    ).get
    val attrs = ComputingUnitManagingResource
      .observabilityComputingUnitEnv(8, lookup)(EnvironmentalVariable.ENV_OTEL_RESOURCE_ATTRIBUTES)
    attrs should include("deployment.environment=staging")
    attrs should include("service.namespace=texera")
    attrs should include("service.instance.id=computing-unit-8")
    attrs should not include "service.instance.id=manager"
  }

  // Telemetry stays opt-in: with no collector endpoint the unit is left default-off.
  it should "forward nothing when no collector endpoint is configured" in {
    ComputingUnitManagingResource.observabilityComputingUnitEnv(1, _ => None) shouldBe empty
    val blankEndpoint = Map(EnvironmentalVariable.ENV_OTEL_EXPORTER_OTLP_ENDPOINT -> "   ")
    ComputingUnitManagingResource.observabilityComputingUnitEnv(1, blankEndpoint.get) shouldBe empty
  }

}

object ComputingUnitManagingResourceSpec {

  /** What the migration does. The generated classes have stop_time in the middle. */
  private[resource] def moveStopTimeLast(ctx: DSLContext): Unit = {
    ctx.execute("ALTER TABLE texera_db.workflow_computing_unit DROP COLUMN stop_time")
    ctx.execute("ALTER TABLE texera_db.workflow_computing_unit ADD COLUMN stop_time TIMESTAMP")
  }

  // No credentials: they live in auth_provider now, and these specs exercise computing units
  // rather than login, so the users need none.
  private[service] def testUser(
      name: String,
      email: String,
      role: UserRoleEnum = UserRoleEnum.REGULAR,
      uid: Integer = null,
      avatar: String = null
  ): User = {
    val user = new User()
    user.setUid(uid)
    user.setName(name)
    user.setEmail(email)
    user.setRole(role)
    user.setAvatar(avatar)
    user
  }

  private[resource] def localUnitOwnedBy(
      cuid: Int,
      ownerUid: Int,
      name: String
  ): WorkflowComputingUnit =
    testUnit(cuid, ownerUid, WorkflowComputingUnitTypeEnum.local, name)

  private[service] def testUnit(
      cuid: Int,
      ownerUid: Int,
      unitType: WorkflowComputingUnitTypeEnum,
      name: String = null
  ): WorkflowComputingUnit = {
    val unit = new WorkflowComputingUnit()
    unit.setCuid(cuid)
    unit.setUid(ownerUid)
    unit.setName(name)
    unit.setType(unitType)
    unit
  }

  private[resource] def accessGrant(
      cuid: Integer,
      granteeUid: Integer,
      privilege: PrivilegeEnum
  ): ComputingUnitUserAccess = {
    val access = new ComputingUnitUserAccess()
    access.setCuid(cuid)
    access.setUid(granteeUid)
    access.setPrivilege(privilege)
    access
  }
}
