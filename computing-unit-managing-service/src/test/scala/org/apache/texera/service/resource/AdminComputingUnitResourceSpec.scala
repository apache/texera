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

import jakarta.annotation.security.RolesAllowed
import jakarta.ws.rs.NotFoundException
import org.apache.texera.auth.SessionUser
import org.apache.texera.common.config.KubernetesConfig
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.Tables.WORKFLOW_COMPUTING_UNIT
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{UserDao, WorkflowComputingUnitDao}
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.service.resource.ComputingUnitManagingResourceSpec.{
  localUnitOwnedBy,
  testUser
}

import java.sql.Timestamp

class AdminComputingUnitResourceSpec extends DatabaseFlatSpec() {

  // MockTexeraDB does not truncate between tests, and this endpoint lists every unit in the
  // database, so each case must start from a known-empty table — otherwise the exact-match
  // assertions below depend on the order ScalaTest happens to run the cases in. Safe to wipe
  // unqualified: MockTexeraDB provisions a fresh database per suite, so these are the only rows.
  override protected def cleanup(): Unit =
    getDSLContext.deleteFrom(WORKFLOW_COMPUTING_UNIT).execute()

  private lazy val userDao = new UserDao(getDSLContext.configuration())
  private lazy val unitDao = new WorkflowComputingUnitDao(getDSLContext.configuration())

  // The avatar column is provider-neutral; the DTO field it feeds is still named ownerAvatar.
  private def makeAdmin(uid: Int, name: String): User =
    testUser(name, s"user$uid@example.com", UserRoleEnum.ADMIN, uid, s"avatar-$uid")

  private def insertAdmin(uid: Int, name: String): User = {
    val admin = makeAdmin(uid, name)
    userDao.insert(admin)
    admin
  }

  // Only local units are used here: a kubernetes unit would make the listing reach for the real
  // KubernetesClient singleton, and its stub seam is private[util].
  private def insertTerminatedUnit(cuid: Int, ownerUid: Int, name: String): Unit = {
    val terminated = localUnitOwnedBy(cuid, ownerUid, name)
    terminated.setTerminateTime(new Timestamp(0L))
    unitDao.insert(terminated)
  }

  // The class-level @RolesAllowed(ADMIN) is what makes Jersey reject non-ADMIN callers; that this
  // spec calls the method directly is exactly why the annotation has to be asserted here. The
  // enforcement half (Jersey actually honouring it) is pinned by
  // ComputingUnitManagingServiceRunSpec, which verifies RolesAllowedDynamicFeature is registered.
  "AdminComputingUnitResource" should "declare @RolesAllowed(ADMIN) at the class level" in {
    val annotation = classOf[AdminComputingUnitResource].getAnnotation(classOf[RolesAllowed])
    annotation should not be null
    annotation.value.toSeq shouldBe Seq("ADMIN")
  }

  "listAllComputingUnits" should "return every non-terminated unit across users, marked WRITE" in {
    val admin = insertAdmin(700, "admin")
    userDao.insert(makeAdmin(701, "other"))
    unitDao.insert(localUnitOwnedBy(cuid = 700, ownerUid = 700, name = "admin-cu"))
    unitDao.insert(localUnitOwnedBy(cuid = 701, ownerUid = 701, name = "other-cu"))
    // A terminated unit must be excluded by the SQL filter.
    insertTerminatedUnit(cuid = 702, ownerUid = 701, name = "terminated-cu")

    val result = new AdminComputingUnitResource().listAllComputingUnits(new SessionUser(admin))

    result.map(_.computingUnit.getCuid.intValue()) should contain theSameElementsAs Seq(700, 701)
    all(result.map(_.accessPrivilege)) shouldBe PrivilegeEnum.WRITE
    all(result.map(_.status)) shouldBe "Running" // local units
    val byCuid = result.map(r => r.computingUnit.getCuid.intValue() -> r).toMap
    // isOwner tracks the caller; owner name/avatar are joined from the user table.
    byCuid(700).isOwner shouldBe true
    byCuid(700).ownerName shouldBe "admin"
    byCuid(700).ownerAvatar shouldBe "avatar-700"
    byCuid(701).isOwner shouldBe false
    byCuid(701).ownerName shouldBe "other"
  }

  it should "return an empty list when every unit is terminated" in {
    val admin = insertAdmin(710, "lonely-admin")
    insertTerminatedUnit(cuid = 710, ownerUid = 710, name = "only-terminated-cu")

    new AdminComputingUnitResource().listAllComputingUnits(new SessionUser(admin)) shouldBe empty
  }

  it should "return an empty list when no unit exists at all" in {
    val admin = insertAdmin(720, "empty-admin")

    new AdminComputingUnitResource().listAllComputingUnits(new SessionUser(admin)) shouldBe empty
  }

  // A caller whose own user row was deleted (or who is an admin from another realm) still sees
  // every unit, but owns none of them — isOwner must not accidentally default to true.
  it should "mark no row as owned when the caller owns none of the units" in {
    val admin = insertAdmin(730, "outsider-admin")
    userDao.insert(makeAdmin(731, "owner"))
    unitDao.insert(localUnitOwnedBy(cuid = 731, ownerUid = 731, name = "someone-elses-cu"))

    val result = new AdminComputingUnitResource().listAllComputingUnits(new SessionUser(admin))

    result should have size 1
    result.head.isOwner shouldBe false
    result.head.ownerName shouldBe "owner"
  }

  // kubernetes.enabled is false here, so the endpoint refuses; the enabled path is in
  // ComputingUnitHelpersSpec. Cancelled if an exported KUBERNETES_COMPUTING_UNIT_ENABLED would
  // reach the real client.
  "getClusterCapacity" should "answer 404 on a deployment without Kubernetes computing units" in {
    assume(
      !KubernetesConfig.kubernetesComputingUnitEnabled,
      "kubernetes.enabled is set in this environment"
    )
    val refused = intercept[NotFoundException] {
      new AdminComputingUnitResource().getClusterCapacity(new SessionUser(makeAdmin(740, "admin")))
    }
    refused.getMessage should include("Kubernetes")
  }
}
