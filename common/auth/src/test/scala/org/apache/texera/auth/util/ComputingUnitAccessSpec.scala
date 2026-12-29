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

package org.apache.texera.auth.util

import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.TestRows.{newComputingUnit, newUser}
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.daos.{
  ComputingUnitUserAccessDao,
  UserDao,
  WorkflowComputingUnitDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.ComputingUnitUserAccess

// Exercises getComputingUnitAccess against an embedded Postgres seeded with a
// computing unit (cuid=100) owned by uid=1, plus a READ grant (uid=2) and a
// WRITE grant (uid=3). Covers every branch of the single-join resolution:
// missing unit, owner, explicit grant, a user with no grant, and sharing disabled.
class ComputingUnitAccessSpec extends DatabaseFlatSpec() {

  private val cuid = 100

  override protected def onBeforeAll(): Unit = {
    val config = getDSLContext.configuration()

    val userDao = new UserDao(config)
    Seq(1 -> "owner", 2 -> "reader", 3 -> "writer", 4 -> "stranger").foreach {
      case (uid, name) => userDao.insert(newUser(name, uid))
    }

    new WorkflowComputingUnitDao(config).insert(newComputingUnit("cu", uid = 1, cuid))

    val accessDao = new ComputingUnitUserAccessDao(config)
    Seq(2 -> PrivilegeEnum.READ, 3 -> PrivilegeEnum.WRITE).foreach {
      case (uid, privilege) =>
        accessDao.insert(new ComputingUnitUserAccess(cuid, uid, privilege))
    }
  }

  "getComputingUnitAccess" should "return NONE when the computing unit does not exist" in {
    ComputingUnitAccess.getComputingUnitAccess(999, 1) shouldBe PrivilegeEnum.NONE
  }

  it should "return WRITE for the owner regardless of any access row" in {
    ComputingUnitAccess.getComputingUnitAccess(cuid, 1) shouldBe PrivilegeEnum.WRITE
  }

  it should "return the granted READ privilege for a non-owner" in {
    ComputingUnitAccess.getComputingUnitAccess(
      cuid,
      2,
      sharingEnabled = true
    ) shouldBe PrivilegeEnum.READ
  }

  it should "return the granted WRITE privilege for a non-owner" in {
    ComputingUnitAccess.getComputingUnitAccess(
      cuid,
      3,
      sharingEnabled = true
    ) shouldBe PrivilegeEnum.WRITE
  }

  it should "return NONE for a user with no access row on an existing unit" in {
    ComputingUnitAccess.getComputingUnitAccess(cuid, 4) shouldBe PrivilegeEnum.NONE
  }

  it should "ignore grants while sharing is disabled, but keep the owner's WRITE" in {
    ComputingUnitAccess.getComputingUnitAccess(cuid, 1, sharingEnabled = false) shouldBe
      PrivilegeEnum.WRITE
    ComputingUnitAccess.getComputingUnitAccess(cuid, 2, sharingEnabled = false) shouldBe
      PrivilegeEnum.NONE
    ComputingUnitAccess.getComputingUnitAccess(cuid, 3, sharingEnabled = false) shouldBe
      PrivilegeEnum.NONE
  }
}
