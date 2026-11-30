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

package org.apache.texera.web.resource.pythonvirtualenvironment

import org.apache.texera.auth.SessionUser
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.Tables.VIRTUAL_ENVIRONMENTS
import org.apache.texera.dao.jooq.generated.tables.daos.UserDao
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.resource.pythonvirtualenvironment.UserPveResource.SavePvePayload
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import javax.ws.rs.InternalServerErrorException
import javax.ws.rs.core.Response
import scala.jdk.CollectionConverters._

/**
  * The account's saved environments, against the embedded database: the rows the Environments
  * page lists, saves, renames and deletes. Nothing here involves a computing unit, which is why
  * the resource is the web application's (#9767). The unique index on (uid, name) is what
  * surfaces a duplicate as SQLSTATE 23505, so the conflict cases drive real constraint
  * violations rather than mocking the DAO.
  */
class UserPveResourceSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with BeforeAndAfterEach
    with MockTexeraDB {

  // Its own range, apart from PveResourceSpec's 8000-8999: the suites share one embedded
  // database and run in parallel in one JVM.
  private val testUid = 9000 + scala.util.Random.nextInt(1000)
  private val resource = new UserPveResource

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    val user = new User
    user.setUid(testUid)
    user.setName("user_pve_resource_spec_user")
    user.setEmail(s"user_${UUID.randomUUID()}@example.com")
    new UserDao(getDSLContext.configuration()).insert(user)
  }

  override protected def afterAll(): Unit = closeConnectionPool()

  override protected def beforeEach(): Unit =
    getDSLContext
      .deleteFrom(VIRTUAL_ENVIRONMENTS)
      .where(VIRTUAL_ENVIRONMENTS.UID.eq(testUid))
      .execute()

  // A SessionUser carrying testUid, so the resource reads the owning user without real JWT auth.
  private def sessionUser: SessionUser = {
    val user = new User
    user.setUid(testUid)
    new SessionUser(user)
  }

  // Packages Postgres refuses: JSONB cannot hold a NUL character (SQLSTATE 22P05). A database
  // failure that is not a duplicate name, reachable without mocking the DAO, so it is how the
  // generic 500 arms behind the duplicate-name guard are reached.
  private val packagesPostgresRejects = Map("numpy" -> "==1.26.0\u0000")

  // A session whose user has no id: a failure that is not the database's at all, which the
  // same arms also have to turn into a 500.
  private def sessionWithoutUid: SessionUser = new SessionUser(new User)

  "UserPveResource.listPves" should "return every row owned by the current user" in {
    PveManager.savePve(testUid, "env-1", """{"numpy":"==1.26.0"}""")
    PveManager.savePve(testUid, "env-2", "{}")

    val items = resource.listPves(sessionUser).asScala
    items.map(_.name).toSet shouldBe Set("env-1", "env-2")
    items.find(_.name == "env-1").map(_.packages) shouldBe Some(Map("numpy" -> "==1.26.0"))
  }

  it should "return an empty list when the user owns nothing" in {
    resource.listPves(sessionUser).asScala shouldBe empty
  }

  it should "list an environment whose stored packages are not a name-to-version map as having none" in {
    // The column is JSONB, so only the shape can be wrong, not the syntax.
    PveManager.savePve(testUid, "env-odd", "[1, 2]")

    val items = resource.listPves(sessionUser).asScala
    items.map(_.name) shouldBe Seq("env-odd")
    items.head.packages shouldBe empty
  }

  "UserPveResource.savePve" should "create a new row and return 201 with its id" in {
    val resp = resource.savePve(SavePvePayload("env-new", Map("numpy" -> "==1.26.0")), sessionUser)

    resp.getStatus shouldBe Response.Status.CREATED.getStatusCode
    val veid = resp.getEntity.asInstanceOf[java.util.Map[String, Int]].get("veid")
    PveManager.listPvesForUser(testUid).map(_.veid) should contain(veid)
  }

  it should "return 400 for an invalid or missing name" in {
    resource
      .savePve(SavePvePayload("bad name with spaces", Map.empty), sessionUser)
      .getStatus shouldBe Response.Status.BAD_REQUEST.getStatusCode
    resource
      .savePve(SavePvePayload(null, Map.empty), sessionUser)
      .getStatus shouldBe Response.Status.BAD_REQUEST.getStatusCode
  }

  it should "return 409, naming the environment, when the user already has one with that name" in {
    PveManager.savePve(testUid, "env-dup", "{}")

    val resp = resource.savePve(SavePvePayload("env-dup", Map.empty), sessionUser)

    resp.getStatus shouldBe Response.Status.CONFLICT.getStatusCode
    resp.getEntity shouldBe """An environment named "env-dup" already exists."""
  }

  it should "still accept the same name for a different user" in {
    val otherUid = testUid + 1
    val otherUser = new User
    otherUser.setUid(otherUid)
    otherUser.setName(s"pve_other_$otherUid")
    otherUser.setEmail(s"other_${UUID.randomUUID()}@example.com")
    val userDao = new UserDao(getDSLContext.configuration())
    userDao.insert(otherUser)
    try {
      PveManager.savePve(otherUid, "env-shared", "{}")

      val resp = resource.savePve(SavePvePayload("env-shared", Map.empty), sessionUser)

      resp.getStatus shouldBe Response.Status.CREATED.getStatusCode
    } finally {
      getDSLContext
        .deleteFrom(VIRTUAL_ENVIRONMENTS)
        .where(VIRTUAL_ENVIRONMENTS.UID.eq(otherUid))
        .execute()
      userDao.deleteById(otherUid)
    }
  }

  it should "turn a database failure other than a duplicate name into a 500 that carries the reason" in {
    val thrown = the[InternalServerErrorException] thrownBy
      resource.savePve(SavePvePayload("env-x", packagesPostgresRejects), sessionUser)

    thrown.getMessage should startWith("Failed to save PVE")
    PveManager.listPvesForUser(testUid) shouldBe empty
  }

  it should "turn a failure that is not the database's into the same 500" in {
    val thrown = the[InternalServerErrorException] thrownBy
      resource.savePve(SavePvePayload("env-x", Map.empty), sessionWithoutUid)

    thrown.getMessage should startWith("Failed to save PVE")
  }

  "UserPveResource.updatePve" should "rename an owned row and return 200" in {
    val veid = PveManager.savePve(testUid, "env-original", "{}")

    val resp = resource.updatePve(veid, SavePvePayload("env-renamed", Map.empty), sessionUser)

    resp.getStatus shouldBe Response.Status.OK.getStatusCode
    PveManager.listPvesForUser(testUid).map(_.name) shouldBe List("env-renamed")
  }

  it should "return 400 for an invalid or missing name" in {
    resource
      .updatePve(1, SavePvePayload("bad name", Map.empty), sessionUser)
      .getStatus shouldBe Response.Status.BAD_REQUEST.getStatusCode
    resource
      .updatePve(1, SavePvePayload(null, Map.empty), sessionUser)
      .getStatus shouldBe Response.Status.BAD_REQUEST.getStatusCode
  }

  it should "return 404 for a veid the user doesn't own" in {
    val resp = resource.updatePve(-1, SavePvePayload("env-x", Map.empty), sessionUser)
    resp.getStatus shouldBe Response.Status.NOT_FOUND.getStatusCode
  }

  it should "return 409 when renaming onto a name the user already uses" in {
    PveManager.savePve(testUid, "env-existing", "{}")
    val target = PveManager.savePve(testUid, "env-other", "{}")

    val resp = resource.updatePve(target, SavePvePayload("env-existing", Map.empty), sessionUser)

    resp.getStatus shouldBe Response.Status.CONFLICT.getStatusCode
    resp.getEntity shouldBe """An environment named "env-existing" already exists."""
  }

  it should "turn a database failure other than a duplicate name into a 500 that carries the reason" in {
    val veid = PveManager.savePve(testUid, "env-kept", "{}")

    val thrown = the[InternalServerErrorException] thrownBy
      resource.updatePve(veid, SavePvePayload("env-x", packagesPostgresRejects), sessionUser)

    thrown.getMessage should startWith("Failed to update PVE")
    PveManager.listPvesForUser(testUid).map(_.name) shouldBe List("env-kept")
  }

  it should "turn a failure that is not the database's into the same 500" in {
    val thrown = the[InternalServerErrorException] thrownBy
      resource.updatePve(1, SavePvePayload("env-x", Map.empty), sessionWithoutUid)

    thrown.getMessage should startWith("Failed to update PVE")
  }

  "UserPveResource.deletePveFromDb" should "delete an owned row and return 204" in {
    val veid = PveManager.savePve(testUid, "env-todelete", "{}")

    val resp = resource.deletePveFromDb(veid, sessionUser)

    resp.getStatus shouldBe Response.Status.NO_CONTENT.getStatusCode
    PveManager.listPvesForUser(testUid) shouldBe empty
  }

  it should "return 404 for a veid the user doesn't own" in {
    val resp = resource.deletePveFromDb(-1, sessionUser)
    resp.getStatus shouldBe Response.Status.NOT_FOUND.getStatusCode
  }
}
