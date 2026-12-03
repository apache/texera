// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.texera.auth.util

import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.daos.UserDao
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.Locale

class OwnerAccessRegisteredUidSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB {

  private def insertUser(uid: Int, email: String, placeholder: Boolean = false): Unit = {
    val u = new User
    u.setUid(Integer.valueOf(uid))
    u.setName(s"user$uid")
    u.setEmail(email)
    u.setRole(UserRoleEnum.REGULAR)
    u.setIsPlaceholder(placeholder)
    new UserDao(getDSLContext.configuration()).insert(u)
  }

  override def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    insertUser(1, "alice@example.com")
    insertUser(2, "Bob.Smith@example.com")
    insertUser(3, "carol@example.com", placeholder = true)
    // Two accounts that differ only in case, which the plain UNIQUE on email allows.
    insertUser(4, "dave@example.com")
    insertUser(5, "Dave@example.com")
  }

  override def afterAll(): Unit = closeConnectionPool()

  private def uidOf(email: String): Option[Int] =
    OwnerAccess.registeredUid(getDSLContext, email).map(_.intValue())

  "registeredUid" should "find an account whatever the casing typed (issue #9738)" in {
    uidOf("alice@example.com") shouldBe Some(1)
    uidOf("Alice@Example.com") shouldBe Some(1)
    uidOf("bob.smith@example.com") shouldBe Some(2)
    uidOf("BOB.SMITH@EXAMPLE.COM") shouldBe Some(2)
  }

  it should "prefer the exact match when two accounts differ only in case" in {
    uidOf("dave@example.com") shouldBe Some(4)
    uidOf("Dave@example.com") shouldBe Some(5)
    uidOf(" Dave@example.com ") shouldBe Some(5)
  }

  it should "match regardless of the JVM's default locale" in {
    val saved = Locale.getDefault
    // In Turkish, "I" lowercases to a dotless "ı", which Postgres's lower() does not produce.
    Locale.setDefault(Locale.forLanguageTag("tr"))
    try uidOf("ALICE@EXAMPLE.COM") shouldBe Some(1)
    finally Locale.setDefault(saved)
  }

  it should "not find a placeholder or an unknown email" in {
    uidOf("Carol@example.com") shouldBe None
    uidOf("nobody@example.com") shouldBe None
  }
}
