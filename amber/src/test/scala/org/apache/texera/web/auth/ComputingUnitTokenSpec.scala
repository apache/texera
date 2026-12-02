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

package org.apache.texera.web.auth

import org.apache.texera.auth.JwtAuth.{jwtClaims, jwtConsumer, jwtToken}
import org.apache.texera.auth.JwtParser
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.jose4j.jwt.consumer.InvalidJwtException
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import javax.ws.rs.ForbiddenException

class ComputingUnitTokenSpec extends AnyFlatSpec with Matchers {

  private val user = {
    val user = new User
    user.setUid(7)
    user.setName("ada")
    user.setEmail("ada@example.com")
    user.setRole(UserRoleEnum.REGULAR)
    user
  }
  private val ofUser = s"Bearer ${jwtToken(jwtClaims(user))}"

  private def claimsOf(authorization: String) =
    jwtConsumer.processToClaims(authorization.stripPrefix("Bearer "))

  "A token for a computing unit" should "be accepted by that unit, and by no other" in {
    val forUnit = ComputingUnitToken.of(ofUser, 3)

    noException should be thrownBy ComputingUnitToken.require(forUnit, 3)
    a[ForbiddenException] should be thrownBy ComputingUnitToken.require(forUnit, 4)
  }

  it should "still say who the user is" in {
    val forUnit = ComputingUnitToken.of(ofUser, 3)
    val session = JwtParser.parseToken(forUnit.stripPrefix("Bearer ")).get()
    (session.getUid, session.getName, session.getUser.getRole) shouldBe
      ((user.getUid, user.getName, user.getRole))
  }

  it should "soon expire, whenever the token of the user does" in {
    val expires = claimsOf(ComputingUnitToken.of(ofUser, 3)).getExpirationTime.getValueInMillis
    expires should be <= System.currentTimeMillis() + 5 * 60 * 1000
    expires should be < claimsOf(ofUser).getExpirationTime.getValueInMillis
  }

  it should "only be made from the token of a user" in {
    an[InvalidJwtException] should be thrownBy ComputingUnitToken.of("Bearer made-up", 3)
  }

  "The token of a user" should "not be accepted by a computing unit" in {
    Seq(ofUser, "Bearer made-up", "").foreach { authorization =>
      a[ForbiddenException] should be thrownBy ComputingUnitToken.require(authorization, 3)
    }
  }
}
