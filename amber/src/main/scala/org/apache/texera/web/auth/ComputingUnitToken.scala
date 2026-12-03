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

import org.apache.texera.auth.JwtAuth.{jwtConsumer, jwtToken}

import javax.ws.rs.ForbiddenException
import scala.util.Try

/**
  * How a computing unit knows that a request comes from the Dashboard Service, which has checked that the
  * user may use the unit. The unit cannot check that, as it has no database.
  *
  * The Dashboard Service signs the claims of the user's token again, with the computing unit among them,
  * for a short time. What to use in the end is an open question of #5012, for example a token for
  * services (#9486).
  */
object ComputingUnitToken {

  private val UnitClaim = "computingUnitId"
  private val LifetimeInMinutes = 5f

  /**
    * @param authorization the `Authorization` header of the user, who may use the unit
    * @return the `Authorization` header for a request to the unit
    */
  def of(authorization: String, computingUnitId: Int): String = {
    val claims = jwtConsumer.processToClaims(tokenIn(authorization))
    claims.setClaim(UnitClaim, computingUnitId)
    claims.setExpirationTimeMinutesInTheFuture(LifetimeInMinutes)
    s"Bearer ${jwtToken(claims)}"
  }

  /**
    * @param authorization the `Authorization` header of a request to the unit
    * @throws ForbiddenException if the request does not come from the Dashboard Service, for this unit
    */
  def require(authorization: String, computingUnitId: Int): Unit = {
    val unit = Try(
      jwtConsumer
        .processToClaims(tokenIn(authorization))
        .getClaimValue(UnitClaim, classOf[Number])
        .intValue()
    ).toOption
    if (!unit.contains(computingUnitId)) {
      throw new ForbiddenException(
        s"Computing unit $computingUnitId only does this for the Dashboard Service."
      )
    }
  }

  private def tokenIn(authorization: String): String =
    authorization.replaceFirst("(?i)^Bearer\\s+", "")
}
