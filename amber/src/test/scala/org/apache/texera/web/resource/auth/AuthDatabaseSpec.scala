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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.texera.web.resource.auth

import org.apache.texera.auth.InviteOnly
import org.apache.texera.dao.{DatabaseFlatSpec, MockTexeraDB, SiteSettings}
import org.apache.texera.dao.jooq.generated.Tables.{AUTH_PROVIDER, SITE_SETTINGS, USER}
import org.apache.texera.dao.jooq.generated.enums.{ProviderTypeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{AuthProviderDao, UserDao}
import org.apache.texera.dao.jooq.generated.tables.pojos.{AuthProvider, User}
import org.jooq.impl.DSL

/** DAOs and row builders shared by the auth specs. */
private[auth] trait AuthDatabaseFixtures { self: MockTexeraDB =>
  protected var userDao: UserDao = _
  protected var authDao: AuthProviderDao = _

  protected def initializeAuthDaos(): Unit = {
    userDao = new UserDao(getDSLContext.configuration())
    authDao = new AuthProviderDao(getDSLContext.configuration())
  }

  protected def userRow(name: String, email: String, role: UserRoleEnum): User = {
    val user = new User
    user.setName(name)
    user.setEmail(email)
    user.setRole(role)
    user
  }

  /** The provider id `uid` signs in with at `providerType`, or null if it has none. */
  protected def providerIdOf(uid: Integer, providerType: ProviderTypeEnum): String =
    getDSLContext
      .select(AUTH_PROVIDER.PROVIDER_ID)
      .from(AUTH_PROVIDER)
      .where(AUTH_PROVIDER.UID.eq(uid))
      .and(AUTH_PROVIDER.PROVIDER_TYPE.eq(providerType))
      .fetchOne(AUTH_PROVIDER.PROVIDER_ID)

  protected def cleanupInviteOnlySetting(): Unit =
    getDSLContext
      .deleteFrom(SITE_SETTINGS)
      .where(SITE_SETTINGS.KEY.eq(InviteOnly.SettingKey))
      .execute()

  protected def setInviteOnly(on: Boolean, updatedBy: String): Unit =
    SiteSettings.upsert(getDSLContext, InviteOnly.SettingKey, on.toString, updatedBy)

  /** `ck_provider_credential` requires a password hash for LOCAL and only for LOCAL. */
  protected def insertProvider(
      uid: Integer,
      providerType: ProviderTypeEnum,
      providerId: String,
      passwordHash: Option[String] = None
  ): Unit = {
    val auth = new AuthProvider
    auth.setUid(uid)
    auth.setProviderType(providerType)
    auth.setProviderId(providerId)
    passwordHash.foreach(auth.setPassword)
    authDao.insert(auth)
  }
}

/** Shared embedded-Postgres base for authentication and provisioning integration specs. */
abstract class AuthDatabaseSpec(protected val emailDomain: String = "")
    extends DatabaseFlatSpec(cleanupAfterEach = true)
    with AuthDatabaseFixtures {

  override protected def onBeforeAll(): Unit = initializeAuthDaos()

  protected def userByEmail(localPart: String): User =
    userDao.fetchOneByEmail(localPart + emailDomain)

  /** Counts case-insensitively, so a duplicate differing only in case is still counted. */
  protected def userCountByEmail(localPart: String): Int =
    getDSLContext.fetchCount(USER, DSL.lower(USER.EMAIL).eq(localPart + emailDomain))

  protected def deleteUsersByEmailDomain(caseInsensitive: Boolean = false): Unit = {
    require(emailDomain.nonEmpty, "deleteUsersByEmailDomain needs a non-empty emailDomain")
    val cond =
      if (caseInsensitive) DSL.lower(USER.EMAIL).like("%" + emailDomain)
      else USER.EMAIL.like("%" + emailDomain)
    getDSLContext.deleteFrom(USER).where(cond).execute()
  }

  protected def deleteUsersByProviderType(providerType: ProviderTypeEnum): Unit =
    getDSLContext
      .deleteFrom(USER)
      .where(
        USER.UID.in(
          getDSLContext
            .select(AUTH_PROVIDER.UID)
            .from(AUTH_PROVIDER)
            .where(AUTH_PROVIDER.PROVIDER_TYPE.eq(providerType))
        )
      )
      .execute()

}
