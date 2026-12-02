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

package org.apache.texera.amber.core.storage

import com.google.common.cache.CacheBuilder
import org.apache.texera.auth.{CatalogToken, CatalogTokenIssuer}

import java.time.{Duration, Instant}

/** The token of an execution, with the namespace that it is for. */
final case class ExecutionSignIn(namespace: String, token: CatalogToken)

/**
  * Who the clients of the Iceberg catalog sign in as (`storage.iceberg.catalog.rest.auth`).
  *
  * A computing unit has one token for each execution, and an execution's token is only good for the
  * namespace of that execution. So the namespace that a client is for decides which token it uses. A
  * service signs in as itself, whatever the namespace.
  *
  * Without a token, a client does not sign in.
  *
  * @param maxExecutions how many executions can be signed in at a time. One more takes the place of the
  *                      one that has not used its token for the longest time. Nothing says when an
  *                      execution is done with its token: its last records are written after its end.
  */
class CatalogSignIn(maxExecutions: Long) {

  private val executionTokens =
    CacheBuilder.newBuilder().maximumSize(maxExecutions).build[String, CatalogToken]()
  @volatile private var serviceToken: () => Option[CatalogToken] = () => None

  /** Signs in as an execution, in its namespace only. */
  def asExecution(signIn: ExecutionSignIn): Unit =
    executionTokens.put(signIn.namespace, signIn.token)

  /** The sign-in of the execution that has `namespace`, if this JVM has it. */
  def ofExecution(namespace: String): Option[ExecutionSignIn] =
    Option(executionTokens.getIfPresent(namespace)).map(ExecutionSignIn(namespace, _))

  /**
    * Signs in as a service, with a token that is made anew when `renewAfter` has passed. A token must
    * work for much longer than that, because an operation keeps the one it started with.
    */
  def asService(
      makeToken: () => CatalogToken,
      renewAfter: Duration,
      now: () => Instant = () => Instant.now()
  ): Unit = {
    var current: Option[(CatalogToken, Instant)] = None
    serviceToken = () =>
      synchronized {
        if (!current.exists { case (_, renewAt) => now().isBefore(renewAt) }) {
          current = Some((makeToken(), now().plus(renewAfter)))
        }
        current.map { case (token, _) => token }
      }
  }

  /** The token for a client that is for `namespace`, or for no namespace in particular. */
  def tokenFor(namespace: Option[String]): Option[CatalogToken] =
    namespace.flatMap(ofExecution).map(_.token).orElse(serviceToken())
}

/** The sign-in of this JVM. As many tokens as it keeps take about 10 MB. */
object CatalogSignIn extends CatalogSignIn(maxExecutions = 10000) {

  private val ServiceTokenLifetime = Duration.ofDays(1)

  /** Signs in as the service that Lakekeeper knows as `subject`. */
  def asService(issuer: CatalogTokenIssuer, subject: String): Unit =
    asService(
      () => issuer.tokenFor(subject, ServiceTokenLifetime),
      renewAfter = ServiceTokenLifetime.dividedBy(2)
    )
}
