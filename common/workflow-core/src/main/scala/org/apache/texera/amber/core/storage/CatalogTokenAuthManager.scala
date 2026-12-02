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

import org.apache.iceberg.rest.auth.{AuthManager, AuthSession, DefaultAuthSession, OAuth2Properties}
import org.apache.iceberg.rest.{HTTPHeaders, RESTClient}

/**
  * Signs a client of the REST catalog in with the token in its properties, which is used as it is.
  *
  * Iceberg's own way to use a token (`oauth2`) can renew it as well. So it makes a thread pool for every
  * table whose files are used, and that fails once the process has been asked to exit. But this is when a
  * computing unit that is stopped records how its executions end.
  *
  * @param name of the client, which Iceberg passes to every `AuthManager` that it loads
  */
class CatalogTokenAuthManager(name: String) extends AuthManager {

  override def catalogSession(
      client: RESTClient,
      properties: java.util.Map[String, String]
  ): AuthSession =
    DefaultAuthSession.of(
      HTTPHeaders.of(
        java.util.Map.of("Authorization", s"Bearer ${properties.get(OAuth2Properties.TOKEN)}")
      )
    )

  override def close(): Unit = ()
}
