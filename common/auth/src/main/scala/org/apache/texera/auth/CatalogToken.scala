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

package org.apache.texera.auth

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/**
  * A token with which a client signs in to the Iceberg catalog. Whoever has the text can use the token,
  * so it is never printed: logs and cache keys tell tokens apart by their fingerprints.
  */
final case class CatalogToken(value: String) {

  def fingerprint: String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(value.getBytes(StandardCharsets.UTF_8))
      .take(16)
      .map(byte => f"$byte%02x")
      .mkString

  override def toString: String = s"CatalogToken($fingerprint)"
}
