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

package org.apache.texera.web.resource

import org.apache.texera.auth.CatalogTokenIssuer

import javax.ws.rs.core.MediaType
import javax.ws.rs.{GET, Path, Produces}

/**
  * The two documents with which Lakekeeper checks the tokens of its clients, at the address that OpenID
  * Connect gives them (`storage.iceberg.catalog.rest.auth.issuer`). They are public: they confirm a
  * token, but cannot make one. Lakekeeper does not start without the first.
  */
@Path("/catalog-auth")
@Produces(Array(MediaType.APPLICATION_JSON))
class CatalogAuthResource(issuer: CatalogTokenIssuer) {

  @GET
  @Path("/.well-known/openid-configuration")
  def configuration: Map[String, String] = issuer.configuration

  @GET
  @Path("/keys")
  def keys: String = issuer.keys
}
