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

package org.apache.texera.service.resource

import jakarta.annotation.security.PermitAll
import jakarta.ws.rs.core.{MediaType, Response}
import jakarta.ws.rs.{GET, Path, PathParam, Produces}
import org.apache.texera.dao.SiteSettings
import org.apache.texera.service.pages.PageDefaults

/**
  * Serves the configurable pages to anyone, signed in or not. One page per request, so they stay
  * out of the `/config/settings/public` payload that every visitor loads. Admins save a page
  * through `PUT /config/settings/{key}`, which checks it first.
  */
@Path("/config/pages")
@Produces(Array(MediaType.APPLICATION_JSON))
class PagesResource {

  @GET
  @PermitAll
  @Path("/{page}")
  def getPage(@PathParam("page") page: String): Response =
    PageDefaults.settingKeys.get(page) match {
      case Some(key) =>
        // A failed read throws (500) instead of serving the default, which would hide an admin's page.
        val saved = SiteSettings.lookup(key).get.filter(_.nonEmpty)
        Response.ok(saved.getOrElse(PageDefaults(page))).build()
      case None => Response.status(Response.Status.NOT_FOUND).build()
    }
}
