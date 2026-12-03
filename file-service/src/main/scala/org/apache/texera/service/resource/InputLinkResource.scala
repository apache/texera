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

import io.dropwizard.auth.Auth
import jakarta.annotation.security.RolesAllowed
import jakarta.ws.rs._
import jakarta.ws.rs.core.MediaType
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.storage.{FileResolver, InputLink, LakeFSInputFileLocator}
import org.apache.texera.auth.SessionUser
import org.apache.texera.service.util.LakeFSExceptionHandler.withLakeFSErrorHandling
import org.apache.texera.service.util.ObjectStorePresigner

import java.time.Duration

object InputLinkResource {

  /** An operator opens its file as soon as it has the link, so the link does not have to last. */
  private lazy val presigner = ObjectStorePresigner.forInputLinks(Duration.ofMinutes(15))
}

/**
  * Gives a computing unit a link to an input file by its name. It is only for a file whose name an
  * operator learns during the execution: the links to all other files are in the physical plan.
  */
@Path("/input-link")
@Produces(Array(MediaType.APPLICATION_JSON))
class InputLinkResource(presigner: ObjectStorePresigner) {

  // Jersey makes the resource with this one.
  def this() = this(InputLinkResource.presigner)

  /**
    * @param name /dataset/ownerEmail/datasetName/versionName/file, or /model/... for a model
    * @return a link for the address at which computing units reach the object store. It is 404 if
    *         the user may not read the file, as if there were none.
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def getInputLink(@QueryParam("name") name: String, @Auth user: SessionUser): InputLink =
    try withLakeFSErrorHandling(s"finding the file '$name'") {
      presigner.linkTo(
        LakeFSInputFileLocator.locate(FileResolver.resolveForUser(name, user.getUid))
      )
    } catch {
      case _: FileNotFoundException => throw new NotFoundException(s"$name was not found.")
    }
}
