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

package org.apache.texera.web.resource.pythonvirtualenvironment

import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.typesafe.scalalogging.LazyLogging
import io.dropwizard.auth.Auth
import org.apache.texera.auth.SessionUser
import org.apache.texera.dao.SqlStates
import org.jooq.exception.DataAccessException

import javax.ws.rs._
import javax.ws.rs.core.{MediaType, Response}
import scala.jdk.CollectionConverters._

object UserPveResource {
  case class SavePvePayload(name: String, packages: Map[String, String])
  case class PveListItem(veid: Int, name: String, packages: Map[String, String])

  private val mapper: ObjectMapper = new ObjectMapper().registerModule(DefaultScalaModule)
  private val packagesType = new TypeReference[java.util.Map[String, String]] {}
}

/**
  * The account's saved Python environments: a name and its pinned packages, kept in the
  * `virtual_environments` table until they are installed into a computing unit (which goes through
  * [[PveResource]] and the PVE websocket, on the unit). Served by the web application rather than by
  * a computing unit: a saved environment belongs to the account and involves no unit, and on
  * Kubernetes every request routed to a unit has to name one (`cuid`) to pass the gateway's
  * authorization -- which these cannot, the Environments page has no unit to name. Served from the
  * unit, they were refused there (#9767).
  */
@Path("/pve/db")
@Consumes(Array(MediaType.APPLICATION_JSON))
class UserPveResource extends LazyLogging {
  import UserPveResource._

  // --------------------------------------------------
  // List all PVEs for the current user from the database
  // --------------------------------------------------
  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  def listPves(@Auth sessionUser: SessionUser): java.util.List[PveListItem] = {
    PveManager
      .listPvesForUser(sessionUser.getUid.intValue())
      .map { stored =>
        val packages: Map[String, String] =
          try mapper.readValue(stored.packagesJson, packagesType).asScala.toMap
          catch { case _: Throwable => Map.empty[String, String] }
        PveListItem(stored.veid, stored.name, packages)
      }
      .asJava
  }

  // --------------------------------------------------
  // Save a PVE (name + packages) to the database for the current user
  // --------------------------------------------------
  @POST
  @Produces(Array(MediaType.APPLICATION_JSON))
  def savePve(payload: SavePvePayload, @Auth sessionUser: SessionUser): Response = {
    val name = Option(payload.name).map(_.trim).getOrElse("")
    if (!PveManager.isValidPveName(name)) {
      return Response.status(Response.Status.BAD_REQUEST).entity("invalid name").build()
    }
    try {
      val packagesJson = mapper.writeValueAsString(payload.packages)
      val veid = PveManager.savePve(sessionUser.getUid.intValue(), name, packagesJson)
      Response.status(Response.Status.CREATED).entity(Map("veid" -> veid).asJava).build()
    } catch {
      case e: DataAccessException if e.sqlState() == SqlStates.UNIQUE_VIOLATION =>
        Response
          .status(Response.Status.CONFLICT)
          .entity(s"""An environment named "$name" already exists.""")
          .build()
      case e: Exception =>
        logger.error("Failed to save PVE", e)
        throw new InternalServerErrorException(s"Failed to save PVE: ${e.getMessage}")
    }
  }

  // --------------------------------------------------
  // Update a PVE row owned by the current user
  // --------------------------------------------------
  @PUT
  @Path("/{veid}")
  @Produces(Array(MediaType.APPLICATION_JSON))
  def updatePve(
      @PathParam("veid") veid: Int,
      payload: SavePvePayload,
      @Auth sessionUser: SessionUser
  ): Response = {
    val name = Option(payload.name).map(_.trim).getOrElse("")
    if (!PveManager.isValidPveName(name)) {
      return Response.status(Response.Status.BAD_REQUEST).entity("invalid name").build()
    }
    try {
      val packagesJson = mapper.writeValueAsString(payload.packages)
      val updated = PveManager.updatePve(veid, sessionUser.getUid.intValue(), name, packagesJson)
      if (updated) Response.ok(Map("veid" -> veid).asJava).build()
      else Response.status(Response.Status.NOT_FOUND).build()
    } catch {
      case e: DataAccessException if e.sqlState() == SqlStates.UNIQUE_VIOLATION =>
        Response
          .status(Response.Status.CONFLICT)
          .entity(s"""An environment named "$name" already exists.""")
          .build()
      case e: Exception =>
        logger.error("Failed to update PVE", e)
        throw new InternalServerErrorException(s"Failed to update PVE: ${e.getMessage}")
    }
  }

  // --------------------------------------------------
  // Delete a PVE row owned by the current user
  // --------------------------------------------------
  @DELETE
  @Path("/{veid}")
  def deletePveFromDb(@PathParam("veid") veid: Int, @Auth sessionUser: SessionUser): Response = {
    val deleted = PveManager.deletePveFromDb(veid, sessionUser.getUid.intValue())
    if (deleted) Response.noContent().build()
    else Response.status(Response.Status.NOT_FOUND).build()
  }
}
