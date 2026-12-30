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

package org.apache.texera.web.resource.dashboard.user.workflow

import com.flipkart.zjsonpatch.JsonDiff
import io.dropwizard.auth.Auth
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.SessionUser
import org.apache.texera.auth.util.WorkflowAccess
import org.apache.texera.common.config.UserSystemConfig
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{WORKFLOW, WORKFLOW_VERSION}
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.daos.{WorkflowDao, WorkflowVersionDao}
import org.apache.texera.dao.jooq.generated.tables.pojos.{Workflow, WorkflowVersion}
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowResource.{
  DashboardWorkflow,
  assignNewOperatorIds,
  newUnpublishedWorkflow
}
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowVersionResource._
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowRevisionResolver.{
  MacroSource,
  MacroPin
}
import org.jooq.DSLContext

import java.sql.Timestamp
import javax.annotation.security.RolesAllowed
import javax.ws.rs._
import javax.ws.rs.core.MediaType
import scala.jdk.CollectionConverters._

/**
  * This file handles various request related to workflows versions.
  * The details of the mysql tables can be found in /sql/texera_ddl.sql
  */

object WorkflowVersionResource {
  private def context: DSLContext =
    SqlServer
      .getInstance()
      .createDSLContext()

  /**
    * Whether this user may read the workflow's revision history.
    *
    * Read access is enough while nothing is pinned: the public copy is then the author's latest, and
    * its history is the history of what everyone can already see. A pin changes that -- replaying a
    * version folds deltas back from the author's *current* content, so handing the history to a
    * public viewer would hand them the edits the pin is holding back.
    */
  private def canReadHistory(wid: Integer, uid: Integer, db: DSLContext = context): Boolean =
    WorkflowAccess.getPrivilege(wid, uid, db) != PrivilegeEnum.NONE ||
      db.fetchExists(
        WORKFLOW,
        WORKFLOW.WID.eq(wid),
        WORKFLOW.IS_PUBLIC.isTrue,
        WORKFLOW.PUBLISHED_CONTENT.isNull
      )
  private val aggregateInterval = UserSystemConfig.workflowVersionCollapseIntervalInMinutes * 60000L

  /** Store the inverse patch for each save. The first save rolls back to an empty document. */
  def insertVersion(
      workflow: Workflow,
      insertingNewWorkflow: Boolean,
      db: DSLContext = context
  ): Unit = {
    val wid = workflow.getWid
    val previous =
      if (insertingNewWorkflow) objectMapper.createObjectNode()
      else objectMapper.readTree(new WorkflowDao(db.configuration).fetchOneByWid(wid).getContent)
    val patch = JsonDiff.asJson(objectMapper.readTree(workflow.getContent), previous)
    if (insertingNewWorkflow || !patch.isEmpty) insertNewVersion(wid, patch.toString, db)
  }

  /** Backfill a baseline only for legacy workflows that have no history. */
  def getLatestVersion(wid: Integer): Integer =
    Option(
      context
        .select(org.jooq.impl.DSL.max(WORKFLOW_VERSION.VID))
        .from(WORKFLOW_VERSION)
        .where(WORKFLOW_VERSION.WID.eq(wid))
        .fetchSingle()
        .value1()
    )
      .getOrElse(insertNewVersion(wid).getVid)

  /**
    * This function inserts a new version for a workflow
    *
    * @param wid
    */
  def insertNewVersion(
      wid: Integer,
      content: String = "[]",
      db: DSLContext = context
  ): WorkflowVersion = {
    val workflowVersion = new WorkflowVersion()
    workflowVersion.setContent(content)
    workflowVersion.setWid(wid)
    new WorkflowVersionDao(db.configuration).insert(workflowVersion)
    workflowVersion
  }

  def isSnapshotInRangeUnimportant(
      lowerBound: Integer,
      UpperBound: Integer,
      wid: Integer
  ): Boolean =
    lowerBound == UpperBound || context
      .select(WORKFLOW_VERSION.CONTENT)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid))
      .and(WORKFLOW_VERSION.VID.between(lowerBound).and(UpperBound))
      .fetch(WORKFLOW_VERSION.CONTENT)
      .asScala
      .forall(content => !isSnapshotImportant(content))

  private def isSnapshotImportant(content: String): Boolean =
    objectMapper
      .readTree(content)
      .elements()
      .asScala
      .exists(op => !op.path("op").asText().contains("replace"))

  private def isVersionImportant(content: String): Boolean =
    objectMapper
      .readTree(content)
      .elements()
      .asScala
      .exists(op => !op.path("path").asText().contains("/operatorPositions/"))

  private def isWithinTimeLimit(latest: Timestamp, current: Timestamp): Boolean =
    latest.getTime - current.getTime < aggregateInterval

  /** The newest save is always visible. Only inspect patches at the start of each older group. */
  private def encodeVersionImportance(versions: List[WorkflowVersion]): List[VersionEntry] = {
    var boundary = Option.empty[Timestamp]
    versions.map { v =>
      val time = v.getCreationTime
      val important =
        if (boundary.exists(isWithinTimeLimit(_, time))) false
        else {
          val visible = boundary.isEmpty || isVersionImportant(v.getContent)
          boundary = Some(time)
          visible
        }
      VersionEntry(v.getVid, time, v.getContent, important)
    }
  }

  case class VersionEntry(
      vId: Integer,
      creationTime: Timestamp,
      content: String,
      importance: Boolean
  )

}

@Path("/version")
@Produces(Array(MediaType.APPLICATION_JSON))
class WorkflowVersionResource {

  @GET
  @Path("/{wid}/macro-source")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def macroSource(
      @PathParam("wid") wid: Integer,
      @QueryParam("id") id: String,
      @QueryParam("head") head: Boolean,
      @Auth user: SessionUser
  ): MacroSource =
    WorkflowRevisionResolver.source(wid, id, head, user.getUid)

  /** A pinned revision names the result of its save. Its own inverse patch must never be applied. */
  @GET
  @Path("/{wid}/macro")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def pinMacro(
      @PathParam("wid") wid: Integer,
      @QueryParam("id") id: String,
      @QueryParam("version") selected: Integer,
      @Auth user: SessionUser
  ): MacroPin =
    WorkflowRevisionResolver.pin(wid, id, selected, user.getUid)

  /**
    * This method returns the versions of a workflow given by its ID
    *
    * @return versions[]
    */
  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{wid}")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def retrieveVersionsOfWorkflow(
      @PathParam("wid") wid: Integer,
      @Auth sessionUser: SessionUser
  ): List[VersionEntry] = {
    val user = sessionUser.getUser
    if (!canReadHistory(wid, user.getUid)) {
      List()
    } else {
      encodeVersionImportance(
        context
          .select(WORKFLOW_VERSION.VID, WORKFLOW_VERSION.CREATION_TIME, WORKFLOW_VERSION.CONTENT)
          .from(WORKFLOW_VERSION)
          .where(WORKFLOW_VERSION.WID.eq(wid))
          .orderBy(WORKFLOW_VERSION.CREATION_TIME.desc(), WORKFLOW_VERSION.VID.desc())
          .fetchInto(classOf[WorkflowVersion])
          .asScala
          .toList
      )
    }
  }

  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{wid}/{vid}")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def retrieveWorkflowVersion(
      @PathParam("wid") wid: Integer,
      @PathParam("vid") vid: Integer,
      @Auth sessionUser: SessionUser
  ): Workflow = WorkflowRevisionResolver.history(wid, vid, sessionUser.getUid)

  @POST
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/clone/{vid}")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def cloneVersion(
      @PathParam("vid") vid: Integer,
      @Auth sessionUser: SessionUser,
      requestBody: java.util.Map[String, Int]
  ): Integer = {
    val displayedVersionId = requestBody.get("displayedVersionId")

    // Fetch the workflow ID (`wid`) associated with the specified version (`vid`)
    val versionRecord = Option(
      context
        .select(WORKFLOW_VERSION.WID)
        .from(WORKFLOW_VERSION)
        .where(WORKFLOW_VERSION.VID.eq(vid))
        .fetchOne()
    ).getOrElse {
      throw new NotFoundException(s"Version ID $vid not found.")
    }
    val wid = versionRecord.get(WORKFLOW_VERSION.WID)
    // Use retrieveWorkflowVersion to get the specified version of the workflow
    val workflowVersion = retrieveWorkflowVersion(wid, vid, sessionUser)
    // Generate a new name for the cloned workflow
    val newWorkflowName = s"${workflowVersion.getName}_v${displayedVersionId}_copy"
    // Create a new workflow based on the retrieved version
    val workflowResource = new WorkflowResource()
    val newWorkflow: DashboardWorkflow =
      try {
        workflowResource.createWorkflow(
          newUnpublishedWorkflow(
            newWorkflowName,
            workflowVersion.getDescription,
            assignNewOperatorIds(workflowVersion.getContent),
            // carry the workflow's current default-view preference onto the clone
            workflowVersion.getDefaultView
          ),
          sessionUser
        )
      } catch {
        case e: Exception =>
          throw new InternalServerErrorException(
            "An error occurred while creating the cloned workflow."
          )
      }
    newWorkflow.workflow.getWid
  }
}
