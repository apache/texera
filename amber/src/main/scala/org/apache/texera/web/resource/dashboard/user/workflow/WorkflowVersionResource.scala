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

import com.flipkart.zjsonpatch.{JsonDiff, JsonPatch}
import io.dropwizard.auth.Auth
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.SessionUser
import org.apache.texera.auth.util.WorkflowAccess
import org.apache.texera.common.config.UserSystemConfig
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{WORKFLOW, WORKFLOW_VERSION}
import org.apache.texera.dao.jooq.generated.tables.daos.{WorkflowDao, WorkflowVersionDao}
import org.apache.texera.dao.jooq.generated.tables.pojos.{Workflow, WorkflowVersion}
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowResource.{
  DashboardWorkflow,
  assignNewOperatorIds,
  newUnpublishedWorkflow
}
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowVersionResource._
import org.jooq.DSLContext

import java.sql.Timestamp
import javax.annotation.security.RolesAllowed
import javax.ws.rs._
import javax.ws.rs.core.MediaType
import scala.jdk.CollectionConverters.IterableHasAsScala

/**
  * This file handles various request related to workflows versions.
  * The details of the mysql tables can be found in /sql/texera_ddl.sql
  */

object WorkflowVersionResource {
  private def context: DSLContext =
    SqlServer
      .getInstance()
      .createDSLContext()
  private def workflowDao = new WorkflowDao(context.configuration)

  /**
    * The delta a pin leaves in the history (WorkflowPublishService.pinLatest): an empty JSON Patch, so
    * replaying the row returns the content exactly as it stood when the row was written. A brand-new
    * empty workflow starts with the same row. Only [[insertNewVersion]] writes it, always in this
    * spelling, so rows are told apart by plain string comparison.
    */
  val IDENTITY_PATCH = "[]"

  /**
    * Whether this user may read the workflow's revision history.
    *
    * Read access is enough while nothing is pinned: the public copy is then the author's latest, and
    * its history is the history of what everyone can already see. A pin changes that -- replaying a
    * version folds deltas back from the author's *current* content, so handing the history to a
    * public viewer would hand them the edits the pin is holding back.
    */
  private def canReadHistory(wid: Integer, uid: Integer): Boolean =
    WorkflowAccess.hasGrantedAccess(wid, uid) ||
      (WorkflowAccess.hasReadAccess(wid, uid) &&
        Option(workflowDao.fetchOneByWid(wid)).forall(_.getPublishedContent == null))
  // constant to indicate versions should be aggregated if they are within the specified time limit
  private final val AGGREGATE_TIME_LIMIT_MILLSEC =
    UserSystemConfig.workflowVersionCollapseIntervalInMinutes * 60000
  // list of Json keys in the diff patch that are considered UNimportant
  private final val VERSION_UNIMPORTANCE_RULES = List("/operatorPositions/")
  private final val SNAPSHOT_UNIMPORTANCE_RULES = List("replace")

  /**
    * Records the first version of a new workflow: its delta from an empty document, written even
    * when the content is itself empty, so every workflow has a row its history starts from.
    */
  def insertFirstVersion(workflow: Workflow): Unit =
    insertNewVersion(
      workflow.getWid,
      JsonDiff
        .asJson(objectMapper.readTree(workflow.getContent), objectMapper.readTree("{}"))
        .toString
    )

  /**
    * Records a save's delta: the patch that takes the content about to be written back to `stored`,
    * the row as the save read it under its lock. Diffing from that read rather than from a read of
    * our own is what keeps the history and the content consistent: a pin landing between two reads
    * would otherwise freeze the old content yet mark a row that replays to the new one (see
    * WorkflowResource.saveUnderLock). No row when nothing changed, so a save that only re-sends the
    * same content leaves no trace; the caller learns which it was, since only a change is dated.
    *
    * @return whether the content changed, i.e. whether a row was written
    */
  def insertVersion(stored: Workflow, incoming: Workflow, ctx: DSLContext): Boolean = {
    val patch = JsonDiff.asJson(
      objectMapper.readTree(incoming.getContent),
      objectMapper.readTree(stored.getContent)
    )
    if (!patch.isEmpty) {
      insertNewVersion(stored.getWid, patch.toString, ctx)
    }
    !patch.isEmpty
  }

  /**
    * This function retrieves the latest version of a workflow
    *
    * @param wid
    * @return vid
    */
  def getLatestVersion(wid: Integer): Integer = {
    val versions = context
      .select(WORKFLOW_VERSION.VID)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid))
      .fetchInto(classOf[Integer])
      .asScala
      .toList
    // for backwards compatibility check, old constructed versions would follow the old design by not saving the current
    // version as an empty delta, so should do the check and create one once
    // TODO should remove the check when all versions in the DB follow latest design
    if (versions.isEmpty) {
      return insertNewVersion(wid).getVid
    }
    versions.max
  }

  /**
    * This function inserts a new version for a workflow
    *
    * @param wid
    */
  def insertNewVersion(
      wid: Integer,
      content: String = IDENTITY_PATCH,
      ctx: DSLContext = context
  ): WorkflowVersion = {
    val workflowVersion = new WorkflowVersion()
    workflowVersion.setContent(content)
    workflowVersion.setWid(wid)
    new WorkflowVersionDao(ctx.configuration).insert(workflowVersion)
    workflowVersion
  }

  /**
    * This function retrieves the content of versions from a specific workflow in a range
    *
    * @param lowerBound lower bound of the version search range
    * @param UpperBound upper bound of the search range
    * @param wid        workflow id
    * @return a list of contents as strings
    */
  def isSnapshotInRangeUnimportant(
      lowerBound: Integer,
      UpperBound: Integer,
      wid: Integer
  ): Boolean = {
    if (lowerBound == UpperBound) {
      return true
    }
    val contents = context
      .select(WORKFLOW_VERSION.CONTENT)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid))
      .and(WORKFLOW_VERSION.VID.between(lowerBound).and(UpperBound))
      .fetchInto(classOf[String])
      .asScala
      .toList
    contents.forall(content => !isSnapshotImportant(content))
  }

  /**
    * This function parses the content of the delta to determine if it is positional only
    *
    * @param versionContent
    * @return
    */
  private def isSnapshotImportant(versionContent: String): Boolean = {
    val jsonTreeIterator = objectMapper.readTree(versionContent).iterator()
    while (jsonTreeIterator.hasNext) {
      // if the change(which is marked by the key `path` using the Json patch library
      // doesn't contain any of the specified keywords then it shall be deemed important
      if (
        !SNAPSHOT_UNIMPORTANCE_RULES.exists(jsonTreeIterator.next().path("op").asText().contains)
      ) {
        return true
      }
    }
    false
  }

  /**
    * This function gives a label to each version whether it is significant or not based on a few rules
    * The reason why it is computed AFTER retrieving the list of versions is due to multiple reasons:
    * * 1. minimize the changes to the database.
    * * 2. since the frontend sends persisting workflow request often, we don't want to slow down the
    * insertion to DB because of computing the version's importance especially because the request is
    * async, the versions can quickly become inconsistent if there is delay.
    * * 3. The rules can be changed in the future so we want this logic to be changed flexibly.
    *
    * @param versions the version from DB sorted from latest to earliest
    * @return
    */
  private def encodeVersionImportance(
      currentVersions: List[WorkflowVersion],
      publicVersionId: Option[Integer]
  ): List[VersionEntry] = {
    // A pin's anchor is not a save the author made: it carries the identity patch and appears the
    // moment they pin. The one in force is always shown, so they can find the public copy and
    // restore its graph. Whether in force or superseded -- the pin has moved on, or was dropped --
    // such a row is transparent to the aggregation window: the save it was taken from lands seconds
    // before it, and letting the row open a window would fold that save away behind a row the
    // author never made.
    def isAnchor(version: WorkflowVersion): Boolean = publicVersionId.contains(version.getVid)
    def isIdentityPatch(version: WorkflowVersion): Boolean =
      version.getContent == IDENTITY_PATCH

    var lastVersionTime: Option[Timestamp] = None
    currentVersions.zipWithIndex.map {
      case (version, index) =>
        val importance =
          if (isAnchor(version)) true
          // A superseded anchor is shown only as the newest row, which is always shown.
          else if (isIdentityPatch(version)) index == 0
          // The first (latest) version is important even if it is positional.
          else if (index == 0) {
            lastVersionTime = Some(version.getCreationTime)
            true
          } else if (lastVersionTime.exists(isWithinTimeLimit(_, version.getCreationTime))) {
            // try reducing unnecessary check of positional versions
            // because parsing the Json string is expensive
            false
          } else {
            lastVersionTime = Some(version.getCreationTime)
            isVersionImportant(version.getContent)
          }
        VersionEntry(
          version.getVid,
          version.getCreationTime,
          version.getContent,
          importance,
          isAnchor(version)
        )
    }
  }

  /**
    * This function determines whether this version is still within the time range of previous versions
    *
    * @param latestTime
    * @param currentVersionTimestamp
    * @return
    */
  private def isWithinTimeLimit(
      latestTime: Timestamp,
      currentVersionTimestamp: Timestamp
  ): Boolean = {
    (latestTime.getTime - currentVersionTimestamp.getTime) < AGGREGATE_TIME_LIMIT_MILLSEC
  }

  /**
    * This function parses the content of the delta to determine if it is positional only
    *
    * @param versionContent
    * @return
    */
  private def isVersionImportant(versionContent: String): Boolean = {
    val jsonTreeIterator = objectMapper.readTree(versionContent).iterator()
    while (jsonTreeIterator.hasNext) {
      // if the change(which is marked by the key `path` using the Json patch library
      // doesn't contain any of the specified keywords then it shall be deemed important
      if (
        !VERSION_UNIMPORTANCE_RULES.exists(jsonTreeIterator.next().path("path").asText().contains)
      ) {
        return true
      }
    }
    false
  }

  /**
    * Fetches all versions of a workflow from a specific version ID to the latest version
    *
    * @param wid workflow ID to query
    * @param vid starting version ID (inclusive)
    * @return List of workflow versions ordered from latest to earliest
    */
  def fetchSubsequentVersions(
      wid: Integer,
      vid: Integer,
      context: DSLContext
  ): List[WorkflowVersion] = {
    context
      .select(WORKFLOW_VERSION.VID, WORKFLOW_VERSION.CREATION_TIME, WORKFLOW_VERSION.CONTENT)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid).and(WORKFLOW_VERSION.VID.ge(vid)))
      .orderBy(WORKFLOW_VERSION.VID.desc())
      .fetchInto(classOf[WorkflowVersion])
      .asScala
      .toList
  }

  /**
    * This function applies all the diff versions to a workflow
    *
    * @param versions list of computed delta in each version
    * @param workflow beginning workflow ( more recent)
    * @return the (old) workflow is computed after applying all the patches
    */
  def applyPatch(versions: List[WorkflowVersion], workflow: Workflow): Workflow = {
    // loop all versions and apply the patch
    for (patch <- versions) {
      workflow.setContent(
        JsonPatch
          .apply(
            objectMapper.readTree(patch.getContent),
            objectMapper.readTree(workflow.getContent)
          )
          .toString
      )
      workflow.setCreationTime(patch.getCreationTime)
      workflow.setLastModifiedTime(patch.getCreationTime)
    }
    // the checked out version is returned
    workflow
  }

  /**
    * This class is to add version importance encoding to the existing `VersionEntry` from DB
    *
    * @param vId
    * @param creationTime
    * @param content
    * @param importance false is not an important version and true is an important version
    */
  case class VersionEntry(
      vId: Integer,
      creationTime: Timestamp,
      content: String,
      importance: Boolean,
      // True for the row the Hub is serving while a version is pinned, so the author can tell at a
      // glance where the public copy sits relative to what they are editing. No row is marked while
      // a public workflow follows the author's latest.
      isCurrentlyPublic: Boolean
  )

}

@Path("/version")
@Produces(Array(MediaType.APPLICATION_JSON))
class WorkflowVersionResource {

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
      // The pinned id travels in the same statement as the rows it marks: read separately, a pin
      // committing between the two would leave no row marked, or mark one the list does not carry.
      val rows = context
        .select(
          WORKFLOW_VERSION.VID,
          WORKFLOW_VERSION.CREATION_TIME,
          WORKFLOW_VERSION.CONTENT,
          WORKFLOW.PUBLISHED_VERSION_ID
        )
        .from(WORKFLOW_VERSION)
        .join(WORKFLOW)
        .on(WORKFLOW.WID.eq(WORKFLOW_VERSION.WID))
        .where(WORKFLOW_VERSION.WID.eq(wid))
        .orderBy(WORKFLOW_VERSION.CREATION_TIME.desc())
        .fetch()
      encodeVersionImportance(
        rows.into(WORKFLOW_VERSION).into(classOf[WorkflowVersion]).asScala.toList,
        rows.asScala.headOption.flatMap(row => Option(row.get(WORKFLOW.PUBLISHED_VERSION_ID)))
      )
    }
  }

  /**
    * This method returns a particular version of a workflow given the vid and wid
    * first, list the versions of the workflow; second, from the current version(last) apply the differences until the requested version
    * third, return the requested workflow
    *
    * @param wid workflowID of the current workflow the user is working on
    * @param vid versionID of the checked-out version to be computed and returned
    * @return workflow of a particular version
    */
  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{wid}/{vid}")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def retrieveWorkflowVersion(
      @PathParam("wid") wid: Integer,
      @PathParam("vid") vid: Integer,
      @Auth sessionUser: SessionUser
  ): Workflow = {
    val user = sessionUser.getUser
    if (!canReadHistory(wid, user.getUid)) {
      throw new ForbiddenException("No sufficient access privilege.")
    } else {
      // fetch all versions equal to and subsequent to the specified version
      val versionEntries = fetchSubsequentVersions(wid, vid, context)
      // apply patch
      val currentWorkflow = workflowDao.fetchOneByWid(wid)
      // return particular version of the workflow
      val res: Workflow = applyPatch(versionEntries, currentWorkflow)
      res
    }
  }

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
