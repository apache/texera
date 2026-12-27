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

package org.apache.texera.web.resource.dashboard

import org.apache.texera.auth.util.OwnerAccess
import org.apache.texera.dao.jooq.generated.Tables._
import org.apache.texera.dao.jooq.generated.tables.pojos.Workflow
import org.apache.texera.web.resource.dashboard.DashboardResource.DashboardClickableFileEntry
import org.apache.texera.web.resource.dashboard.FulltextSearchQueryUtils._
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowPublishService
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowResource.DashboardWorkflow
import org.jooq.impl.DSL

import java.sql.Timestamp
import org.jooq.{Condition, Field, GroupField, Record, TableLike}

import scala.jdk.CollectionConverters.CollectionHasAsScala
import org.apache.texera.dao.jooq.generated.enums.{DefaultViewEnum, PrivilegeEnum}

object WorkflowSearchQueryBuilder extends SearchQueryBuilder {

  /**
    * The caller's own `workflow_of_user` row, when the workflow is theirs. Joined under its own
    * name because the select list is built once, without a user id: the owner join beside it names
    * the author of every row, and cannot say whether that author is the caller.
    */
  private val callerOwnership = WORKFLOW_OF_USER.as("caller_ownership")

  /**
    * Granted access, per row, as `grantedAccessCondition` reads once the joins are restricted to
    * the caller: an access row of their own, or the workflow is theirs.
    */
  private val grantedToCaller: Condition =
    WORKFLOW_USER_ACCESS.UID.isNotNull.or(callerOwnership.UID.isNotNull)

  /** When the version on public show was taken; NULL while following. */
  private val pinnedVersionTime: Field[Timestamp] = DSL.field(
    DSL
      .select(WORKFLOW_VERSION.CREATION_TIME)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.VID.eq(WORKFLOW.PUBLISHED_VERSION_ID))
  )

  /**
    * The date a row is listed, sorted and filtered by. A viewer with granted access reaches the
    * working copy and is dated by it; anyone else is shown the pinned version, so its date -- the
    * one the detail page shows them -- and the working copy's while nothing is pinned. Per row, so
    * the date filter can take it; the select list aggregates it, like every other column that
    * depends on the caller.
    */
  private val shownModifiedTime: Field[Timestamp] =
    DSL
      .when(grantedToCaller, WORKFLOW.LAST_MODIFIED_TIME)
      .otherwise(DSL.nvl(pinnedVersionTime, WORKFLOW.LAST_MODIFIED_TIME))

  override val mappedResourceSchema: UnifiedResourceSchema = {
    UnifiedResourceSchema(
      resourceType = DSL.inline(SearchQueryBuilder.WORKFLOW_RESOURCE_TYPE),
      name = WORKFLOW.NAME,
      description = WORKFLOW.DESCRIPTION,
      creationTime = WORKFLOW.CREATION_TIME,
      wid = WORKFLOW.WID,
      // Not the stored column: the date of the copy the caller is shown, so a listing sorts by the
      // date it prints. Read back by alias, like the default view.
      lastModifiedTime = DSL.max(shownModifiedTime).as("workflow_shown_modified_time"),
      executionTime = DSL.field(
        DSL
          .select(DSL.max(WORKFLOW_EXECUTIONS.STARTING_TIME))
          .from(WORKFLOW_EXECUTIONS)
          .join(WORKFLOW_VERSION)
          .on(WORKFLOW_EXECUTIONS.VID.eq(WORKFLOW_VERSION.VID))
          .where(WORKFLOW_VERSION.WID.eq(WORKFLOW.WID))
      ),
      workflowUserAccess = WORKFLOW_USER_ACCESS.PRIVILEGE,
      uid = WORKFLOW_OF_USER.UID,
      ownerId = WORKFLOW_OF_USER.UID,
      userName = USER.NAME,
      workflowCoverImage = DSL.max(WORKFLOW_COVER_IMAGE.IMAGE).as("workflow_cover_image"),
      workflowDefaultView = WORKFLOW.DEFAULT_VIEW.as("workflow_default_view"),
      // The isNotNull guard because isDistinctFrom would read a NULL pin as different content, and
      // every unpinned public workflow would report drift. Aggregated to stay out of the GROUP BY,
      // which would otherwise group the search by two TEXT columns.
      workflowHasUnpublishedChanges = DSL
        .boolOr(
          WORKFLOW.PUBLISHED_CONTENT.isNotNull
            .and(WorkflowPublishService.pinDiffersFromWorkingCopy)
        )
        .as("workflow_has_unpublished_changes"),
      // What a viewer without granted access is shown instead of the author's live metadata. NULL
      // while following, which the reader treats as "show the live values".
      workflowPublishedName = DSL.max(WORKFLOW.PUBLISHED_NAME).as("workflow_published_name"),
      workflowPublishedDescription =
        DSL.max(WORKFLOW.PUBLISHED_DESCRIPTION).as("workflow_published_description"),
      // The view belongs with the name and the description: a card that opens the frozen copy in
      // the author's live view would offer a Form View over a graph that carries no form.
      workflowPublishedDefaultView =
        DSL.max(WORKFLOW.PUBLISHED_DEFAULT_VIEW).as("workflow_published_default_view"),
      // The joins are already restricted to the caller, so this needs no user id of its own.
      viewerHasGrantedAccess = DSL.boolOr(grantedToCaller).as("viewer_has_granted_access")
    )
  }

  override protected def constructFromClause(
      uid: Integer,
      params: DashboardResource.SearchQueryParams,
      includePublic: Boolean = false
  ): TableLike[_] = {
    val baseQuery = WORKFLOW
      .leftJoin(WORKFLOW_USER_ACCESS)
      .on(WORKFLOW_USER_ACCESS.WID.eq(WORKFLOW.WID))
      .and(if (uid == null) DSL.falseCondition() else WORKFLOW_USER_ACCESS.UID.eq(uid))
      .leftJoin(callerOwnership)
      .on(callerOwnership.WID.eq(WORKFLOW.WID))
      .and(if (uid == null) DSL.falseCondition() else callerOwnership.UID.eq(uid))
      .leftJoin(WORKFLOW_OF_USER)
      .on(WORKFLOW_OF_USER.WID.eq(WORKFLOW.WID))
      .leftJoin(USER)
      .on(USER.UID.eq(WORKFLOW_OF_USER.UID))
      .leftJoin(WORKFLOW_COVER_IMAGE)
      .on(WORKFLOW_COVER_IMAGE.WID.eq(WORKFLOW.WID))

    val condition =
      if (uid == null) {
        WORKFLOW.IS_PUBLIC.eq(true)
      } else {
        val privateAccessCondition = grantedAccessCondition(uid)
        if (includePublic) privateAccessCondition.or(WORKFLOW.IS_PUBLIC.eq(true))
        else privateAccessCondition
      }

    baseQuery.where(condition)
  }

  /** Rows the user owns or was granted, as opposed to rows they see only because it is public. */
  private def grantedAccessCondition(uid: Integer): Condition =
    if (uid == null) DSL.falseCondition()
    else WORKFLOW_USER_ACCESS.UID.eq(uid).or(WORKFLOW_OF_USER.UID.eq(uid))

  /**
    * The three searchable columns carrying one copy. They travel together because a pin freezes them
    * together: a filter over content alone would match a pinned workflow on a title no public viewer
    * has seen.
    */
  private case class WorkflowCopy(
      name: Field[String],
      description: Field[String],
      content: Field[String]
  )

  private val workingCopy =
    WorkflowCopy(WORKFLOW.NAME, WORKFLOW.DESCRIPTION, WORKFLOW.CONTENT)
  private val pinnedCopy =
    WorkflowCopy(
      WORKFLOW.PUBLISHED_NAME,
      WORKFLOW.PUBLISHED_DESCRIPTION,
      WORKFLOW.PUBLISHED_CONTENT
    )

  /**
    * Applies a filter to whichever copy the user is allowed to see: one search can return both their
    * own workflows and public ones, and a pinned public one must not turn up on keywords that exist
    * only behind the pin. A disjunction of guarded filters over bare columns rather than a CASE, so
    * each side stays eligible for its own PGroonga index.
    */
  private def onVisibleCopy(
      uid: Integer,
      includePublic: Boolean
  )(build: WorkflowCopy => Condition): Condition = {
    val onWorkingCopy = build(workingCopy).and(grantedAccessCondition(uid))
    val onPublicCopy = WORKFLOW.IS_PUBLIC
      .eq(true)
      .and(
        // Following leaves the pinned columns NULL, and the public copy is then the working one.
        build(pinnedCopy)
          .or(WORKFLOW.PUBLISHED_CONTENT.isNull.and(build(workingCopy)))
      )
    if (uid == null) onPublicCopy
    else if (includePublic) onWorkingCopy.or(onPublicCopy)
    else onWorkingCopy
  }

  override protected def constructWhereClause(
      uid: Integer,
      params: DashboardResource.SearchQueryParams,
      includePublic: Boolean
  ): Condition = {
    val splitKeywords = params.keywords.asScala
      .flatMap(_.split("[+\\-()<>~*@\"]"))
      .filter(_.nonEmpty)
      .toSeq
    getDateFilter(
      params.creationStartDate,
      params.creationEndDate,
      WORKFLOW.CREATION_TIME
    )
      // The modification-date filter, on the date the caller is shown
      .and(
        getDateFilter(
          params.modifiedStartDate,
          params.modifiedEndDate,
          shownModifiedTime
        )
      )
      // Apply workflowID filter
      .and(getContainsFilter(params.workflowIDs, WORKFLOW.WID))
      // Apply owner filter
      .and(getContainsFilter(params.owners, USER.EMAIL))
      // Apply operators filter
      .and(
        if (params.operators.isEmpty) DSL.noCondition()
        else
          onVisibleCopy(uid, includePublic)(copy =>
            getOperatorsFilter(params.operators, copy.content)
          )
      )
      // Apply fulltext search filter
      .and(
        if (splitKeywords.isEmpty) DSL.noCondition()
        else
          onVisibleCopy(uid, includePublic)(copy =>
            getFullTextSearchFilter(
              splitKeywords,
              List(copy.name, copy.description, copy.content)
            )
          )
      )
  }

  override protected def getGroupByFields: Seq[GroupField] = {
    Seq(
      WORKFLOW.NAME,
      WORKFLOW.DESCRIPTION,
      WORKFLOW.CREATION_TIME,
      WORKFLOW.WID,
      WORKFLOW.LAST_MODIFIED_TIME,
      WORKFLOW_USER_ACCESS.PRIVILEGE,
      WORKFLOW_OF_USER.UID,
      USER.NAME
    )
  }

  override def toEntryImpl(
      uid: Integer,
      record: Record
  ): DashboardResource.DashboardClickableFileEntry = {
    val workflow = record.into(WORKFLOW).into(classOf[Workflow])
    // The select lists specific columns, so the POJO built from the record does not carry these
    // two: the view, which the listing would otherwise forget on every refresh, and the date, which
    // is that of the copy the caller is shown rather than the stored column.
    workflow.setDefaultView(record.get("workflow_default_view", classOf[DefaultViewEnum]))
    workflow.setLastModifiedTime(record.get("workflow_shown_modified_time", classOf[Timestamp]))

    // A viewer here only because the workflow is public sees the pinned name and description, the
    // same copy the detail page serves -- otherwise a listing would advertise a title that opening it
    // does not show. Both are NULL while following, which leaves the live values in place.
    // Unknown counts as not granted: the reverse is the leak.
    val isOwner = uid != null && record.into(WORKFLOW_OF_USER).getUid == uid
    val granted = isOwner || Option(
      record.get("viewer_has_granted_access", classOf[java.lang.Boolean])
    ).exists(_.booleanValue())
    if (!granted) {
      Option(record.get("workflow_published_name", classOf[String])).foreach(workflow.setName)
      Option(record.get("workflow_published_description", classOf[String]))
        .foreach(workflow.setDescription)
      Option(record.get("workflow_published_default_view", classOf[DefaultViewEnum]))
        .foreach(workflow.setDefaultView)
    }

    val dw = DashboardWorkflow(
      isOwner,
      OwnerAccess
        .privilege(isOwner, record.get(WORKFLOW_USER_ACCESS.PRIVILEGE, classOf[PrivilegeEnum]))
        .toString,
      record.into(USER).getName,
      workflow,
      record.into(USER).getUid,
      Option(record.get("workflow_cover_image", classOf[String])),
      // Null for the resource types that do not define the column at all.
      Option(record.get("workflow_has_unpublished_changes", classOf[java.lang.Boolean]))
        .exists(_.booleanValue())
    )
    DashboardClickableFileEntry(SearchQueryBuilder.WORKFLOW_RESOURCE_TYPE, workflow = Some(dw))
  }
}
