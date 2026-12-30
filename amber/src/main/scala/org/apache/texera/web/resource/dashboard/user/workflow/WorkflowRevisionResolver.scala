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

import com.fasterxml.jackson.databind.JsonNode
import com.flipkart.zjsonpatch.JsonPatch
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.auth.util.WorkflowAccess
import org.apache.texera.common.compiler.MacroExpansion
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{WORKFLOW, WORKFLOW_VERSION}
import org.apache.texera.dao.jooq.generated.enums.{DefaultViewEnum, PrivilegeEnum}
import org.apache.texera.dao.jooq.generated.tables.pojos.{Workflow, WorkflowVersion}
import org.jooq.DSLContext
import org.jooq.impl.DSL.{count, max, trueCondition}

import java.sql.Timestamp
import javax.ws.rs.{BadRequestException, ForbiddenException, NotFoundException}
import scala.jdk.CollectionConverters._

/** A revision names the graph after its save. Only later saves may be undone. */
object WorkflowRevisionResolver {
  case class MacroPin(
      id: String,
      wid: Integer,
      name: String,
      version: Integer,
      revision: Int,
      content: JsonNode
  )

  case class MacroMetadata(
      wid: Integer,
      name: String,
      description: String,
      readonly: Boolean,
      creationTime: Timestamp,
      lastModifiedTime: Timestamp,
      isPublished: Boolean,
      defaultView: DefaultViewEnum
  )
  case class MacroSource(metadata: MacroMetadata, revisions: List[Integer], head: Option[MacroPin])

  private def read[T](wid: Integer, uid: Integer)(
      f: (DSLContext, Workflow, PrivilegeEnum) => T
  ): T =
    SqlServer.getInstance().createDSLContext().transactionResult { config =>
      val db = config.dsl()
      val workflow = Option(
        db.selectFrom(WORKFLOW)
          .where(WORKFLOW.WID.eq(wid))
          .forShare()
          .fetchOneInto(classOf[Workflow])
      ).getOrElse(throw new NotFoundException("Macro source unavailable"))
      val privilege = WorkflowAccess.getPrivilege(wid, uid, db)
      if (privilege == PrivilegeEnum.NONE && !workflow.getIsPublic) throw new ForbiddenException()
      f(db, workflow, privilege)
    }

  private[workflow] def fetchSubsequentVersions(
      wid: Integer,
      vid: Integer,
      db: DSLContext
  ): List[WorkflowVersion] =
    db.select(WORKFLOW_VERSION.VID, WORKFLOW_VERSION.CREATION_TIME, WORKFLOW_VERSION.CONTENT)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid).and(WORKFLOW_VERSION.VID.ge(vid)))
      .orderBy(WORKFLOW_VERSION.VID.desc())
      .fetchInto(classOf[WorkflowVersion])
      .asScala
      .toList

  private[workflow] def applyPatch(
      versions: List[WorkflowVersion],
      workflow: Workflow
  ): Workflow = {
    if (versions.nonEmpty) {
      val restored = versions.foldLeft(objectMapper.readTree(workflow.getContent)) {
        (graph, patch) =>
          JsonPatch.apply(objectMapper.readTree(patch.getContent), graph)
      }
      workflow.setContent(restored.toString)
      workflow.setCreationTime(versions.last.getCreationTime)
      workflow.setLastModifiedTime(versions.last.getCreationTime)
    }
    workflow
  }

  private def saved(workflow: Workflow, vid: Integer, db: DSLContext): Workflow = {
    val changes = fetchSubsequentVersions(workflow.getWid, vid, db)
    val selected = changes.lastOption
      .filter(_.getVid == vid)
      .getOrElse(throw new NotFoundException("Macro revision is not in its source history"))
    applyPatch(changes.init, workflow)
    workflow.setCreationTime(selected.getCreationTime)
    workflow.setLastModifiedTime(selected.getCreationTime)
    workflow
  }

  def history(wid: Integer, vid: Integer, uid: Integer): Workflow =
    read(wid, uid) { (db, workflow, access) =>
      if (access == PrivilegeEnum.NONE && workflow.getPublishedContent != null)
        throw new ForbiddenException()
      saved(workflow, vid, db)
    }

  private def child(wid: Integer, id: String, content: String): JsonNode = {
    val graph = MacroExpansion.asChild(wid, objectMapper.readTree(content))
    if (id == null || id.isEmpty || graph.at("/macroInterface/id").textValue() != id)
      throw new BadRequestException("Macro source identity differs")
    graph
  }

  /** A public-only viewer sees frozen metadata, never drafts or revision IDs. */
  def source(wid: Integer, id: String, head: Boolean, uid: Integer): MacroSource =
    read(wid, uid) { (db, workflow, access) =>
      val granted = access != PrivilegeEnum.NONE
      val visible = WorkflowPublishService.visibleCopy(workflow, granted)
      val body = child(wid, id, visible.content)
      val revisions =
        if (!granted && workflow.getPublishedContent != null) Nil
        else
          db.select(WORKFLOW_VERSION.VID)
            .from(WORKFLOW_VERSION)
            .where(WORKFLOW_VERSION.WID.eq(wid))
            .orderBy(WORKFLOW_VERSION.VID)
            .fetchInto(classOf[Integer])
            .asScala
            .toList
      MacroSource(
        MacroMetadata(
          wid,
          visible.name,
          visible.description,
          access != PrivilegeEnum.WRITE,
          workflow.getCreationTime,
          workflow.getLastModifiedTime,
          workflow.getIsPublic,
          visible.defaultView
        ),
        revisions,
        revisions.lastOption
          .filter(_ => head)
          .map(MacroPin(id, wid, visible.name, _, revisions.size, body))
      )
    }

  /** Legacy published copies were stored without a revision ID. */
  private def publication(workflow: Workflow, db: DSLContext): Integer =
    Option(workflow.getPublishedVersionId).getOrElse {
      val published = objectMapper.readTree(workflow.getPublishedContent)
      fetchSubsequentVersions(workflow.getWid, 0, db)
        .find { row =>
          val matched = objectMapper.readTree(workflow.getContent) == published
          if (!matched) applyPatch(List(row), workflow)
          matched
        }
        .map(_.getVid)
        .getOrElse(throw new NotFoundException("Macro has no saved version"))
    }

  def pin(
      wid: Integer,
      id: String,
      selected: Integer,
      uid: Integer,
      follow: Boolean = false
  ): MacroPin =
    read(wid, uid) { (db, workflow, access) =>
      val working = access != PrivilegeEnum.NONE && !follow
      val visible = WorkflowPublishService.visibleCopy(workflow, working)
      lazy val current = child(wid, id, visible.content)
      if (!working && workflow.getPublishedContent != null) {
        val version = publication(workflow, db)
        if (selected != null && selected != version) throw new ForbiddenException()
        MacroPin(id, wid, visible.name, version, 1, current)
      } else {
        // The run needs one revision and its ordinal, never the list shown in the editor.
        val v = WORKFLOW_VERSION
        val row = db
          .select(
            max(v.VID),
            count().filterWhere(
              if (selected == null) trueCondition()
              else v.VID.le(selected)
            )
          )
          .from(v)
          .where(v.WID.eq(wid))
          .fetchSingle()
        val version = Option(selected).getOrElse(row.value1())
        if (version == null) {
          child(wid, id, visible.content)
          throw new NotFoundException("Macro has no saved version")
        }
        val body =
          if (version == row.value1()) current
          else child(wid, id, saved(workflow, version, db).getContent)
        MacroPin(id, wid, visible.name, version, row.value2(), body)
      }
    }

  def resolveForRun(content: JsonNode, uid: => Integer): JsonNode = {
    MacroExpansion.snapshot(content) { (wid, id, version) =>
      objectMapper.valueToTree[JsonNode](
        pin(wid, id, version.map(Int.box).orNull, uid, follow = version.isEmpty)
      )
    }
  }
}
