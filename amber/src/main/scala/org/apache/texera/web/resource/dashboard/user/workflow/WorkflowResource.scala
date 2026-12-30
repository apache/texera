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

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.typesafe.scalalogging.LazyLogging
import io.dropwizard.auth.Auth
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  ExecutionResultUris,
  WarehouseReadGuard
}
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.auth.SessionUser
import org.apache.texera.auth.util.OwnerAccess
import org.apache.texera.auth.util.WorkflowAccess
import org.apache.texera.amber.core.workflow.WorkflowGraphIDs
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.compiler.MacroExpansion
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables._
import org.apache.texera.dao.jooq.generated.enums.{DefaultViewEnum, PrivilegeEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  WorkflowDao,
  WorkflowOfUserDao,
  WorkflowUserAccessDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos._
import org.apache.texera.dao.jooq.generated.tables.records.WorkflowRecord
import org.apache.texera.service.util.LargeBinaryManager
import org.apache.texera.web.resource.dashboard.hub.EntityType
import org.apache.texera.web.resource.dashboard.hub.HubResource.recordCloneAction
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowResource._
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowRevisionResolver.MacroPin
import org.jooq.impl.DSL.{coalesce, count, lateral, max, select}
import org.jooq.impl.DSL
import org.jooq.{DSLContext, Record10, Result, SelectOnConditionStep, TableField}

import java.sql.Timestamp
import java.util
import java.util.UUID
import javax.annotation.security.RolesAllowed
import javax.servlet.http.HttpServletRequest
import javax.ws.rs._
import javax.ws.rs.core.{Context, MediaType}
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/**
  * This file handles various request related to saved-workflows.
  * It sends mysql queries to the MysqlDB regarding the UserWorkflow Table
  * The details of UserWorkflowTable can be found in /sql/texera_ddl.sql
  */

object WorkflowResource {
  private def validatedContent(workflow: Workflow): ObjectNode =
    try {
      val graph = objectMapper.readTree(workflow.getContent)
      WorkflowGraphIDs.validate(graph)
      graph.asInstanceOf[ObjectNode]
    } catch { case NonFatal(error) => throw new BadRequestException(error.getMessage, error) }

  private def context: DSLContext =
    SqlServer
      .getInstance()
      .createDSLContext()
  private def workflowDao = new WorkflowDao(context.configuration)
  private def workflowOfUserDao =
    new WorkflowOfUserDao(
      context.configuration
    )
  private def workflowUserAccessDao =
    new WorkflowUserAccessDao(
      context.configuration()
    )

  /** Max length of a stored cover-image data URL. */
  private val COVER_IMAGE_MAX_CHARS: Int = 4 * 1024 * 1024

  /** JSON body/response for a workflow's cover image data URL. */
  case class CoverImageRequest(image: String)

  /** JSON body for setting which view a workflow opens in by default (CANVAS or FORM). */
  case class DefaultViewRequest(view: String)

  def getWorkflowName(wid: Integer): String = {
    val workflow = workflowDao.fetchOneByWid(wid)
    if (workflow == null) {
      throw new NotFoundException(s"Workflow with id $wid not found")
    }
    workflow.getName
  }

  private def insertWorkflow(workflow: Workflow, user: User): Unit = {
    // A workflow is born with nothing pinned. The endpoint takes a whole Workflow, so without this
    // a request body could seed a published copy of its own choosing.
    clearPublishState(workflow)
    workflowDao.insert(workflow)
    workflowOfUserDao.insert(new WorkflowOfUser(user.getUid, workflow.getWid))
    workflowUserAccessDao.insert(
      new WorkflowUserAccess(
        user.getUid,
        workflow.getWid,
        PrivilegeEnum.WRITE
      )
    )
  }

  case class DashboardWorkflow(
      isOwner: Boolean,
      accessLevel: String,
      ownerName: String,
      workflow: Workflow,
      ownerId: Integer,
      coverImage: Option[String],
      // Behind the author's working copy? Listings use it to open the published preview instead of
      // the editor -- for the author too, since that is what the entry is showing.
      hasUnpublishedChanges: Boolean = false
  )

  case class WorkflowWithPrivilege(
      name: String,
      description: String,
      wid: Integer,
      content: String,
      creationTime: Timestamp,
      lastModifiedTime: Timestamp,
      isPublished: Boolean,
      readonly: Boolean,
      // Which view this workflow opens in by default (CANVAS or FORM); both load through this endpoint.
      defaultView: DefaultViewEnum
  )

  case class WorkflowIDs(wids: List[Integer])

  case class MacroHead(version: Int, name: String, description: String)
  case class MacroSaveStep(workflow: Workflow, head: Option[MacroHead], operatorID: Option[String])
  case class MacroPathSave(steps: List[MacroSaveStep], rootBefore: Workflow)
  case class SavedRevision(version: Int, revision: Int, content: JsonNode)
  case class MacroUsage(id: String, wid: Integer, path: List[String], label: String)
  case class MacroCatalog(
      definitions: List[MacroPin],
      usages: List[MacroUsage],
      errors: List[String]
  )

  /** Clears every column that describes a pinned public copy. */
  private def clearPublishState(workflow: Workflow): Unit = {
    workflow.setPublishedVersionId(null)
    workflow.setPublishedContent(null)
    workflow.setPublishedName(null)
    workflow.setPublishedDescription(null)
    workflow.setPublishedDefaultView(null)
  }

  /**
    * A workflow POJO for the copy-producing paths (clone, duplicate, restore-a-version). Copies start
    * unpublished, and setters rather than the positional constructor keep a new column from silently
    * shifting a null into the wrong field.
    */
  def newUnpublishedWorkflow(
      name: String,
      description: String,
      content: String,
      defaultView: DefaultViewEnum
  ): Workflow = {
    val workflow = new Workflow()
    workflow.setName(name)
    workflow.setDescription(description)
    workflow.setContent(content)
    workflow.setIsPublic(false)
    workflow.setDefaultView(defaultView)
    clearPublishState(workflow)
    workflow
  }

  /**
    * The copy a viewer may see, every field at once: a user granted access to the workflow itself,
    * as its owner or through a share, sees the author's working copy; everyone else is here only
    * because the workflow is public, and gets the public copy. Taken as a group so a copy cannot end
    * up carrying the published graph under a title the author never published.
    */
  private def copyVisibleTo(workflow: Workflow, uid: Integer): WorkflowPublishService.PublicCopy =
    WorkflowPublishService.visibleCopy(
      workflow,
      uid != null && WorkflowAccess.hasGrantedAccess(workflow.getWid, uid)
    )

  /**
    * One column as the public sees it: the frozen value while a pin is in place, the live one
    * otherwise. Keyed on the pin rather than on the frozen value being non-null, so a pinned
    * workflow can never fall through to what the author is editing.
    */
  private def publicField(
      wid: Integer,
      frozen: TableField[_, String],
      live: TableField[_, String]
  ) =
    Option(
      context
        .select(WORKFLOW.PUBLISHED_CONTENT, frozen, live)
        .from(WORKFLOW)
        .where(WORKFLOW.WID.eq(wid))
        .fetchOne()
    ).map(row => if (row.value1() != null) row.value2() else row.value3()).orNull

  /**
    * Writes one field of a workflow, and only that field. The endpoints take a whole `Workflow`
    * from the client, of which exactly two things are used: which workflow, and the new value.
    *
    * Reading the row and writing the whole POJO back would carry every other column with it, so
    * anything landing between the read and the write was silently rewritten to whatever the read had
    * seen: a save reverted, a publish undone, or -- since a pin travels in those columns too -- a
    * workflow the author had just unpublished put back on public show under its frozen copy.
    */
  private def updateWorkflowField[T](
      wid: Integer,
      sessionUser: SessionUser,
      field: TableField[WorkflowRecord, T],
      value: T
  ): Unit = {
    val user = sessionUser.getUser

    if (WorkflowAccess.hasWriteAccess(wid, user.getUid)) {
      context.update(WORKFLOW).set(field, value).where(WORKFLOW.WID.eq(wid)).execute()
    } else {
      throw new ForbiddenException("No sufficient access privilege.")
    }
  }

  /**
    * Updates operator IDs in the given workflow content by assigning new unique IDs.
    * Each operator ID in the "operators" section is replaced with a new ID of the form:
    * "<operatorType>-operator-<UUID>"
    *
    * @param workflowContent JSON string representing the workflow, containing operator details.
    * @return The updated workflow content with new operator IDs.
    */
  def assignNewOperatorIds(workflowContent: String): String = {
    val objectMapper = new ObjectMapper().registerModule(DefaultScalaModule)
    val canvas = objectMapper.readTree(workflowContent).asInstanceOf[ObjectNode]
    val operators = Option(canvas.get("operators"))
      .filter(_.isArray)
      .getOrElse(throw new IllegalArgumentException("Missing operators array"))
    val operatorIdMap = operators
      .elements()
      .asScala
      .map(operator => {
        require(operator.path("operatorID").isTextual && operator.path("operatorType").isTextual)
        val oldOperatorId = operator.get("operatorID").asText()
        val operatorType = operator.get("operatorType").asText()
        // operator id in frontend: operatorSchema.operatorType + "-operator-" + uuid(); // v4 = UUID.randomUUID().toString
        val newOperatorId = s"$operatorType-operator-${UUID.randomUUID()}"
        operator.asInstanceOf[ObjectNode].put("operatorID", newOperatorId)
        oldOperatorId -> newOperatorId
      })
      .toMap

    // Only graph references change; pinned snapshots and user values stay untouched.
    Seq("/links", "/formBinding/fields", "/macroInterface/inputs", "/macroInterface/outputs")
      .foreach { path =>
        canvas.at(path).findParents("operatorID").asScala.foreach { node =>
          val ref = node.asInstanceOf[ObjectNode]
          operatorIdMap
            .get(ref.path("operatorID").asText())
            .foreach(id => ref.put("operatorID", id))
        }
      }
    Option(canvas.get("operatorPositions")).collect { case p: ObjectNode => p }.foreach {
      positions =>
        operatorIdMap.foreach {
          case (oldId, newId) =>
            Option(positions.remove(oldId)).foreach(value => positions.set[JsonNode](newId, value))
        }
    }
    val shown = canvas.at("/formBinding/shownResultIds")
    shown.elements().asScala.zipWithIndex.foreach {
      case (entry, index) =>
        operatorIdMap
          .get(entry.asText())
          .foreach(id =>
            shown.asInstanceOf[ArrayNode].set(index, objectMapper.getNodeFactory.textNode(id))
          )
    }
    Option(canvas.get("macroInterface")).filter(_.isObject).foreach { boundary =>
      boundary.asInstanceOf[ObjectNode].put("id", UUID.randomUUID().toString)
    }
    canvas.toString
  }

  /** The access join is narrowed to `uid`, so each row carries only the viewer's grant. */
  def baseWorkflowSelect(uid: Integer): SelectOnConditionStep[Record10[
    Integer,
    String,
    String,
    Timestamp,
    Timestamp,
    PrivilegeEnum,
    Integer,
    String,
    String,
    DefaultViewEnum
  ]] = {
    context
      .select(
        WORKFLOW.WID,
        WORKFLOW.NAME,
        WORKFLOW.DESCRIPTION,
        WORKFLOW.CREATION_TIME,
        WORKFLOW.LAST_MODIFIED_TIME,
        WORKFLOW_USER_ACCESS.PRIVILEGE,
        WORKFLOW_OF_USER.UID,
        USER.NAME,
        max(WORKFLOW_COVER_IMAGE.IMAGE).as("cover_image"),
        WORKFLOW.DEFAULT_VIEW
      )
      .from(WORKFLOW)
      .leftJoin(WORKFLOW_USER_ACCESS)
      .on(WORKFLOW_USER_ACCESS.WID.eq(WORKFLOW.WID))
      .and(if (uid == null) DSL.falseCondition() else WORKFLOW_USER_ACCESS.UID.eq(uid))
      .leftJoin(WORKFLOW_OF_USER)
      .on(WORKFLOW_OF_USER.WID.eq(WORKFLOW.WID))
      .leftJoin(USER)
      .on(USER.UID.eq(WORKFLOW_OF_USER.UID))
      .leftJoin(WORKFLOW_COVER_IMAGE)
      .on(WORKFLOW.WID.eq(WORKFLOW_COVER_IMAGE.WID))
  }

  def mapWorkflowEntries(
      workflowEntries: Result[Record10[
        Integer,
        String,
        String,
        Timestamp,
        Timestamp,
        PrivilegeEnum,
        Integer,
        String,
        String,
        DefaultViewEnum
      ]],
      uid: Integer
  ): List[DashboardWorkflow] = {
    workflowEntries
      .map { workflowRecord =>
        val ownerUid = workflowRecord.into(WORKFLOW_OF_USER).getUid
        val isOwner = uid != null && ownerUid == uid
        DashboardWorkflow(
          isOwner,
          OwnerAccess
            .privilege(isOwner, workflowRecord.get(WORKFLOW_USER_ACCESS.PRIVILEGE))
            .toString,
          workflowRecord.into(USER).getName,
          workflowRecord.into(WORKFLOW).into(classOf[Workflow]),
          ownerUid,
          Option(workflowRecord.get("cover_image", classOf[String]))
        )
      }
      .asScala
      .toList
  }
}

@Produces(Array(MediaType.APPLICATION_JSON))
@Path("/workflow")
class WorkflowResource extends LazyLogging {

  /**
    * This method returns all workflow IDs that the user has access to
    *
    * @return WorkflowID[]
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/user-workflow-ids")
  def retrieveIDs(@Auth user: SessionUser): util.List[String] = {
    context
      .fetch(WorkflowAccess.accessibleWids(user.getUid))
      .getValues(0, classOf[String])
  }

  /**
    * This method returns all owner user names of the workflows that the user has access to
    *
    * @return OwnerName[]
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/user-workflow-owners")
  def retrieveOwners(@Auth user: SessionUser): util.List[String] = {
    context
      .selectDistinct(USER.EMAIL)
      .from(WORKFLOW_OF_USER)
      .join(USER)
      .on(WORKFLOW_OF_USER.UID.eq(USER.UID))
      .where(WORKFLOW_OF_USER.WID.in(WorkflowAccess.accessibleWids(user.getUid)))
      .fetchInto(classOf[String])
  }

  /**
    * This method returns the current in-session user's workflow list based on all workflows he/she has access to
    *
    * @return Workflow[]
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/list")
  def retrieveWorkflowsBySessionUser(
      @Auth sessionUser: SessionUser
  ): List[DashboardWorkflow] = {
    val user = sessionUser.getUser
    val workflowEntries = baseWorkflowSelect(user.getUid)
      .where(WORKFLOW_USER_ACCESS.UID.isNotNull.or(WORKFLOW_OF_USER.UID.eq(user.getUid)))
      .groupBy(
        WORKFLOW.WID,
        WORKFLOW.NAME,
        WORKFLOW.DESCRIPTION,
        WORKFLOW.CREATION_TIME,
        WORKFLOW.LAST_MODIFIED_TIME,
        WORKFLOW_USER_ACCESS.PRIVILEGE,
        WORKFLOW_OF_USER.UID,
        USER.NAME,
        WORKFLOW.DEFAULT_VIEW
      )
      .fetch()
    mapWorkflowEntries(workflowEntries, user.getUid)
  }

  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/macros")
  def macroCatalog(@Auth user: SessionUser): MacroCatalog =
    context.transactionResult { config =>
      val db = config.dsl()
      val definitions = List.newBuilder[MacroPin]
      val usages = List.newBuilder[MacroUsage]
      val errors = List.newBuilder[String]
      val version = max(WORKFLOW_VERSION.VID).as("version")
      val ordinal = count().as("ordinal")
      val head = lateral(
        select(version, ordinal).from(WORKFLOW_VERSION).where(WORKFLOW_VERSION.WID.eq(WORKFLOW.WID))
      ).as("head")
      val access = WORKFLOW_USER_ACCESS
      val owned = WORKFLOW_OF_USER
      val granted = WORKFLOW.WID.in(
        select(access.WID)
          .from(access)
          .where(access.UID.eq(user.getUid).and(access.PRIVILEGE.ne(PrivilegeEnum.NONE)))
          .unionAll(select(owned.WID).from(owned).where(owned.UID.eq(user.getUid)))
      )
      val rows = db
        .select(
          WORKFLOW.WID,
          WORKFLOW.NAME,
          WORKFLOW.CONTENT,
          head.field(version),
          head.field(ordinal)
        )
        .from(WORKFLOW)
        .crossJoin(head)
        .where(granted)
      // Resolve only followed edges. Pinned calls keep their saved definition, even when the source changes.
      val latest = scala.collection.mutable.Map.empty[Int, Option[JsonNode]]
      def followed(wid: Int): Option[JsonNode] =
        latest.getOrElseUpdate(
          wid,
          Option(
            db.select(coalesce[String](WORKFLOW.PUBLISHED_CONTENT, WORKFLOW.CONTENT))
              .from(WORKFLOW)
              .where(WORKFLOW.WID.eq(wid))
              .and(WORKFLOW.IS_PUBLIC.isTrue.or(granted))
              .fetchOne()
          )
            .map(row => objectMapper.readTree(row.value1()))
        )
      scala.util.Using.resource(rows.fetchLazy()) { cursor =>
        cursor.iterator().asScala.foreach { row =>
          val name = row.value2()
          try {
            val body = objectMapper.readTree(row.value3())
            val wid = row.value1()
            MacroExpansion.references(body, followed).foreach { ref =>
              usages += MacroUsage(ref.id, wid, ref.path, (name :: ref.names).mkString(" / "))
            }
            if (row.value4() != null && body.path("operators").size() > 0) {
              val child = MacroExpansion.asChild(wid, body)
              val id = child.path("macroInterface").path("id").textValue()
              require(id != null && id.nonEmpty, "Malformed macro definition")
              definitions += MacroPin(id, wid, name, row.value4(), row.value5(), child)
            }
          } catch { case NonFatal(error) => errors += s"$name: ${error.getMessage}" }
        }
      }
      MacroCatalog(
        definitions.result().sortBy(_.name),
        usages.result().sortBy(_.label),
        errors.result()
      )
    }

  @POST
  @Path("/macros/export")
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def exportWorkflow(content: JsonNode, @Auth user: SessionUser): JsonNode =
    try {
      MacroExpansion.exportGraph(WorkflowRevisionResolver.resolveForRun(content, user.getUid))
    } catch {
      case e: IllegalArgumentException => throw new BadRequestException(e.getMessage, e)
    }

  /**
    * This method handles the client request to get a specific workflow to be displayed in canvas
    * at current design, it only takes the workflowID and searches within the database for the matching workflow
    * for future design, it should also take userID as an parameter.
    *
    * @param wid workflow id, which serves as the primary key in the UserWorkflow database
    * @return a json string representing an savedWorkflow
    */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/{wid}")
  def retrieveWorkflow(
      @PathParam("wid") wid: Integer,
      @Auth user: SessionUser
  ): WorkflowWithPrivilege = {
    if (WorkflowAccess.hasReadAccess(wid, user.getUid)) {
      val workflow = workflowDao.fetchOneByWid(wid)
      // A user who only reaches this workflow because it is public is served the pinned copy, not
      // the author's in-progress edits -- all of it, so the graph cannot arrive under a title the
      // author has not published, or in a view the frozen graph does not support.
      val visible = copyVisibleTo(workflow, user.getUid)
      WorkflowWithPrivilege(
        visible.name,
        visible.description,
        workflow.getWid,
        visible.content,
        workflow.getCreationTime,
        workflow.getLastModifiedTime,
        workflow.getIsPublic,
        !WorkflowAccess.hasWriteAccess(wid, user.getUid),
        visible.defaultView
      )
    } else {
      throw new ForbiddenException("No sufficient access privilege.")
    }
  }

  /**
    * This method persists the workflow into database
    *
    * @param workflow , a workflow
    * @return Workflow, which contains the generated wid if not provided//
    *         TODO: divide into two endpoints -> one for new-workflow and one for updating existing workflow
    *         TODO: if the persist is triggered in parallel, the none atomic actions currently might cause an issue.
    *         Should consider making the operations atomic
    */
  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/persist")
  def persistWorkflow(workflow: Workflow, @Auth sessionUser: SessionUser): Workflow = {
    validatedContent(workflow)
    val user = sessionUser.getUser

    if (WorkflowAccess.isOwner(workflow.getWid, user.getUid)) {
      saveExisting(workflow)
    } else {
      if (!WorkflowAccess.hasReadAccess(workflow.getWid, user.getUid)) {
        // Check if this workflow exists in the database
        val workflowExistsInDb =
          workflow.getWid != null && workflowDao.existsById(workflow.getWid)
        if (workflowExistsInDb) {
          // User trying to persist an existing workflow without access - reject
          throw new ForbiddenException("No sufficient access privilege.")
        }
        // This is a new workflow being created (wid is null or doesn't exist in DB)
        workflow.setWid(null)
        insertWorkflow(workflow, user)
        WorkflowVersionResource.insertVersion(workflow, insertingNewWorkflow = true)
      } else if (WorkflowAccess.hasWriteAccess(workflow.getWid, user.getUid)) {
        saveExisting(workflow)
      } else {
        // not owner and no write access -> rejected
        throw new ForbiddenException("No sufficient access privilege.")
      }
    }

    val wid = workflow.getWid
    workflowDao.fetchOneByWid(wid)
  }

  /** Commit the edited leaf and its parent usages in order, including repeated occurrences of the same workflow. */
  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/persist/macro-path")
  def persistMacroPath(
      request: MacroPathSave,
      @Auth sessionUser: SessionUser
  ): List[SavedRevision] = {
    if (request == null) throw new BadRequestException("Missing macro save path")
    val steps = request.steps
    if (
      steps == null || steps.length < 2 || steps.length > 33 || request.rootBefore == null ||
      steps.exists(s => s == null || s.workflow == null || s.workflow.getWid == null) ||
      steps.head.operatorID.nonEmpty || steps.tail.exists(_.operatorID.isEmpty) ||
      steps.init.exists(_.head.isEmpty) || request.rootBefore.getWid != steps.last.workflow.getWid
    )
      throw new BadRequestException("Invalid macro save path")
    val graphs = steps.map(s => s -> validatedContent(s.workflow))
    val original = validatedContent(request.rootBefore)
    val uid = sessionUser.getUser.getUid
    def conflict(): Nothing =
      throw new WebApplicationException(
        "The workflow has a newer saved revision. Your draft is still open.",
        409
      )
    context.transactionResult { config =>
      val db = config.dsl()
      val ids = steps.map(_.workflow.getWid).distinct
      val rows = db
        .selectFrom(WORKFLOW)
        .where(WORKFLOW.WID.in(ids.asJava))
        .orderBy(WORKFLOW.WID)
        .forUpdate()
        .fetchMap(WORKFLOW.WID)
      if (
        ids.exists(id =>
          !rows
            .containsKey(id) || !(WorkflowAccess.getPrivilege(id, uid, db) == PrivilegeEnum.WRITE)
        )
      )
        throw new ForbiddenException("The workflow or macro source is read-only.")
      def revision(wid: Integer) =
        db
          .select(coalesce(max(WORKFLOW_VERSION.VID), Int.box(0)), count())
          .from(WORKFLOW_VERSION)
          .where(WORKFLOW_VERSION.WID.eq(wid))
          .fetchSingle()

      val before = request.rootBefore
      val root = rows.get(before.getWid)
      if (
        root.getName != before.getName || root.getDescription != before.getDescription ||
        objectMapper.readTree(root.getContent) != original
      ) conflict()
      graphs.init.foreach {
        case (s, graph) =>
          val wid = s.workflow.getWid
          val row = rows.get(wid)
          val expectedId = objectMapper.readTree(row.getContent).path("macroInterface").path("id")
          if (
            !expectedId.isTextual || expectedId != graph.path("macroInterface").path("id") ||
            !s.head.contains(
              MacroHead(revision(wid).value1(), row.getName, row.getDescription)
            )
          ) conflict()
      }
      var child: Option[(Workflow, SavedRevision)] = None
      graphs.map {
        case (step, graph) =>
          val workflow = step.workflow
          child.foreach {
            case (saved, pin) =>
              val body = pin.content.deepCopy[ObjectNode]()
              val id = body.path("macroInterface").path("id").asText()
              def operatorType(version: Long): String = s"WorkflowMacro:$id:$version"
              val op = graph
                .path("operators")
                .elements()
                .asScala
                .collectFirst {
                  case value: ObjectNode
                      if value.path("operatorID").asText() == step.operatorID.get =>
                    value
                }
                .getOrElse(conflict())
              val dependencies = graph.withArray("macroDependencies")
              val currentType = op.path("operatorType").asText()
              val pinned = dependencies.elements().asScala.exists { d =>
                d.path("id").asText() == id && operatorType(
                  d.path("version").asLong()
                ) == currentType
              }
              if (id.isEmpty || !pinned) conflict()
              op.put("operatorType", operatorType(pin.version))
                .put("operatorVersion", pin.version.toString)
              val nested =
                Option(body.remove("macroDependencies")).toList.flatMap(_.elements().asScala)
              val definition = objectMapper.valueToTree[ObjectNode](
                MacroPin(id, saved.getWid, saved.getName, pin.version, pin.revision, body)
              )
              val merged = scala.collection.mutable.LinkedHashMap.empty[(String, Long), JsonNode]
              (dependencies.elements().asScala ++ Iterator.single(definition) ++ nested).foreach {
                d =>
                  val key = (d.path("id").asText(), d.path("version").asLong())
                  if (merged.get(key).exists(_.path("content") != d.path("content"))) conflict()
                  merged(key) = d
              }
              dependencies.removeAll().addAll(merged.values.toList.asJava)
              workflow.setContent(graph.toString)
          }
          saveRevision(workflow, db)
          val row = revision(workflow.getWid)
          val pin = SavedRevision(row.value1(), row.value2(), graph)
          child = Some(workflow -> pin)
          pin
      }
    }
  }

  private def saveExisting(workflow: Workflow): Unit =
    context.transaction { config =>
      val db = config.dsl()
      db.select(WORKFLOW.WID)
        .from(WORKFLOW)
        .where(WORKFLOW.WID.eq(workflow.getWid))
        .forUpdate()
        .fetch()
      saveRevision(workflow, db)
    }

  /**
    * Persists a plain save by updating only what a save is: name, description and content.
    * `is_public` is not written here. Publishing has its own endpoints (/public, /private), and
    * a save payload does not reliably carry the flag: the frontend feeds the saved row straight
    * back as its metadata, where the flag has another name, so the very next autosave arrives
    * without it. Writing that null violated the column's NOT NULL constraint and every second
    * save failed with 500. `default_view` is likewise owned by /set-default-view alone, and the
    * timestamps are not rewritten here, so a save can never clobber a concurrent change to either.
    */
  private def saveRevision(workflow: Workflow, db: DSLContext): Unit = {
    WorkflowVersionResource.insertVersion(workflow, insertingNewWorkflow = false, db = db)
    db
      .update(WORKFLOW)
      .set(WORKFLOW.NAME, workflow.getName)
      .set(WORKFLOW.DESCRIPTION, workflow.getDescription)
      .set(WORKFLOW.CONTENT, workflow.getContent)
      .where(WORKFLOW.WID.eq(workflow.getWid))
      .execute()
  }

  /**
    * This method duplicates the target workflow, the new workflow name is appended with `_copy`
    *
    * @param workflow , a workflow to be duplicated
    * @return Workflow, which contains the generated wid if not provided
    */
  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/duplicate")
  def duplicateWorkflow(
      workflowIDs: WorkflowIDs,
      @Auth sessionUser: SessionUser
  ): List[DashboardWorkflow] = {

    val user = sessionUser.getUser
    // do the permission check first
    for (wid <- workflowIDs.wids) {
      if (!WorkflowAccess.hasReadAccess(wid, user.getUid)) {
        throw new ForbiddenException("No sufficient access privilege.")
      }
    }

    val resultWorkflows: ListBuffer[DashboardWorkflow] = ListBuffer()
    // then start a transaction and do the duplication
    try {
      context.transaction { txConfig =>
        for (wid <- workflowIDs.wids) {
          val oldWorkflow: Workflow = workflowDao.fetchOneByWid(wid)
          // Reached only because it is public? Then the copy is of the published version, title and
          // description included.
          val source = copyVisibleTo(oldWorkflow, user.getUid)
          val newWorkflow = createWorkflow(
            newUnpublishedWorkflow(
              source.name + "_copy",
              source.description,
              assignNewOperatorIds(source.content),
              // the default view is part of the copy being taken, so it comes from the same source
              source.defaultView
            ),
            sessionUser
          )
          resultWorkflows += newWorkflow
        }
      }
    } catch {
      case _: BadRequestException | _: ForbiddenException =>
      case NonFatal(exception) =>
        throw new WebApplicationException(exception)
    }
    resultWorkflows.toList
  }

  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/clone/{wid}")
  def cloneWorkflow(
      @PathParam("wid") wid: Integer,
      @Auth sessionUser: SessionUser,
      @Context request: HttpServletRequest
  ): Integer = {
    if (!WorkflowAccess.hasReadAccess(wid, sessionUser.getUid)) {
      throw new ForbiddenException("No sufficient access privilege.")
    }
    val oldWorkflow: Workflow = workflowDao.fetchOneByWid(wid)
    // The hub shows the public copy, so Clone copies that -- for the author too, who already has
    // their latest in the editor. For a private workflow this is the author's own copy.
    val source = WorkflowPublishService.publicCopyOf(oldWorkflow)
    val newWorkflow: DashboardWorkflow = createWorkflow(
      newUnpublishedWorkflow(
        source.name + "_clone",
        source.description,
        assignNewOperatorIds(source.content),
        // a biologist's path is hub -> clone -> use, so the clone keeps the view of what they saw
        source.defaultView
      ),
      sessionUser
    )

    recordCloneAction(request, sessionUser.getUid, wid, EntityType.Workflow)

    newWorkflow.workflow.getWid
  }

  /**
    * This method creates and insert a new workflow to database
    *
    * @param workflow , a workflow to be created
    * @return Workflow, which contains the generated wid if not provided
    */
  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/create")
  def createWorkflow(workflow: Workflow, @Auth sessionUser: SessionUser): DashboardWorkflow = {
    validatedContent(workflow)
    val user = sessionUser.getUser
    if (workflow.getWid != null) {
      throw new BadRequestException("Cannot create a new workflow with a provided id.")
    } else {
      insertWorkflow(workflow, user)
      WorkflowVersionResource.insertVersion(workflow, insertingNewWorkflow = true)
      DashboardWorkflow(
        isOwner = true,
        PrivilegeEnum.WRITE.toString,
        user.getName,
        workflowDao.fetchOneByWid(workflow.getWid),
        user.getUid,
        None
      )
    }

  }

  /**
    * Deletes workflows from the database and cleans up associated resources.
    *
    * @param workflowIDs The IDs of workflows to delete
    * @param sessionUser Current authenticated user
    * @return Unit, with appropriate HTTP status: 200 if deleted, 400 if not exists
    */
  @POST
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/delete")
  def deleteWorkflow(workflowIDs: WorkflowIDs, @Auth sessionUser: SessionUser): Unit = {
    val user = sessionUser.getUser

    try {
      // Find all execution IDs related to these workflows
      val eids = context
        .select(WORKFLOW_EXECUTIONS.EID)
        .from(WORKFLOW_EXECUTIONS)
        .join(WORKFLOW_VERSION)
        .on(WORKFLOW_EXECUTIONS.VID.eq(WORKFLOW_VERSION.VID))
        .join(WORKFLOW)
        .on(WORKFLOW_VERSION.WID.eq(WORKFLOW.WID))
        .where(WORKFLOW.WID.in(workflowIDs.wids.asJava))
        .fetchInto(classOf[Integer])
        .asScala
        .toList

      // Collect all URIs related to executions for cleanup
      val uris = eids.flatMap { eid =>
        val executionId = ExecutionIdentity(eid.longValue())

        // Gather URIs from all execution resources
        val resultUris = ExecutionResultUris.getResultUrisByExecutionId(executionId)
        val consoleMessagesUris =
          WorkflowExecutionsResource.getConsoleMessagesUriByExecutionId(executionId)
        val runtimeStatsUris =
          WorkflowExecutionsResource.getRuntimeStatsUriByExecutionId(executionId).toList

        resultUris ++ consoleMessagesUris ++ runtimeStatsUris
      }

      // Delete workflows in a transaction
      context.transaction { _ =>
        for (wid <- workflowIDs.wids) {
          if (WorkflowAccess.isOwner(wid, user.getUid)) {
            workflowDao.deleteById(wid)
          } else {
            throw new BadRequestException("The workflow does not exist.")
          }
        }
      }

      // Delete large binaries for each execution belonging to the workflows being
      // removed. Done after the transaction (like the document cleanup below).
      eids.foreach(eid => LargeBinaryManager.deleteByExecution(eid.longValue()))

      // Clean up document storage. While per-user warehouses are disabled, cleanup must
      // not reach into them (#6930) — those URIs are skipped.
      try {
        uris.filterNot(WarehouseReadGuard.skipWhileDisabled(_)).foreach { uri =>
          try {
            val (document, _) = DocumentFactory.openDocument(uri)
            document.clear()
          } catch {
            case e: IllegalArgumentException if e.getMessage.contains("No storage is found") =>
              logger.warn(s"Storage for URI $uri not found, ignoring: ${e.getMessage}")
            case NonFatal(e) =>
              logger.error(s"Failed to clear document for URI $uri", e)
          }
        }
      } catch {
        case NonFatal(e) =>
          logger.error("Failed to clean up execution results", e)
      }
    } catch {
      case _: BadRequestException =>
      case NonFatal(exception)    => throw new WebApplicationException(exception)
    }
  }

  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/update/name")
  def updateWorkflowName(
      workflow: Workflow,
      @Auth sessionUser: SessionUser
  ): Unit = {
    updateWorkflowField(workflow.getWid, sessionUser, WORKFLOW.NAME, workflow.getName)
  }

  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/update/description")
  def updateWorkflowDescription(
      workflow: Workflow,
      @Auth sessionUser: SessionUser
  ): Unit = {
    updateWorkflowField(
      workflow.getWid,
      sessionUser,
      WORKFLOW.DESCRIPTION,
      workflow.getDescription
    )
  }

  @PUT
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/public/{wid}")
  def makePublic(@PathParam("wid") wid: Integer, @Auth user: SessionUser): Unit = {
    if (!WorkflowAccess.hasWriteAccess(wid, user.getUid)) {
      throw new ForbiddenException(s"You do not have permission to modify workflow $wid")
    }
    WorkflowPublishService.publish(wid)
  }

  @PUT
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/private/{wid}")
  def makePrivate(@PathParam("wid") wid: Integer, @Auth user: SessionUser): Unit = {
    if (!WorkflowAccess.hasWriteAccess(wid, user.getUid)) {
      throw new ForbiddenException(s"You do not have permission to modify workflow $wid")
    }
    WorkflowPublishService.unpublish(wid)
  }

  /**
    * Pins the author's current version as the public copy, so later edits stop reaching the public.
    * Also how a pin moves forward, which is the only way edits become public while one is in place.
    */
  @POST
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/pin/{wid}")
  def pinLatest(
      @PathParam("wid") wid: Integer,
      @Auth user: SessionUser
  ): WorkflowPublishService.PublishStatus = {
    requirePublishable(wid, user)
    WorkflowPublishService.pinLatest(wid)
  }

  /**
    * Drops the pin, so the public follows the author's latest again. Guarded on write access, the
    * same as pinning: whoever may pin may undo it.
    */
  @DELETE
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/pin/{wid}")
  def unpin(
      @PathParam("wid") wid: Integer,
      @Auth user: SessionUser
  ): WorkflowPublishService.PublishStatus = {
    requirePublishable(wid, user)
    WorkflowPublishService.unpin(wid)
  }

  /** What the share dialog's publish panel reads: published, pinned, and holding edits back. */
  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/publish-status/{wid}")
  def getPublishStatus(
      @PathParam("wid") wid: Integer,
      @Auth user: SessionUser
  ): WorkflowPublishService.PublishStatus = {
    // Write access rather than read: whether edits are being held back is nobody else's business.
    requireWriteAccess(wid, user)
    WorkflowPublishService.statusOf(wid)
  }

  private def requireWriteAccess(wid: Integer, user: SessionUser): Unit =
    if (!WorkflowAccess.hasWriteAccess(wid, user.getUid)) {
      throw new ForbiddenException(s"You do not have permission to modify workflow $wid")
    }

  /** What the pin endpoints need: writable by this user, and published in the first place. */
  private def requirePublishable(wid: Integer, user: SessionUser): Unit = {
    requireWriteAccess(wid, user)
    if (!WorkflowAccess.isPublic(wid)) {
      throw new BadRequestException(s"Workflow $wid is not published")
    }
  }

  /**
    * Set which view a workflow opens in by default (CANVAS or FORM). Only this preference lives
    * in a column; the form's definition travels in workflow.content under `formBinding`, so
    * switching the default never touches it.
    */
  @PUT
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/set-default-view/{wid}")
  def setDefaultView(
      @PathParam("wid") wid: Integer,
      request: DefaultViewRequest,
      @Auth user: SessionUser
  ): Unit = {
    if (!WorkflowAccess.hasWriteAccess(wid, user.getUid)) {
      throw new ForbiddenException(s"You do not have permission to modify workflow $wid")
    }
    // lookupLiteral returns null for an unknown literal and for a null/missing body value,
    // so both an out-of-range string and an empty request map to a 400 rather than a 500.
    val view = DefaultViewEnum.lookupLiteral(request.view)
    if (view == null) {
      throw new BadRequestException(s"default_view must be CANVAS or FORM, got: ${request.view}")
    }
    // Update only this column. The preference is deliberately independent of content, so a change
    // must not rewrite the whole row -- doing so would touch content (and could clobber a
    // concurrent save) and bump the last-modified time for a mere preference change.
    context
      .update(WORKFLOW)
      .set(WORKFLOW.DEFAULT_VIEW, view)
      .where(WORKFLOW.WID.eq(wid))
      .execute()
  }

  /** Returns the workflow's cover image; 404 if none set. */
  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/{wid}/cover")
  def getCoverImage(@PathParam("wid") wid: Integer, @Auth user: SessionUser): CoverImageRequest = {
    if (!WorkflowAccess.hasReadAccess(wid, user.getUid)) {
      throw new ForbiddenException(s"You do not have access to workflow $wid")
    }
    val image = context
      .select(WORKFLOW_COVER_IMAGE.IMAGE)
      .from(WORKFLOW_COVER_IMAGE)
      .where(WORKFLOW_COVER_IMAGE.WID.eq(wid))
      .fetchOne(WORKFLOW_COVER_IMAGE.IMAGE)
    if (image == null) {
      throw new NotFoundException(s"Workflow $wid has no cover image")
    }
    CoverImageRequest(image)
  }

  /** Sets or replaces the workflow's cover image. */
  @PUT
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/{wid}/cover")
  def setCoverImage(
      @PathParam("wid") wid: Integer,
      request: CoverImageRequest,
      @Auth user: SessionUser
  ): Unit = {
    if (!WorkflowAccess.hasWriteAccess(wid, user.getUid)) {
      throw new ForbiddenException(s"You do not have permission to modify workflow $wid")
    }
    val image = Option(request.image).map(_.trim).getOrElse("")
    if (image.isEmpty) {
      throw new BadRequestException("Cover image is required")
    }
    if (!image.startsWith("data:image/")) {
      throw new BadRequestException("Cover image must be an image data URL")
    }
    if (image.length > COVER_IMAGE_MAX_CHARS) {
      throw new BadRequestException(
        s"Cover image is too large (limit ${COVER_IMAGE_MAX_CHARS / (1024 * 1024)} MB)"
      )
    }
    context
      .insertInto(WORKFLOW_COVER_IMAGE)
      .set(WORKFLOW_COVER_IMAGE.WID, wid)
      .set(WORKFLOW_COVER_IMAGE.IMAGE, image)
      .onConflict(WORKFLOW_COVER_IMAGE.WID)
      .doUpdate()
      .set(WORKFLOW_COVER_IMAGE.IMAGE, image)
      .execute()
  }

  /** Removes the workflow's cover image. Idempotent. */
  @DELETE
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/{wid}/cover")
  def deleteCoverImage(@PathParam("wid") wid: Integer, @Auth user: SessionUser): Unit = {
    if (!WorkflowAccess.hasWriteAccess(wid, user.getUid)) {
      throw new ForbiddenException(s"You do not have permission to modify workflow $wid")
    }
    context
      .deleteFrom(WORKFLOW_COVER_IMAGE)
      .where(WORKFLOW_COVER_IMAGE.WID.eq(wid))
      .execute()
  }

  @GET
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  @Path("/type/{wid}")
  def getWorkflowType(@PathParam("wid") wid: Integer): String = {
    // fetchOneByWid answers null for an id that matches no row, and dereferencing that answered
    // every such request with a 500 and a stack trace, which reads as a broken server rather than
    // as a workflow that is not there.
    val workflow: Workflow = workflowDao.fetchOneByWid(wid)
    if (workflow == null) {
      throw new NotFoundException(s"Workflow with id $wid not found")
    }
    if (workflow.getIsPublic) {
      "Public"
    } else {
      "Private"
    }
  }

  @GET
  @Produces(Array(MediaType.TEXT_PLAIN))
  @Path("/owner_name")
  def getOwnerName(@QueryParam("wid") wid: Integer): String = {
    if (wid == null)
      throw new BadRequestException("wid is required")
    context
      .select(USER.NAME)
      .from(USER)
      .join(WORKFLOW_OF_USER)
      .on(USER.UID.eq(WORKFLOW_OF_USER.UID))
      .where(WORKFLOW_OF_USER.WID.eq(wid))
      .fetchOneInto(classOf[String])
  }

  @GET
  @Path("/workflow_name")
  def getWorkflowName(@QueryParam("wid") wid: Integer): String = {
    if (wid == null)
      throw new BadRequestException("wid is required")
    publicField(wid, WORKFLOW.PUBLISHED_NAME, WORKFLOW.NAME)
  }

  /** The hub's public view of a workflow: the pinned version if one is pinned, the latest if not. */
  @GET
  @Path("/publicised/{wid}")
  def retrievePublicWorkflow(
      @PathParam("wid") wid: Integer
  ): WorkflowWithPrivilege = {
    val workflow = workflowDao.ctx
      .selectFrom(WORKFLOW)
      .where(WORKFLOW.WID.eq(wid))
      .and(WORKFLOW.IS_PUBLIC.isTrue)
      .fetchOne()
    if (workflow == null) {
      throw new NotFoundException(s"Public workflow with id $wid not found")
    }
    // Name and description come from the public copy for the same reason as the content: a pin has
    // to hold everything on show.
    val publicCopy = WorkflowPublishService.publicCopyOf(workflow.into(classOf[Workflow]))
    WorkflowWithPrivilege(
      publicCopy.name,
      publicCopy.description,
      workflow.getWid,
      publicCopy.content,
      workflow.getCreationTime,
      workflow.getLastModifiedTime,
      workflow.getIsPublic,
      readonly = true,
      // The view freezes with the copy: the form's definition lives inside the content.
      defaultView = publicCopy.defaultView
    )
  }

  @GET
  @Path("/workflow_description")
  def getWorkflowDescription(@QueryParam("wid") wid: Integer): String = {
    if (wid == null)
      throw new BadRequestException("wid is required")
    publicField(wid, WORKFLOW.PUBLISHED_DESCRIPTION, WORKFLOW.DESCRIPTION)
  }

  //TODO Get size from database
  @GET
  @Path("/size")
  @Produces(Array(MediaType.APPLICATION_JSON))
  def getSize(@QueryParam("wid") wids: java.util.List[Integer]): java.util.Map[Integer, Int] = {
    val result = new java.util.HashMap[Integer, Int]()
    if (wids != null && !wids.isEmpty) {
      workflowDao.ctx
        .selectFrom(WORKFLOW)
        .where(WORKFLOW.WID.in(wids))
        .fetch()
        .asScala
        .foreach { wf =>
          // Sized by the copy on show, so the number does not move when the author edits privately.
          val onShow = WorkflowPublishService.publicCopyOf(wf.into(classOf[Workflow]))
          result.put(wf.getWid, onShow.content.length)
        }
    }
    result
  }
}
