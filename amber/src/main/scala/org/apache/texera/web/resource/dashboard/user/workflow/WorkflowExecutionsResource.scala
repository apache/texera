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

import io.dropwizard.auth.Auth
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  FileResolver,
  VFSResourceType,
  VFSURIFactory
}
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.core.virtualidentity._
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, PortIdentity}
import org.apache.texera.amber.engine.architecture.logreplay.{ReplayDestination, ReplayLogRecord}
import org.apache.texera.amber.engine.common.Utils.{maptoStatusCode, stringToAggregatedState}
import org.apache.texera.amber.engine.common.storage.SequentialRecordStorage
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.auth.{JwtParser, SessionUser}
import org.apache.texera.auth.util.ComputingUnitAccess
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.SqlServer.withTransaction
import org.apache.texera.dao.jooq.generated.Tables._
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{WorkflowDao, WorkflowExecutionsDao}
import org.apache.texera.dao.jooq.generated.tables.pojos.{WorkflowExecutions, User => UserPojo}
import org.apache.texera.web.model.http.request.result.ResultExportRequest
import org.apache.texera.web.service.WarehouseReadGuard
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource._
import org.apache.texera.web.service.ResultExportService
import org.jooq.DSLContext
import play.api.libs.json.Json

import java.net.URI
import java.sql.Timestamp
import java.util.concurrent.TimeUnit
import javax.annotation.security.RolesAllowed
import javax.ws.rs._
import javax.ws.rs.core.{MediaType, Response}
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

object WorkflowExecutionsResource {
  private def context: DSLContext =
    SqlServer
      .getInstance()
      .createDSLContext()
  private def executionsDao = new WorkflowExecutionsDao(context.configuration)
  private def workflowDao = new WorkflowDao(context.configuration)

  private def getExecutionById(eId: Integer): WorkflowExecutions = {
    executionsDao.fetchOneByEid(eId)
  }

  def getExpiredExecutionsWithResultOrLog(timeToLive: Int): List[WorkflowExecutions] = {
    val deadline = new Timestamp(
      System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(timeToLive)
    )
    context
      .selectFrom(WORKFLOW_EXECUTIONS)
      .where(
        WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME.isNull
          .and(WORKFLOW_EXECUTIONS.STARTING_TIME.lt(deadline))
          .or(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME.lt(deadline))
      )
      .and(
        WORKFLOW_EXECUTIONS.RESULT.ne("").or(WORKFLOW_EXECUTIONS.LOG_LOCATION.ne(""))
      )
      .fetchInto(classOf[WorkflowExecutions])
      .asScala
      .toList
  }

  /**
    * This function retrieves the latest execution id of a workflow
    *
    * @param wid workflow id
    * @return Integer
    */
  def getLatestExecutionID(wid: Integer, cuid: Integer): Option[Integer] = {
    val executions = context
      .select(WORKFLOW_EXECUTIONS.EID)
      .from(WORKFLOW_EXECUTIONS)
      .join(WORKFLOW_VERSION)
      .on(WORKFLOW_EXECUTIONS.VID.eq(WORKFLOW_VERSION.VID))
      .where(WORKFLOW_VERSION.WID.eq(wid).and(WORKFLOW_EXECUTIONS.CUID.eq(cuid)))
      .fetchInto(classOf[Integer])
      .asScala
      .toList
    if (executions.isEmpty) {
      None
    } else {
      Some(executions.max)
    }
  }

  /**
    * Computes which operators of the workflow's *current* content are restricted due to dataset
    * access controls. This is what the export dialog greys out; it is advice to the UI, so a
    * workflow row that is missing or does not parse simply restricts nothing here.
    *
    * The export endpoints do not use this: they check the version that produced the results,
    * see [[getExecutedNonDownloadableOperatorMap]].
    *
    * @param wid The workflow ID
    * @param currentUser The current user making the request
    * @return Map of operator ID -> Set of (ownerEmail, datasetName) tuples that block its export
    */
  private def getNonDownloadableOperatorMap(
      wid: Int,
      currentUser: UserPojo
  ): Map[String, Set[(String, String)]] = {
    val workflowRecord = context
      .select(WORKFLOW.CONTENT)
      .from(WORKFLOW)
      .where(WORKFLOW.WID.eq(wid).and(WORKFLOW.CONTENT.isNotNull).and(WORKFLOW.CONTENT.ne("")))
      .fetchOne()

    if (workflowRecord == null) {
      Map.empty
    } else {
      Try(nonDownloadableOperatorMap(workflowRecord.value1(), currentUser)).getOrElse(Map.empty)
    }
  }

  /**
    * The same restriction map, computed from the workflow version that produced the results the
    * export would release: the latest execution on `(wid, cuid)`, which is exactly the one
    * `ResultExportService` reads from.
    *
    * The current content is not a safe input for this. The rows released span every version of
    * the workflow, while the current content is something anyone with write access can edit —
    * clearing a scan's `fileName` and saving would otherwise unblock results that were computed
    * from the locked dataset.
    *
    * Fails closed: if the executed version cannot be reconstructed or does not parse, the answer
    * is `None` and the caller must deny. When there is no execution at all there are no results
    * to release, so the map is empty and the export fails later on the missing execution.
    *
    * @return Some(map of operator ID -> blocking datasets), or None when it cannot be determined
    */
  private def getExecutedNonDownloadableOperatorMap(
      wid: Integer,
      cuid: Integer,
      currentUser: UserPojo
  ): Option[Map[String, Set[(String, String)]]] =
    getLatestExecutionID(wid, cuid) match {
      case None => Some(Map.empty)
      case Some(eid) =>
        Try {
          val executedVid = getExecutionById(eid).getVid
          val workflow = workflowDao.fetchOneByWid(wid)
          // A version's delta turns the content saved with it back into what came before it, so
          // undoing every save made after the executed version yields what that execution ran.
          val laterVersions = WorkflowVersionResource
            .fetchSubsequentVersions(wid, executedVid, context)
            .filter(_.getVid > executedVid)
          val executedContent =
            WorkflowVersionResource.applyPatch(laterVersions, workflow).getContent
          nonDownloadableOperatorMap(executedContent, currentUser)
        }.toOption
    }

  /**
    * Computes which operators of the given workflow content are restricted due to dataset access
    * controls.
    *
    * This function:
    * 1. Parses the workflow JSON to find all operators and their dataset dependencies
    * 2. Identifies operators using non-downloadable datasets that the user doesn't own
    * 3. Uses BFS to propagate restrictions through the workflow graph
    * 4. Returns a map of operator IDs to the restricted datasets they depend on
    *
    * @param content The workflow content JSON; throws if it is not a JSON object
    * @param currentUser The current user making the export request
    * @return Map of operator ID -> Set of (ownerEmail, datasetName) tuples that block its export
    */
  private def nonDownloadableOperatorMap(
      content: String,
      currentUser: UserPojo
  ): Map[String, Set[(String, String)]] = {
    val rootNode = objectMapper.readTree(content)
    if (rootNode == null || !rootNode.isObject) {
      throw new IllegalArgumentException("Workflow content is not a JSON object")
    }

    val operatorsNode = rootNode.path("operators")
    val linksNode = rootNode.path("links")

    // Collect all datasets used by operators (that user doesn't own)
    val operatorDatasets = mutable.Map.empty[String, (String, String)]

    operatorsNode.elements().asScala.foreach { operatorNode =>
      val operatorId = operatorNode.path("operatorID").asText("")
      if (operatorId.nonEmpty) {
        val fileNameNode = operatorNode.path("operatorProperties").path("fileName")
        if (fileNameNode.isTextual) {
          FileResolver.parseDatasetOwnerAndName(fileNameNode.asText()).foreach {
            case (ownerEmail, datasetName) =>
              val isOwner =
                Option(currentUser.getEmail)
                  .exists(_.equalsIgnoreCase(ownerEmail))
              if (!isOwner) {
                operatorDatasets.update(operatorId, (ownerEmail, datasetName))
              }
          }
        }
      }
    }

    if (operatorDatasets.isEmpty) {
      return Map.empty
    }

    // Query all datasets
    val uniqueDatasets = operatorDatasets.values.toSet
    val conditions = uniqueDatasets.map {
      case (ownerEmail, datasetName) =>
        USER.EMAIL.equalIgnoreCase(ownerEmail).and(DATASET.NAME.equalIgnoreCase(datasetName))
    }

    val nonDownloadableDatasets = context
      .select(USER.EMAIL, DATASET.NAME)
      .from(DATASET)
      .join(USER)
      .on(DATASET.OWNER_UID.eq(USER.UID))
      .where(conditions.reduce((a, b) => a.or(b)))
      .and(DATASET.IS_DOWNLOADABLE.eq(false))
      .fetch()
      .asScala
      .map(record => (record.value1(), record.value2()))
      .toSet

    // Filter to only operators with non-downloadable datasets
    val restrictedSourceMap = operatorDatasets.filter {
      case (_, dataset) =>
        nonDownloadableDatasets.contains(dataset)
    }

    // Build dependency graph
    val adjacency = mutable.Map.empty[String, mutable.ListBuffer[String]]

    linksNode.elements().asScala.foreach { linkNode =>
      val sourceId = linkNode.path("source").path("operatorID").asText("")
      val targetId = linkNode.path("target").path("operatorID").asText("")
      if (sourceId.nonEmpty && targetId.nonEmpty) {
        adjacency.getOrElseUpdate(sourceId, mutable.ListBuffer.empty[String]) += targetId
      }
    }

    // BFS to propagate restrictions
    val restrictionMap = mutable.Map.empty[String, Set[(String, String)]]
    val queue = mutable.Queue.empty[(String, Set[(String, String)])]

    restrictedSourceMap.foreach {
      case (operatorId, dataset) =>
        queue.enqueue(operatorId -> Set(dataset))
    }

    while (queue.nonEmpty) {
      val (currentOperatorId, datasetSet) = queue.dequeue()
      val existing = restrictionMap.getOrElse(currentOperatorId, Set.empty)
      val merged = existing ++ datasetSet
      if (merged != existing) {
        restrictionMap.update(currentOperatorId, merged)
        adjacency
          .get(currentOperatorId)
          .foreach(_.foreach(nextOperator => queue.enqueue(nextOperator -> merged)))
      }
    }

    restrictionMap.toMap
  }

  def insertOperatorExecutions(
      eid: Long,
      opId: String,
      uri: URI
  ): Unit = {
    context
      .insertInto(OPERATOR_EXECUTIONS)
      .columns(
        OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID,
        OPERATOR_EXECUTIONS.OPERATOR_ID,
        OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_URI
      )
      .values(eid.toInt, opId, uri.toString)
      .execute()
  }

  def updateRuntimeStatsUri(wid: Long, eid: Long, uri: URI): Unit = {
    context
      .update(WORKFLOW_EXECUTIONS)
      .set(WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI, uri.toString)
      .where(
        WORKFLOW_EXECUTIONS.EID
          .eq(eid.toInt)
          .and(
            WORKFLOW_EXECUTIONS.VID.in(
              context
                .select(WORKFLOW_VERSION.VID)
                .from(WORKFLOW_VERSION)
                .where(WORKFLOW_VERSION.WID.eq(wid.toInt))
            )
          )
      )
      .execute()
  }

  def getResultUrisByExecutionId(eid: ExecutionIdentity): List[URI] = {
    context
      .select(OPERATOR_PORT_EXECUTIONS.RESULT_URI)
      .from(OPERATOR_PORT_EXECUTIONS)
      .where(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .fetchInto(classOf[String])
      .asScala
      .toList
      .filter(uri => uri != null && uri.nonEmpty)
      .map(URI.create)
  }

  def getConsoleMessagesUriByExecutionId(eid: ExecutionIdentity): List[URI] =
    context
      .select(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_URI)
      .from(OPERATOR_EXECUTIONS)
      .where(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .fetchInto(classOf[String])
      .asScala
      .toList
      .filter(uri => uri != null && uri.nonEmpty)
      .map(URI.create)

  def getRuntimeStatsUriByExecutionId(eid: ExecutionIdentity): Option[URI] =
    Option(
      context
        .select(WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI)
        .from(WORKFLOW_EXECUTIONS)
        .where(WORKFLOW_EXECUTIONS.EID.eq(eid.id.toInt))
        .fetchOneInto(classOf[String])
    ).filter(_.nonEmpty)
      .map(URI.create)

  def getWorkflowExecutions(
      wid: Integer,
      context: DSLContext,
      statusCodes: Set[Byte] = Set.empty
  ): List[WorkflowExecutionEntry] = {
    var condition = WORKFLOW_VERSION.WID.eq(wid)

    if (statusCodes.nonEmpty) {
      condition = condition.and(
        WORKFLOW_EXECUTIONS.STATUS.in(statusCodes.map(Byte.box).asJava)
      )
    }

    context
      .select(
        WORKFLOW_EXECUTIONS.EID,
        WORKFLOW_EXECUTIONS.VID,
        WORKFLOW_EXECUTIONS.CUID,
        WORKFLOW_EXECUTIONS.WHID,
        USER.NAME,
        USER.AVATAR,
        WORKFLOW_EXECUTIONS.STATUS,
        WORKFLOW_EXECUTIONS.RESULT,
        WORKFLOW_EXECUTIONS.STARTING_TIME,
        WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME,
        WORKFLOW_EXECUTIONS.BOOKMARKED,
        WORKFLOW_EXECUTIONS.NAME,
        WORKFLOW_EXECUTIONS.LOG_LOCATION
      )
      .from(WORKFLOW_EXECUTIONS)
      .join(WORKFLOW_VERSION)
      .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
      .join(USER)
      .on(WORKFLOW_EXECUTIONS.UID.eq(USER.UID))
      .where(condition)
      .orderBy(WORKFLOW_EXECUTIONS.EID.desc())
      .fetchInto(classOf[WorkflowExecutionEntry])
      .asScala
      .toList
  }

  def deleteConsoleMessageAndExecutionResultUris(eid: ExecutionIdentity): Unit = {
    context
      .delete(OPERATOR_PORT_EXECUTIONS)
      .where(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .execute()
    context
      .delete(OPERATOR_EXECUTIONS)
      .where(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .execute()
  }

  /**
    * Removes all resources related to the specified execution IDs,
    * including runtime statistics, console messages, result documents, and database records.
    *
    * @param eids Array of execution IDs to be cleaned up.
    */
  def removeAllExecutionFiles(eids: Array[Integer]): Unit = {
    val eIdsLong = eids.map(_.toLong)
    val eIdsList = eIdsLong.toSeq.asJava

    // Collect all related document URIs (runtime stats, console logs, results)
    val uris: Seq[URI] = eIdsLong.toIndexedSeq.flatMap { eid =>
      val execId = ExecutionIdentity(eid)
      WorkflowExecutionsResource
        .getRuntimeStatsUriByExecutionId(execId)
        .toList ++
        WorkflowExecutionsResource.getConsoleMessagesUriByExecutionId(execId) ++
        WorkflowExecutionsResource.getResultUrisByExecutionId(execId)
    }

    // Delete execution-related URIs from database tables
    context
      .deleteFrom(WORKFLOW_EXECUTIONS)
      .where(WORKFLOW_EXECUTIONS.EID.in(eIdsList))
      .execute()

    // Clear corresponding Iceberg documents. While per-user warehouses are disabled,
    // cleanup must not reach into them (#6930) — those URIs are skipped.
    uris.filterNot(WarehouseReadGuard.skipWhileDisabled(_)).foreach { uri =>
      try {
        DocumentFactory.openDocument(uri)._1.clear()
      } catch {
        case _: Throwable =>
        // Document already deleted – safe to ignore
      }
    }
  }

  /**
    * Updates the result size of the corresponding Iceberg document in the database.
    *
    * @param eid          Execution ID associated with the result.
    * @param globalPortId Global port identifier for the operator output.
    * @param size         Size of the result in bytes.
    */
  def updateResultSize(
      eid: ExecutionIdentity,
      globalPortId: GlobalPortIdentity,
      size: Long
  ): Unit = {
    context
      .update(OPERATOR_PORT_EXECUTIONS)
      .set(OPERATOR_PORT_EXECUTIONS.RESULT_SIZE, java.lang.Long.valueOf(size))
      .where(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .and(OPERATOR_PORT_EXECUTIONS.GLOBAL_PORT_ID.eq(globalPortId.serializeAsString))
      .execute()
  }

  /**
    * Updates the size of the runtime statistics stored via Iceberg document.
    *
    * @param eid Execution ID associated with the runtime statistics document.
    */
  def updateRuntimeStatsSize(eid: ExecutionIdentity): Unit = {
    val statsUriOpt = context
      .select(WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI)
      .from(WORKFLOW_EXECUTIONS)
      .where(WORKFLOW_EXECUTIONS.EID.eq(eid.id.toInt))
      .fetchOptionalInto(classOf[String])
      .map(URI.create)

    if (statsUriOpt.isPresent) {
      updateRuntimeStatsSize(
        eid,
        DocumentFactory.openDocument(statsUriOpt.get)._1.getTotalFileSize
      )
    }
  }

  /**
    * Stores an already-measured runtime statistics size, mirroring updateResultSize.
    *
    * @param eid  Execution ID associated with the runtime statistics document.
    * @param size Size of the runtime statistics in bytes.
    */
  def updateRuntimeStatsSize(eid: ExecutionIdentity, size: Long): Unit = {
    context
      .update(WORKFLOW_EXECUTIONS)
      .set(WORKFLOW_EXECUTIONS.RUNTIME_STATS_SIZE, java.lang.Long.valueOf(size))
      .where(WORKFLOW_EXECUTIONS.EID.eq(eid.id.toInt))
      .execute()
  }

  /**
    * Updates the size of the console message stored via Iceberg document.
    *
    * @param eid  Execution ID associated with the console message.
    * @param opId Operator ID of the corresponding operator.
    */
  def updateConsoleMessageSize(eid: ExecutionIdentity, opId: OperatorIdentity): Unit = {
    val uriOpt = context
      .select(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_URI)
      .from(OPERATOR_EXECUTIONS)
      .where(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .and(OPERATOR_EXECUTIONS.OPERATOR_ID.eq(opId.id))
      .fetchOptionalInto(classOf[String])
      .map(URI.create)

    if (uriOpt.isPresent) {
      updateConsoleMessageSize(
        eid,
        opId,
        DocumentFactory.openDocument(uriOpt.get)._1.getTotalFileSize
      )
    }
  }

  /**
    * Stores an already-measured console message size, mirroring updateResultSize.
    *
    * @param eid  Execution ID associated with the console message.
    * @param opId Operator ID of the corresponding operator.
    * @param size Size of the console messages in bytes.
    */
  def updateConsoleMessageSize(eid: ExecutionIdentity, opId: OperatorIdentity, size: Long): Unit = {
    context
      .update(OPERATOR_EXECUTIONS)
      .set(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_SIZE, java.lang.Long.valueOf(size))
      .where(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .and(OPERATOR_EXECUTIONS.OPERATOR_ID.eq(opId.id))
      .execute()
  }

  /**
    * This method is mainly used for frontend requests. Given a logicalOpId and an outputPortId of an execution,
    * this method finds the URI for a globalPortId that both: 1. matches the logicalOpId and outputPortId, and
    * 2. is an external port. Currently the lookup is O(n), where n is the number of globalPortIds for this execution.
    * TODO: Optimize the lookup once the frontend also has information about physical operators.
    */
  def getResultUriByLogicalPortId(
      eid: ExecutionIdentity,
      opId: OperatorIdentity,
      portId: PortIdentity
  ): Option[URI] = {
    def isMatchingExternalPortURI(uri: URI): Boolean = {
      val components = VFSURIFactory.decodeURI(uri)
      components.globalPortId.exists { globalPortId =>
        !globalPortId.portId.internal &&
        globalPortId.opId.logicalOpId == opId &&
        globalPortId.portId == portId &&
        components.resourceType == VFSResourceType.RESULT
      }
    }

    val urisOfEid: List[URI] =
      context
        .select(OPERATOR_PORT_EXECUTIONS.RESULT_URI)
        .from(OPERATOR_PORT_EXECUTIONS)
        .where(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
        .fetchInto(classOf[String])
        .asScala
        .toList
        .map(URI.create)

    urisOfEid.find(isMatchingExternalPortURI)
  }

  case class WorkflowExecutionEntry(
      eId: Integer,
      vId: Integer,
      cuId: Integer,
      whId: Integer,
      userName: String,
      avatar: String,
      status: Byte,
      result: String,
      startingTime: Timestamp,
      completionTime: Timestamp,
      bookmarked: Boolean,
      name: String,
      logLocation: String
  )

  case class WorkflowRuntimeStatistics(
      operatorId: String,
      timestamp: Timestamp,
      inputTupleCount: Long,
      inputTupleSize: Long,
      outputTupleCount: Long,
      outputTupleSize: Long,
      dataProcessingTime: Long,
      controlProcessingTime: Long,
      idleTime: Long,
      numWorkers: Int,
      status: Int
  )
}

case class ExecutionGroupBookmarkRequest(
    wid: Integer,
    eIds: Array[Integer],
    isBookmarked: Boolean
)

case class ExecutionGroupDeleteRequest(wid: Integer, eIds: Array[Integer])

case class ExecutionRenameRequest(wid: Integer, eId: Integer, executionName: String)

@Produces(Array(MediaType.APPLICATION_JSON, MediaType.APPLICATION_OCTET_STREAM, "application/zip"))
@Path("/executions")
class WorkflowExecutionsResource {

  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{wid}/latest")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def retrieveLatestExecutionEntry(
      @PathParam("wid") wid: Integer,
      @Auth sessionUser: SessionUser
  ): WorkflowExecutionEntry = {

    validateUserCanAccessWorkflow(sessionUser.getUser.getUid, wid)

    withTransaction(context) { ctx =>
      val latestEntryOpt =
        ctx
          .select(
            WORKFLOW_EXECUTIONS.EID,
            WORKFLOW_EXECUTIONS.VID,
            WORKFLOW_EXECUTIONS.CUID,
            WORKFLOW_EXECUTIONS.WHID,
            USER.NAME,
            USER.AVATAR,
            WORKFLOW_EXECUTIONS.STATUS,
            WORKFLOW_EXECUTIONS.RESULT,
            WORKFLOW_EXECUTIONS.STARTING_TIME,
            WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME,
            WORKFLOW_EXECUTIONS.BOOKMARKED,
            WORKFLOW_EXECUTIONS.NAME,
            WORKFLOW_EXECUTIONS.LOG_LOCATION
          )
          .from(WORKFLOW_EXECUTIONS)
          .join(WORKFLOW_VERSION)
          .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
          .join(USER)
          .on(WORKFLOW_EXECUTIONS.UID.eq(USER.UID))
          .where(WORKFLOW_VERSION.WID.eq(wid))
          // sort by latest VID first, then latest start-time
          .orderBy(
            WORKFLOW_EXECUTIONS.VID.desc(),
            WORKFLOW_EXECUTIONS.EID.desc()
          )
          .limit(1)
          .fetchInto(classOf[WorkflowExecutionEntry])
          .asScala
          .headOption

      latestEntryOpt.getOrElse {
        throw new ForbiddenException("Executions doesn't exist")
      }
    }
  }

  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{wid}/interactions/{eid}")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def retrieveInteractionHistory(
      @PathParam("wid") wid: Integer,
      @PathParam("eid") eid: Integer,
      @Auth sessionUser: SessionUser
  ): List[String] = {
    val user = sessionUser.getUser
    if (!WorkflowAccessResource.hasReadAccess(wid, user.getUid)) {
      List()
    } else {
      val logLocation = context
        .select(WORKFLOW_EXECUTIONS.LOG_LOCATION)
        .from(WORKFLOW_EXECUTIONS)
        .join(WORKFLOW_VERSION)
        .on(WORKFLOW_EXECUTIONS.VID.eq(WORKFLOW_VERSION.VID))
        .where(WORKFLOW_EXECUTIONS.EID.eq(eid).and(WORKFLOW_VERSION.WID.eq(wid)))
        .fetchOneInto(classOf[String])
      if (logLocation != null && logLocation.nonEmpty) {
        val storage =
          SequentialRecordStorage.getStorage[ReplayLogRecord](Some(new URI(logLocation)))
        val result = new mutable.ArrayBuffer[EmbeddedControlMessageIdentity]()
        storage.getReader("COORDINATOR").mkRecordIterator().foreach {
          case destination: ReplayDestination =>
            result.append(destination.id)
          case _ =>
        }
        result.map(_.id).toList
      } else {
        List()
      }
    }
  }

  /**
    * This method returns the executions of a workflow given by its ID
    *
    * @return executions[]
    */
  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{wid}")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def retrieveExecutionsOfWorkflow(
      @PathParam("wid") wid: Integer,
      @Auth sessionUser: SessionUser,
      @QueryParam("status") status: String
  ): List[WorkflowExecutionEntry] = {
    val user = sessionUser.getUser
    if (!WorkflowAccessResource.hasReadAccess(wid, user.getUid)) {
      List()
    } else {
      val statusCodes: Set[Byte] =
        Option(status)
          .map(_.trim)
          .filter(_.nonEmpty)
          .map { raw =>
            val tokens = raw.split(',').map(_.trim.toLowerCase).filter(_.nonEmpty)
            try {
              tokens.map(stringToAggregatedState).map(maptoStatusCode).toSet
            } catch {
              case e: IllegalArgumentException =>
                throw new BadRequestException(e.getMessage)
            }
          }
          .getOrElse(Set.empty[Byte])
      getWorkflowExecutions(wid, context, statusCodes)
    }
  }

  @GET
  @Produces(Array(MediaType.APPLICATION_JSON))
  @Path("/{wid}/stats/{eid}")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def retrieveWorkflowRuntimeStatistics(
      @PathParam("wid") wid: Integer,
      @PathParam("eid") eid: Integer,
      @Auth sessionUser: SessionUser
  ): List[WorkflowRuntimeStatistics] = {
    validateUserCanAccessWorkflow(sessionUser.getUser.getUid, wid)

    // Create URI for runtime statistics
    val uriString: String = context
      .select(WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI)
      .from(WORKFLOW_EXECUTIONS)
      .where(
        WORKFLOW_EXECUTIONS.EID
          .eq(eid)
          .and(
            WORKFLOW_EXECUTIONS.VID.in(
              context
                .select(WORKFLOW_VERSION.VID)
                .from(WORKFLOW_VERSION)
                .where(WORKFLOW_VERSION.WID.eq(wid))
            )
          )
      )
      .fetchOneInto(classOf[String])

    if (uriString == null || uriString.isEmpty) {
      throw new NoSuchElementException(
        "No runtime statistics URI found for the given execution ID."
      )
    }

    val uri: URI = new URI(uriString)
    // Refuse to read per-user-warehouse statistics while the feature is off (#6930).
    WarehouseReadGuard.assertReadable(uri)
    val document = DocumentFactory.openDocument(uri)._1

    // Read all records from Iceberg and convert to WorkflowRuntimeStatistics
    document
      .get()
      .map(tuple => {
        val record = tuple.asInstanceOf[Tuple]
        WorkflowRuntimeStatistics(
          operatorId = record.getField(0).asInstanceOf[String],
          timestamp = record.getField(1).asInstanceOf[Timestamp],
          inputTupleCount = record.getField(2).asInstanceOf[Long],
          inputTupleSize = record.getField(3).asInstanceOf[Long],
          outputTupleCount = record.getField(4).asInstanceOf[Long],
          outputTupleSize = record.getField(5).asInstanceOf[Long],
          dataProcessingTime = record.getField(6).asInstanceOf[Long],
          controlProcessingTime = record.getField(7).asInstanceOf[Long],
          idleTime = record.getField(8).asInstanceOf[Long],
          numWorkers = record.getField(9).asInstanceOf[Int],
          status = record.getField(10).asInstanceOf[Int]
        )
      })
      .toList
  }

  /** Sets a group of executions' bookmarks to the payload passed in the body. */
  @PUT
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Path("/set_execution_bookmarks")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def setExecutionAreBookmarked(
      request: ExecutionGroupBookmarkRequest,
      @Auth sessionUser: SessionUser
  ): Unit = {
    validateUserCanAccessWorkflow(sessionUser.getUser.getUid, request.wid)
    val eIdsList = request.eIds.toSeq.asJava
    if (request.isBookmarked) {
      // If currently bookmarked, un-bookmark (set bookmarked = false)
      context
        .update(WORKFLOW_EXECUTIONS)
        .set(WORKFLOW_EXECUTIONS.BOOKMARKED, java.lang.Boolean.valueOf(false))
        .where(WORKFLOW_EXECUTIONS.EID.in(eIdsList))
        .execute()
    } else {
      // If currently not bookmarked, bookmark (set bookmarked = true)
      context
        .update(WORKFLOW_EXECUTIONS)
        .set(WORKFLOW_EXECUTIONS.BOOKMARKED, java.lang.Boolean.valueOf(true))
        .where(WORKFLOW_EXECUTIONS.EID.in(eIdsList))
        .execute()
    }

  }

  /** Determine if the user is authorized to access the workflow, if not raise 401 */
  private def validateUserCanAccessWorkflow(uid: Integer, wid: Integer): Unit = {
    if (!WorkflowAccessResource.hasReadAccess(wid, uid))
      throw new WebApplicationException(Response.Status.UNAUTHORIZED)
  }

  private def workflowAccessDeniedResponse: Response =
    Response
      .status(Response.Status.UNAUTHORIZED)
      .`type`(MediaType.APPLICATION_JSON)
      .entity(Map("error" -> "No sufficient access privilege.").asJava)
      .build()

  /** 403 rather than the 401 above, for a caller who *can* read the workflow but may not take
    * this particular data out of it. On `/result/export/dataset` the distinction is also
    * operational: the frontend's UnauthorizedHttpInterceptor reads any 401 on an authenticated
    * request as an expired session and logs the user out, which is the wrong outcome for a live
    * session that simply asked for something it is not entitled to. (`/result/export/local` is
    * posted from a hidden form, so the interceptor never sees its response either way.)
    */
  private def exportDeniedResponse(message: String): Response =
    Response
      .status(Response.Status.FORBIDDEN)
      .`type`(MediaType.APPLICATION_JSON)
      .entity(Map("error" -> message).asJava)
      .build()

  /** Authorizes one result-export request, for both the local and the dataset endpoint.
    *
    * Three things have to hold before results leave the system:
    *
    *   1. the caller can read the workflow the results belong to;
    *   2. the caller can reach the computing unit that produced them — `getLatestExecutionID`
    *      selects on `(wid, cuid)` alone, so the unit is as much a caller-chosen key as the
    *      workflow id is;
    *   3. no requested operator carries data from a dataset whose owner marked it
    *      non-downloadable. `getWorkflowResultDownloadability` hands the same map to the UI,
    *      which greys those operators out — but that is advice to a cooperating client, and
    *      both export endpoints are reachable directly. Here the map is computed from the
    *      version that produced the results, not the current content, and an undeterminable
    *      map denies.
    *
    * @return the response to send back, or None when the export may proceed
    */
  private def validateUserCanExportResult(
      user: UserPojo,
      request: ResultExportRequest
  ): Option[Response] = {
    if (!WorkflowAccessResource.hasReadAccess(request.workflowId, user.getUid)) {
      Some(workflowAccessDeniedResponse)
    } else if (
      ComputingUnitAccess
        .getComputingUnitAccess(request.computingUnitId, user.getUid)
        .eq(PrivilegeEnum.NONE)
    ) {
      Some(exportDeniedResponse("No sufficient access privilege to the computing unit."))
    } else {
      getExecutedNonDownloadableOperatorMap(
        request.workflowId,
        request.computingUnitId,
        user
      ) match {
        case None =>
          Some(
            exportDeniedResponse(
              "Could not determine the dataset restrictions of the executed workflow version."
            )
          )
        case Some(restrictions) =>
          val blockingDatasets =
            request.operators.flatMap(op => restrictions.getOrElse(op.id, Set.empty)).distinct
          if (blockingDatasets.isEmpty) {
            None
          } else {
            val labels = blockingDatasets.map {
              case (ownerEmail, datasetName) => s"$datasetName ($ownerEmail)"
            }
            Some(
              exportDeniedResponse(
                s"Export is blocked by non-downloadable dataset(s): ${labels.mkString(", ")}"
              )
            )
          }
      }
    }
  }

  /** Delete a group of executions */
  @PUT
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Path("/delete_executions")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def groupDeleteExecutionsOfWorkflow(
      request: ExecutionGroupDeleteRequest,
      @Auth sessionUser: SessionUser
  ): Unit = {
    validateUserCanAccessWorkflow(sessionUser.getUser.getUid, request.wid)
    removeAllExecutionFiles(request.eIds)
  }

  /** Name a single execution * */
  @POST
  @Consumes(Array(MediaType.APPLICATION_JSON))
  @Path("/update_execution_name")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def updateWorkflowExecutionsName(
      request: ExecutionRenameRequest,
      @Auth sessionUser: SessionUser
  ): Unit = {
    validateUserCanAccessWorkflow(sessionUser.getUser.getUid, request.wid)
    val execution = getExecutionById(request.eId)
    execution.setName(request.executionName)
    executionsDao.update(execution)
  }

  /**
    * Returns which operators are restricted from export due to dataset access controls.
    * This endpoint allows the frontend to check restrictions before attempting export.
    *
    * @param wid The workflow ID to check
    * @param user The authenticated user
    * @return JSON map of operator ID -> array of {ownerEmail, datasetName} that block its export
    */
  @GET
  @Path("/{wid}/result/downloadability")
  @Produces(Array(MediaType.APPLICATION_JSON))
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def getWorkflowResultDownloadability(
      @PathParam("wid") wid: Integer,
      @Auth user: SessionUser
  ): Response = {
    validateUserCanAccessWorkflow(user.getUser.getUid, wid)

    val datasetRestrictions = getNonDownloadableOperatorMap(wid, user.user)

    // Convert to frontend-friendly format: Map[operatorId -> Array[datasetLabel]]
    val restrictionMap = datasetRestrictions.map {
      case (operatorId, datasets) =>
        operatorId -> datasets.map {
          case (ownerEmail, datasetName) => s"$datasetName ($ownerEmail)"
        }.toArray
    }.asJava

    Response.ok(restrictionMap).build()
  }

  @POST
  @Path("/result/export/dataset")
  @RolesAllowed(Array("REGULAR", "ADMIN"))
  def exportResultToDataset(request: ResultExportRequest, @Auth user: SessionUser): Response = {
    try {
      validateUserCanExportResult(user.getUser, request) match {
        case Some(denial) => denial
        case None =>
          val resultExportService =
            new ResultExportService(WorkflowIdentity(request.workflowId), request.computingUnitId)
          resultExportService.exportToDataset(user.user, request)
      }
    } catch {
      case ex: Exception =>
        Response
          .status(Response.Status.INTERNAL_SERVER_ERROR)
          .`type`(MediaType.APPLICATION_JSON)
          .entity(Map("error" -> ex.getMessage).asJava)
          .build()
    }
  }

  @POST
  @Path("/result/export/local")
  @Consumes(Array(MediaType.APPLICATION_FORM_URLENCODED))
  def exportResultToLocal(
      @FormParam("request") requestJson: String,
      @FormParam("token") token: String
  ): Response = {

    try {
      val userOpt = JwtParser.parseToken(token)
      if (!userOpt.isPresent) {
        throw new RuntimeException("Invalid or expired token")
      }
      val user = userOpt.get()
      val role = user.getUser.getRole
      val RolesAllowed = Set(UserRoleEnum.REGULAR, UserRoleEnum.ADMIN)
      if (!RolesAllowed.contains(role)) {
        throw new RuntimeException("User role is not allowed to perform this download")
      }

      val request = Json.parse(requestJson).as[ResultExportRequest]
      validateUserCanExportResult(user.getUser, request) match {
        case Some(denial) => denial
        case None =>
          val resultExportService =
            new ResultExportService(WorkflowIdentity(request.workflowId), request.computingUnitId)
          resultExportService.exportToLocal(request)
      }

    } catch {
      case ex: Exception =>
        Response
          .status(Response.Status.INTERNAL_SERVER_ERROR)
          .`type`(MediaType.APPLICATION_JSON)
          .entity(Map("error" -> ex.getMessage).asJava)
          .build()
    }
  }
}
