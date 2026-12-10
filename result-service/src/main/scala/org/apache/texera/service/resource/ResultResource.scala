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

import com.fasterxml.jackson.databind.node.ObjectNode
import io.dropwizard.auth.Auth
import jakarta.annotation.security.RolesAllowed
import jakarta.ws.rs.core.MediaType
import jakarta.ws.rs.{
  BadRequestException,
  DefaultValue,
  ForbiddenException,
  GET,
  NotFoundException,
  Path,
  PathParam,
  Produces,
  QueryParam,
  ServiceUnavailableException
}
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  DocumentNotFoundException,
  WarehouseReadGuard,
  WarehouseUnavailableException
}
import org.apache.texera.amber.core.tuple.{Attribute, Schema, Tuple, TupleUtils}
import org.apache.texera.amber.core.workflow.{GlobalPortIdentity, TerminalWorkflowExecutionStatus}
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde
import org.apache.texera.auth.SessionUser
import org.apache.texera.auth.util.ComputingUnitAccess
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{
  OPERATOR_PORT_EXECUTIONS,
  WORKFLOW_EXECUTIONS,
  WORKFLOW_VERSION
}
import org.apache.texera.dao.jooq.generated.enums.{OutputModeEnum, PrivilegeEnum}
import org.apache.texera.service.resource.ResultResource._
import org.jooq.DSLContext

import java.net.URI
import java.util.Locale
import scala.jdk.CollectionConverters._

object ResultResource {
  // A page is read into memory in a service everyone shares, so one request must not be able to
  // ask for a whole table. This is far above the rows a result panel shows at once.
  private val MaxPageSize = 1000

  private def context: DSLContext = SqlServer.getInstance().createDSLContext()

  case class LatestExecution(eid: Integer)

  /** One result of an execution. `outputMode` and `rowCount` are empty where not recorded. */
  case class PortResult(
      operatorId: String,
      portIndex: Int,
      outputMode: Option[String],
      rowCount: Option[Long]
  )

  case class ResultPage(table: List[ObjectNode], schema: List[Attribute], rowCount: Long)

  /** A result an execution stored, as its row in `operator_port_executions` records it. */
  private case class StoredResult(
      port: GlobalPortIdentity,
      uri: URI,
      outputMode: Option[OutputModeEnum],
      rowCount: Option[Long]
  )
}

/**
  * Reads the results of an execution, running or finished. Each read loads the table's current
  * snapshot, so the pages of a running execution are as fresh as what it has committed.
  */
@Path("/results")
@Produces(Array(MediaType.APPLICATION_JSON))
@RolesAllowed(Array("REGULAR", "ADMIN"))
class ResultResource {

  /**
    * The caller's own latest finished execution of a workflow. It names only an execution the
    * caller started, so it needs no access check of its own.
    */
  @GET
  @Path("/workflows/{wid}/latest-execution")
  def getLatestExecution(
      @PathParam("wid") wid: Integer,
      @Auth user: SessionUser
  ): LatestExecution = {
    val eid = context
      .select(WORKFLOW_EXECUTIONS.EID)
      .from(WORKFLOW_EXECUTIONS)
      .join(WORKFLOW_VERSION)
      .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
      .where(WORKFLOW_VERSION.WID.eq(wid))
      .and(WORKFLOW_EXECUTIONS.UID.eq(user.getUid))
      .and(WORKFLOW_EXECUTIONS.STATUS.in(TerminalWorkflowExecutionStatus.dbStatuses: _*))
      .orderBy(WORKFLOW_EXECUTIONS.EID.desc())
      .limit(1)
      .fetchOneInto(classOf[Integer])
    if (eid == null) {
      throw new NotFoundException(s"you have no finished execution of workflow $wid")
    }
    LatestExecution(eid)
  }

  /** The results of an execution, read from the database alone. */
  @GET
  @Path("/executions/{eid}")
  def getResults(@PathParam("eid") eid: Integer, @Auth user: SessionUser): List[PortResult] = {
    requireReadable(eid, user)
    storedResults(eid)
      .map(result =>
        PortResult(
          result.port.opId.logicalOpId.id,
          result.port.portId.id,
          result.outputMode.map(_.getLiteral),
          result.rowCount
        )
      )
      .sortBy(result => (result.operatorId, result.portIndex))
  }

  /**
    * One page of an operator's result. `pageIndex` starts from 1. With `wholeMedia`, a page of one
    * row, as Row Details reads, keeps its image, audio and video data URLs whole.
    */
  @GET
  @Path("/executions/{eid}/operators/{operatorId}/pages")
  def getPage(
      @PathParam("eid") eid: Integer,
      @PathParam("operatorId") operatorId: String,
      @QueryParam("port") @DefaultValue("0") port: Int,
      @QueryParam("pageIndex") @DefaultValue("1") pageIndex: Int,
      @QueryParam("pageSize") @DefaultValue("10") pageSize: Int,
      @QueryParam("columnOffset") @DefaultValue("0") columnOffset: Int,
      @QueryParam("columnLimit") @DefaultValue("2147483647") columnLimit: Int,
      @QueryParam("columnSearch") @DefaultValue("") columnSearch: String,
      @QueryParam("wholeMedia") @DefaultValue("false") wholeMedia: Boolean,
      @Auth user: SessionUser
  ): ResultPage = {
    requireReadable(eid, user)
    if (
      pageIndex < 1 || pageSize < 1 || pageSize > MaxPageSize || columnOffset < 0 ||
      columnLimit < 0 || pageIndex.toLong * pageSize > Int.MaxValue
    ) {
      throw new BadRequestException("the page or column range is out of bounds")
    }
    // Media kept whole is held in memory until the page is sent, so it is one row's at most.
    if (wholeMedia && pageSize != 1) {
      throw new BadRequestException("only a page of one row can keep its media whole")
    }

    val result = storedResult(eid, operatorId, port)
    val (document, schema) = openResult(result.uri, operatorId)
    val columns = schema.getAttributeNames
      .filter(_.toLowerCase(Locale.ROOT).contains(columnSearch.toLowerCase(Locale.ROOT)))
      .drop(columnOffset)
      .take(columnLimit)
    val from = pageSize * (pageIndex - 1)
    // A visualization is HTML in a single cell, so it is sent whole, as the computing unit's result
    // push sends it. A result with no recorded output mode is not treated as a visualization.
    val visualization = result.outputMode.contains(OutputModeEnum.SINGLE_SNAPSHOT)
    // Convert one row at a time, so building a page keeps at most one decoded row in memory. The
    // JSON keeps only a preview of each long value, except in a visualization, and for a media
    // data URL when the page's one row is asked for with its media whole.
    val table = document
      .getRange(from, from + pageSize, Some(columns))
      .map(row =>
        TupleUtils
          .convertTuplesToJson(List(row), visualization, keepMediaDataUrls = wholeMedia)
          .head
      )
      .toList
    ResultPage(
      table,
      columns.map(schema.getAttribute),
      document.getCount
    )
  }

  /** Per-column statistics of an operator's result, from the table's manifests. */
  @GET
  @Path("/executions/{eid}/operators/{operatorId}/statistics")
  def getStatistics(
      @PathParam("eid") eid: Integer,
      @PathParam("operatorId") operatorId: String,
      @QueryParam("port") @DefaultValue("0") port: Int,
      @Auth user: SessionUser
  ): Map[String, Map[String, Any]] = {
    requireReadable(eid, user)
    openResult(storedResult(eid, operatorId, port).uri, operatorId)._1.getTableStatistics
  }

  /**
    * The caller may read an execution they started, or one that ran on a computing unit they can
    * use: the boundary these rows sit behind today, when they are read through that unit. Access
    * to the workflow is not enough, whether it is public or granted, since a run reads datasets
    * with the access of the user who started it, and anyone who can write a workflow can grant
    * reading it. An execution that does not exist gets the same refusal, so ids cannot be probed.
    */
  private def requireReadable(eid: Integer, user: SessionUser): Unit = {
    val execution = context
      .select(WORKFLOW_EXECUTIONS.UID, WORKFLOW_EXECUTIONS.CUID)
      .from(WORKFLOW_EXECUTIONS)
      .where(WORKFLOW_EXECUTIONS.EID.eq(eid))
      .fetchOne()
    val readable = execution != null && (
      execution.value1() == user.getUid ||
        Option(execution.value2()).exists(cuid =>
          ComputingUnitAccess.getComputingUnitAccess(cuid, user.getUid) != PrivilegeEnum.NONE
        )
    )
    if (!readable) {
      throw new ForbiddenException(s"you cannot read the results of execution $eid")
    }
  }

  /**
    * The results an execution stored, one for each external output port that has a table. All
    * three endpoints read them here, so they agree on which row belongs to which port.
    */
  private def storedResults(eid: Integer): List[StoredResult] =
    context
      .select(
        OPERATOR_PORT_EXECUTIONS.GLOBAL_PORT_ID,
        OPERATOR_PORT_EXECUTIONS.RESULT_URI,
        OPERATOR_PORT_EXECUTIONS.OUTPUT_MODE,
        OPERATOR_PORT_EXECUTIONS.RESULT_COUNT
      )
      .from(OPERATOR_PORT_EXECUTIONS)
      .where(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid))
      .and(OPERATOR_PORT_EXECUTIONS.RESULT_URI.ne(""))
      .fetch()
      .asScala
      .toList
      .map(row =>
        StoredResult(
          GlobalPortIdentitySerde.deserializeFromString(row.value1()),
          URI.create(row.value2()),
          Option(row.value3()),
          Option(row.value4()).map(_.longValue)
        )
      )
      .filterNot(_.port.portId.internal)

  private def storedResult(eid: Integer, operatorId: String, port: Int): StoredResult =
    storedResults(eid)
      .find(result =>
        result.port.opId.logicalOpId.id == operatorId && result.port.portId.id == port
      )
      .getOrElse(throw new NotFoundException(s"no result for operator $operatorId, port $port"))

  private def openResult(uri: URI, operatorId: String): (VirtualDocument[Tuple], Schema) =
    try {
      WarehouseReadGuard.assertReadable(uri)
      val document = DocumentFactory.openDocument(uri)
      (document._1.asInstanceOf[VirtualDocument[Tuple]], document._2.get)
    } catch {
      case e: WarehouseUnavailableException => throw new ServiceUnavailableException(e.getMessage)
      case _: DocumentNotFoundException =>
        throw new NotFoundException(s"the result of operator $operatorId is no longer stored")
    }
}
