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

package org.apache.texera.web.service.execution

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.storage.{DocumentFactory, WarehouseReadGuard}
import org.apache.texera.amber.core.tuple.Tuple
import org.apache.texera.amber.core.virtualidentity.WorkflowIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.COMPLETED
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{WORKFLOW_EXECUTIONS, WORKFLOW_VERSION}

import java.net.URI
import scala.util.control.NonFatal

/** Finds out for the scheduler how long the operators of a workflow took before. */
object CostHints extends LazyLogging {

  /**
    * How many seconds each logical operator took in the last successful execution of a workflow, by
    * its id: the time it spent on data and on control messages, as the statistics of that execution
    * have it. Empty when there was no such execution, or when its statistics cannot be read: the
    * workflow can be executed without them.
    */
  def load(workflowId: WorkflowIdentity): Map[String, Double] =
    try statisticsOfLastSuccess(workflowId)
      // While per-user warehouses are disabled, nothing in them is read (#6930).
      .filterNot(WarehouseReadGuard.skipWhileDisabled(_))
      .fold(Map.empty[String, Double])(secondsByOperator)
    catch {
      case NonFatal(failure) =>
        logger.warn(
          s"Could not read how long the operators of workflow ${workflowId.id} took before.",
          failure
        )
        Map.empty
    }

  private def statisticsOfLastSuccess(workflowId: WorkflowIdentity): Option[URI] =
    Option(
      SqlServer
        .getInstance()
        .createDSLContext()
        .select(WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI)
        .from(WORKFLOW_EXECUTIONS)
        .join(WORKFLOW_VERSION)
        .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
        .where(WORKFLOW_VERSION.WID.eq(workflowId.id.toInt))
        .and(WORKFLOW_EXECUTIONS.STATUS.eq(Short.box(maptoStatusCode(COMPLETED))))
        .orderBy(WORKFLOW_EXECUTIONS.STARTING_TIME.desc())
        .limit(1)
        .fetchOneInto(classOf[String])
    ).filter(_.nonEmpty).map(new URI(_))

  /** The times in the statistics only grow, so the largest is the total. */
  private def secondsByOperator(statistics: URI): Map[String, Double] =
    DocumentFactory
      .openDocument(statistics)
      ._1
      .asInstanceOf[VirtualDocument[Tuple]]
      .get()
      .foldLeft(Map.empty[String, Double]) { (seconds, row) =>
        val operatorId = row.getField[String]("operatorId")
        val nanos =
          row.getField[Long]("dataProcessingTime") + row.getField[Long]("controlProcessingTime")
        seconds.updated(operatorId, math.max(seconds.getOrElse(operatorId, 0.0), nanos / 1e9))
      }
}
