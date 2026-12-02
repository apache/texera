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

import org.apache.texera.auth.util.{ComputingUnitAccess, WorkflowAccess}
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.daos.WorkflowComputingUnitDao
import org.apache.texera.dao.jooq.generated.tables.pojos.WorkflowComputingUnit

import javax.ws.rs.core.Response.Status
import javax.ws.rs.{ForbiddenException, WebApplicationException}

/** Who may execute a workflow on a computing unit: who may read the workflow, and write to the unit. */
object ExecutionAccess {

  /**
    * @return the computing unit, which is not terminated
    * @throws WebApplicationException 403 if the user may not execute the workflow on the unit, and 409
    *                                 if the unit is terminated
    */
  def requireAccess(
      workflowId: Integer,
      computingUnitId: Integer,
      uid: Integer
  ): WorkflowComputingUnit = {
    if (!WorkflowAccess.hasReadAccess(workflowId, uid)) {
      throw new ForbiddenException(s"You have no access to workflow $workflowId.")
    }
    if (ComputingUnitAccess.getComputingUnitAccess(computingUnitId, uid) != PrivilegeEnum.WRITE) {
      throw new ForbiddenException(s"You have no write access to computing unit $computingUnitId.")
    }
    val unit = new WorkflowComputingUnitDao(
      SqlServer.getInstance().createDSLContext().configuration()
    ).fetchOneByCuid(computingUnitId)
    if (unit.getTerminateTime != null) {
      throw new WebApplicationException(
        s"Computing unit $computingUnitId is terminated.",
        Status.CONFLICT
      )
    }
    unit
  }
}
