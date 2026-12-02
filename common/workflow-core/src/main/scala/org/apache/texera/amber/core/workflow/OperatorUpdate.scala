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

package org.apache.texera.amber.core.workflow

import org.apache.texera.amber.core.executor.OpExecInitInfo
import org.apache.texera.amber.core.storedplan.StoredOperatorUpdate
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, PhysicalOpIdentity}

/**
  * What an operator of a paused execution executes once the execution goes on.
  *
  * It travels as text in the format of the plan ([[PhysicalPlanCodec]]). As a plan, it can hold a
  * password, so it must not be logged.
  *
  * @param opId             an operator of the execution's plan
  * @param repositoryMounts the datasets and models that the new code reads; None for none
  */
final case class OperatorUpdate(
    executionId: ExecutionIdentity,
    opId: PhysicalOpIdentity,
    opExecInitInfo: OpExecInitInfo,
    repositoryMounts: Option[RepositoryMounts]
) {

  /** The operator of the plan, with its new executor. */
  def applyTo(op: PhysicalOp): PhysicalOp =
    op.copy(opExecInitInfo = opExecInitInfo, repositoryMounts = repositoryMounts)

  def toJson: String =
    PhysicalPlanCodec.write(
      OperatorUpdate.Name,
      StoredOperatorUpdate(
        formatVersion = PhysicalPlanCodec.FormatVersion,
        executionId = Some(executionId),
        opId = Some(opId),
        opExecInitInfo = opExecInitInfo,
        repositoryMounts = repositoryMounts.toSeq.flatMap(_.locators).sorted
      )
    )
}

object OperatorUpdate {
  // as errors call it
  private val Name = "change of an operator"

  /** @throws IllegalArgumentException if the text is not one that this version reads, with why */
  def fromJson(json: String): OperatorUpdate = {
    val stored = PhysicalPlanCodec.read[StoredOperatorUpdate](Name, json)
    def needed[A](part: Option[A], what: String): A =
      part.getOrElse(throw new IllegalArgumentException(s"The $Name has no $what."))
    OperatorUpdate(
      executionId = needed(stored.executionId, "id of its execution"),
      opId = needed(stored.opId, "id of the operator"),
      opExecInitInfo = needed(stored.opExecInitInfo.asNonEmpty, "executor"),
      repositoryMounts = Option.when(stored.repositoryMounts.nonEmpty)(
        RepositoryMounts(stored.repositoryMounts.toSet)
      )
    )
  }
}
