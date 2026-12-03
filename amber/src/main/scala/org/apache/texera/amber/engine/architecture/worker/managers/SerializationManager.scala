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

package org.apache.texera.amber.engine.architecture.worker.managers

import org.apache.texera.amber.core.executor._
import org.apache.texera.amber.core.tuple.TupleLike
import org.apache.texera.amber.core.virtualidentity.ActorVirtualIdentity
import org.apache.texera.amber.core.workflow.PortIdentity
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.InitializeExecutorRequest
import org.apache.texera.amber.engine.common.{AmberLogging, CheckpointState, CheckpointSupport}
import org.apache.texera.amber.util.VirtualIdentityUtils

class SerializationManager(val actorId: ActorVirtualIdentity) extends AmberLogging {

  @transient private var serializationCall: () => Unit = _
  private var execInitMsg: InitializeExecutorRequest = _

  def setOpInitialization(msg: InitializeExecutorRequest): Unit = {
    execInitMsg = msg
  }

  def restoreExecutorState(
      chkpt: CheckpointState,
      inputs: ExecutorInputs = ExecutorInputs.none
  ): (OperatorExecutor, Iterator[(TupleLike, Option[PortIdentity])]) = {
    val workerIdx = VirtualIdentityUtils
      .getWorkerIndex(actorId)
      .getOrElse(
        throw new IllegalStateException(
          s"Expected worker actor id when restoring executor state, got: ${actorId.name}"
        )
      )
    val workerCount = execInitMsg.totalWorkerCount
    val executor = execInitMsg.opExecInitInfo match {
      case OpExecWithClassName(className, descString) =>
        ExecFactory.newExecFromJavaClassName(className, descString, workerIdx, workerCount, inputs)
      case OpExecWithCode(code, language) => ExecFactory.newExecFromJavaCode(code)
      case _                              => throw new UnsupportedOperationException("Unsupported OpExec type")
    }

    val iter = executor match {
      case support: CheckpointSupport =>
        support.deserializeState(chkpt)
      case _ => Iterator.empty
    }
    (executor, iter)
  }

  def registerSerialization(call: () => Unit): Unit = {
    serializationCall = call
  }

  def applySerialization(): Unit = {
    if (serializationCall != null) {
      serializationCall()
      serializationCall = null
    }
  }

}
