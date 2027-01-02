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

package org.apache.texera.amber.operator.loop

import com.fasterxml.jackson.annotation.JsonIgnore
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{InputPort, OutputPort, PhysicalOp}
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}

/**
  * Shared base for the Loop Start / Loop End operator descriptors. Both are
  * single-worker, non-parallelizable CONTROL operators that code-gen a Python
  * class from user expressions. They run in either execution mode: the
  * scheduler materializes the link into Loop Start and Loop End's output (see
  * PhysicalPlan.getBlockingAndDependeeLinks), and may pipeline the body.
  * Subclasses supply the operator name/description, the generated Python body,
  * and -- for Loop End -- whether output storage is reused across region
  * re-executions and whether the output port is blocking.
  */
abstract class LoopOpDesc extends LogicalOp {

  /**
    * Generated ``ProcessLoop*Operator`` Python class wiring the user expressions.
    *
    * The user-supplied expressions are interpolated via the `pyb` builder, which
    * base64-encodes each EncodableString and renders it as a
    * `self.decode_python_template('<b64>')` expression. So an arbitrary user
    * string -- including quotes, newlines, or backslashes -- can never break the
    * surrounding Python syntax, because the text is no longer pasted in raw.
    */
  def generatePythonCode(): String

  protected def operatorName: String

  protected def operatorDescription: String

  /**
    * Loop End accumulates output across its iterations and so reuses its output
    * storage on region re-execution; Loop Start does not.
    */
  protected def reuseStorage: Boolean = false

  /**
    * Loop End's output is complete only when its loop finishes, so its output
    * port is blocking: the link out of it is always materialized, and its
    * consumers run after the loop. Loop Start's output may pipeline into the body.
    */
  protected def outputBlocking: Boolean = false

  /**
    * Marks the Loop Start operator; the scheduler resolves each Loop Start's
    * loop-back state write address from this flag (see PhysicalOp.isLoopStart).
    * JsonIgnore: Jackson's is-getter convention would otherwise serialize this
    * as a "loopStart" JSON property, which then fails deserialization as an
    * unrecognized field (it is engine wiring, not a user-facing property).
    */
  @JsonIgnore
  protected def isLoopStart: Boolean = false

  /**
    * Whether this operator's input port takes exactly one inbound link.
    *
    * Only Loop Start does: the scheduler resolves its loop bookkeeping URIs
    * from that port's single reader. Loop End accepts fan-in -- a loop body
    * may branch and converge on it -- and the runtime consumes the loop state
    * once per iteration no matter how many branches replay it (see
    * MainLoop._process_state_frame).
    */
  protected def disallowMultiInputLinks: Boolean = false

  override def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp =
    PhysicalOp
      .oneToOnePhysicalOp(
        workflowId,
        executionId,
        operatorIdentifier,
        OpExecWithCode(generatePythonCode(), "python")
      )
      .withInputPorts(operatorInfo.inputPorts)
      .withOutputPorts(operatorInfo.outputPorts)
      // WorkerConfig forces workerCount = 1 for non-parallelizable ops, which
      // keeps the loop state and accumulated table on a single worker.
      .withParallelizable(false)
      .copy(isLoopStart = isLoopStart, isLoopEnd = !isLoopStart)

  override def operatorInfo: OperatorInfo =
    OperatorInfo(
      operatorName,
      operatorDescription,
      OperatorGroupConstants.CONTROL_GROUP,
      // Declaring the single-link restriction here is what makes the GUI
      // refuse to draw a second link, instead of the plan being rejected only
      // at StartWorkflow (discussion #6966). It applies to Loop Start alone --
      // see disallowMultiInputLinks.
      inputPorts = List(InputPort(disallowMultiLinks = disallowMultiInputLinks)),
      // Loop End reuses its output storage across region re-executions (it
      // accumulates across the iterations of its own loop), and its output is
      // blocking; both flags are declared on the output port and the region
      // scheduler reads them there.
      outputPorts = List(OutputPort(blocking = outputBlocking, reuseStorage = reuseStorage))
    )
}
