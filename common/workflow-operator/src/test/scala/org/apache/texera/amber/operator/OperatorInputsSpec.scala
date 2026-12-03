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

package org.apache.texera.amber.operator

import com.fasterxml.jackson.annotation.JsonSubTypes
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.operator.source.scan.file.FileScanOpDesc
import org.apache.texera.amber.operator.udf.python.source.PythonUDFSourceOpDescV2
import org.apache.texera.amber.operator.udf.python.{
  DualInputPortsPythonUDFOpDescV2,
  PythonUDFOpDescV2
}
import org.scalatest.flatspec.AnyFlatSpec

/** What the operators say in a plan about what they read from outside the execution. */
class OperatorInputsSpec extends AnyFlatSpec {

  private val context = new WorkflowContext()

  private def asksForLinks(operatorType: Class[_]): Boolean =
    operatorType
      .getDeclaredConstructor()
      .newInstance()
      .asInstanceOf[LogicalOp]
      .getPhysicalPlan(context.workflowId, context.executionId)
      .operators
      .exists(_.inputs.linksByName.isDefined)

  // Each of them gets a token of the user who executes, so no other operator may ask.
  "Only operators that learn the names of their files late" should "ask for links by name" in {
    val operatorTypes = classOf[LogicalOp].getAnnotation(classOf[JsonSubTypes]).value.map(_.value)

    assert(
      operatorTypes.filterNot(_ == classOf[dummy.DummyOpDesc]).filter(asksForLinks).toSet == Set(
        classOf[FileScanOpDesc],
        classOf[PythonUDFOpDescV2],
        classOf[DualInputPortsPythonUDFOpDescV2],
        classOf[PythonUDFSourceOpDescV2]
      )
    )
  }
}
