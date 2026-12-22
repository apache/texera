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

package org.apache.texera.amber.operator.huggingFace

import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaInject
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.operator.{
  EncodedGeneratedCodeAssertionChecks,
  OperatorDescSpec,
  PythonOperatorDescriptor
}

/** The base of the specs of the four pretrained-model Hugging Face operators (Iris
  * Logistic Regression, Sentiment Analysis, Spam Detection and Text Summarization),
  * with the checks they share. Generated code is checked in its encoded form.
  */
private[huggingFace] abstract class PretrainedOpDescSpecSupport
    extends OperatorDescSpec
    with EncodedGeneratedCodeAssertionChecks {

  /** The input table the checks give the operator. */
  protected def inputTable: Schema = Schema().add("text", AttributeType.STRING)

  /** The message `getOutputSchemas` raises for `d` on the input table `in`. */
  protected def schemaError(d: PythonOperatorDescriptor, in: Schema = inputTable): String =
    intercept[RuntimeException] {
      d.getOutputSchemas(Map(d.operatorInfo.inputPorts.head.id -> in))
    }.getMessage

  /** Fails unless propagating [[inputTable]] leaves `message` as the error on the
    * output port.
    */
  protected def assertPropagatedError(d: PythonOperatorDescriptor, message: String): Unit = {
    val physical = d
      .getPhysicalOp(workflowId, executionId)
      .propagateSchema(Some(d.operatorInfo.inputPorts.head.id -> inputTable))
    val port = physical.outputPorts(d.operatorInfo.outputPorts.head.id)._3
    port.left.map(_.getMessage) shouldBe Left(message)
  }

  /** Fails unless `d` runs as Python code on the ports it declares. */
  protected def assertPythonExecutor(d: PythonOperatorDescriptor): Unit = {
    val physical = d.getPhysicalOp(workflowId, executionId)
    physical.opExecInitInfo match {
      case OpExecWithCode(_, language) => language shouldBe "python"
      case other                       => fail(s"expected OpExecWithCode, got $other")
    }
    assertDeclaredPorts(d, physical)
  }

  /** Fails unless `code` imports pandas and, before `before`, has a line that asks
    * `pd.isna` about `variable` and strips it.
    */
  protected def assertTextGuard(code: String, variable: String, before: String): Unit = {
    val marker = s"pd.isna($variable)"
    val guard = code.linesIterator
      .find(_.contains(marker))
      .getOrElse(fail(s"the code no longer guards an empty text cell with $marker"))
    guard should include("strip()")
    code should include("import pandas as pd")
    code.indexOf(marker) should be < code.indexOf(before)
  }

  /** Fails unless `operator` carries a `@JsonSchemaInject` whose JSON contains
    * `attributeTypeRules` and every one of `tokens`.
    */
  protected def assertAttributeRules(operator: Class[_], tokens: String*): Unit = {
    val annotation = operator.getAnnotation(classOf[JsonSchemaInject])
    annotation should not be null
    val payload = annotation.json
    payload should include("attributeTypeRules")
    tokens.foreach(token => payload should include(token))
  }
}
