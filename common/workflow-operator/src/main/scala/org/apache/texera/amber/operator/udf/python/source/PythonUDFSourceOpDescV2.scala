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

package org.apache.texera.amber.operator.udf.python.source

import com.fasterxml.jackson.annotation.{JsonProperty, JsonPropertyDescription}
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaTitle
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.tuple.{Attribute, Schema}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{OutputPort, PhysicalOp, SchemaPropagationFunc}
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.apache.texera.amber.operator.source.SourceOperatorDescriptor
import org.apache.texera.amber.operator.udf.python.PythonUdfUiParameterSupport

class PythonUDFSourceOpDescV2 extends SourceOperatorDescriptor with PythonUdfUiParameterSupport {

  @JsonProperty(
    required = true,
    defaultValue = "# Uncomment the class below. Its method must match its base class:\n" +
      "#   UDFSourceOperator -> produce\n" +
      "# Always `yield` results (never `return` a value). Put setup code in open();\n" +
      "# if you override __init__, call super().__init__() first.\n" +
      "# Keep exactly ONE class in this script.\n" +
      "# \n" +
      "# Define UiParameter inside GenerateOperator.open().\n" +
      "# Example: self.count = self.UiParameter(\"count\", AttributeType.INT).value\n" +
      "# Add value=Resource.MODEL to pick a model version (the value is its mount directory), value=Resource.DATASET or\n" +
      "# Resource.DATASET_FILE to pick a dataset version or a file in one (the value is its path), or choices=[...] for a dropdown.\n" +
      "# See the Python UDF operator documentation for supported types and behavior.\n" +
      "\n" +
      "from pytexera import *\n" +
      "\n" +
      "# class GenerateOperator(UDFSourceOperator):\n" +
      "# \n" +
      "#     @overrides\n" +
      "#     def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:\n" +
      "#         yield\n"
  )
  @JsonSchemaTitle("Python script")
  @JsonPropertyDescription("Input your code here")
  var code: String = _

  @JsonProperty(required = true, defaultValue = "1")
  @JsonSchemaTitle("Worker count")
  @JsonPropertyDescription("Specify how many parallel workers to launch")
  var workers: Int = 1

  @JsonProperty(required = true, defaultValue = "true")
  @JsonSchemaTitle("Default Python Environment")
  @JsonPropertyDescription("Use Default Python Environment")
  var defaultEnv: Boolean = Boolean.box(true)

  @JsonProperty()
  @JsonSchemaTitle("Virtual Environment")
  @JsonPropertyDescription(
    "Python Environment you would like this UDF to be executed within"
  )
  var envName: String = ""

  @JsonProperty()
  @JsonSchemaTitle("Columns")
  @JsonPropertyDescription("The columns of the source")
  var columns: List[Attribute] = List.empty

  override def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp = {
    require(workers >= 1, "Need at least 1 worker.")

    val pveName =
      if (defaultEnv) ""
      else {
        val trimmed = envName.trim
        if (trimmed.isEmpty)
          throw new RuntimeException(
            "Virtual Environment name is required when not using the default Python environment."
          )
        trimmed
      }
    val codeWithParameters = injectUiParameters(code)

    val physicalOp = PhysicalOp
      .sourcePhysicalOp(
        workflowId,
        executionId,
        operatorIdentifier,
        OpExecWithCode(codeWithParameters, "python")
      )
      .withInputPorts(operatorInfo.inputPorts)
      .withOutputPorts(operatorInfo.outputPorts)
      .withIsOneToManyOp(true)
      .withPropagateSchema(
        SchemaPropagationFunc(_ => Map(operatorInfo.outputPorts.head.id -> sourceSchema()))
      )
      .withLocationPreference(Option.empty)
      .withPveName(pveName)
      .withExecutionTimeBinding(executionBinding(code))

    if (workers > 1) {
      physicalOp
        .withParallelizable(true)
        .withSuggestedWorkerNum(workers)
    } else {
      physicalOp.withParallelizable(false)
    }
  }

  override def operatorInfo: OperatorInfo = {
    OperatorInfo(
      "1-out Python UDF",
      "User-defined function operator in Python script",
      OperatorGroupConstants.PYTHON_GROUP,
      List.empty, // No input ports for a source operator
      List(OutputPort()),
      supportReconfiguration = true
    )
  }

  override def sourceSchema(): Schema = {
    if (columns != null && columns.nonEmpty) {
      Schema().add(columns)
    } else {
      Schema()
    }
  }
}
