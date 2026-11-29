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

package org.apache.texera.amber.operator.udf.python

import com.fasterxml.jackson.annotation.{JsonProperty, JsonPropertyDescription}
import com.google.common.base.Preconditions
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaTitle
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.tuple.{Attribute, Schema}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow._
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}

class DualInputPortsPythonUDFOpDescV2 extends LogicalOp with PythonUdfUiParameterSupport {
  @JsonProperty(
    required = true,
    defaultValue =
      "# Keep exactly ONE class below: uncomment it and delete the others.\n" +
        "# Its method must match its base class:\n" +
        "#   UDFOperatorV2 -> process_tuple, UDFBatchOperator -> process_batch,\n" +
        "#   UDFTableOperator -> process_table\n" +
        "# Always `yield` results (never `return` a value). Put setup code in open();\n" +
        "# if you override __init__, call super().__init__() first.\n" +
        "# \n" +
        "# Port 0 (model) is read completely before port 1 (tuples) starts.\n" +
        "# Use the `port` argument to tell them apart, e.g. `if port == 0:`.\n" +
        "# \n" +
        "# Define UiParameter inside open() of ProcessTupleOperator, ProcessBatchOperator, or ProcessTableOperator.\n" +
        "# Example: self.count = self.UiParameter(\"count\", AttributeType.INT).value\n" +
        "# Add value=Resource.MODEL to pick a model version (the value is its mount directory), value=Resource.DATASET or\n" +
        "# Resource.DATASET_FILE to pick a dataset version or a file in one (the value is its path), or choices=[...] for a dropdown.\n" +
        "# See the Python UDF operator documentation for supported types and behavior.\n" +
        "\n" +
        "from pytexera import *\n" +
        "\n" +
        "# class ProcessTupleOperator(UDFOperatorV2):\n" +
        "#     \n" +
        "#     @overrides\n" +
        "#     def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:\n" +
        "#         yield tuple_\n" +
        "# \n" +
        "# class ProcessBatchOperator(UDFBatchOperator):\n" +
        "#     BATCH_SIZE = 10 # must be a positive integer\n" +
        "# \n" +
        "#     @overrides\n" +
        "#     def process_batch(self, batch: Batch, port: int) -> Iterator[Optional[BatchLike]]:\n" +
        "#         yield batch\n" +
        "# \n" +
        "# class ProcessTableOperator(UDFTableOperator):\n" +
        "# \n" +
        "#     @overrides\n" +
        "#     def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:\n" +
        "#         yield table\n"
  )
  @JsonSchemaTitle("Python script")
  @JsonPropertyDescription("Input your code here")
  var code: String = ""

  @JsonProperty(required = true, defaultValue = "1")
  @JsonSchemaTitle("Worker count")
  @JsonPropertyDescription("Specify how many parallel workers to launch")
  var workers: Int = Int.box(1)

  @JsonProperty(required = true, defaultValue = "true")
  @JsonSchemaTitle("Retain input columns")
  @JsonPropertyDescription("Keep the original input columns?")
  var retainInputColumns: Boolean = Boolean.box(false)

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

  @JsonProperty
  @JsonSchemaTitle("Extra output column(s)")
  @JsonPropertyDescription(
    "Name of the newly added output columns that the UDF will produce, if any"
  )
  var outputColumns: List[Attribute] = List()

  override def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp = {
    Preconditions.checkArgument(workers >= 1, "Need at least 1 worker.", Array())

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

    val physicalOp = if (workers > 1) {
      PhysicalOp
        .oneToOnePhysicalOp(
          workflowId,
          executionId,
          operatorIdentifier,
          OpExecWithCode(codeWithParameters, "python")
        )
        .withParallelizable(true)
        .withSuggestedWorkerNum(workers)
    } else {
      PhysicalOp
        .manyToOnePhysicalOp(
          workflowId,
          executionId,
          operatorIdentifier,
          OpExecWithCode(codeWithParameters, "python")
        )
        .withParallelizable(false)
    }
    physicalOp
      .withDerivePartition(_ => UnknownPartition())
      .withInputPorts(operatorInfo.inputPorts)
      .withOutputPorts(operatorInfo.outputPorts)
      .withPropagateSchema(
        SchemaPropagationFunc(inputSchemas => {
          Preconditions.checkArgument(inputSchemas.size == 2)

          val inputSchema = inputSchemas(operatorInfo.inputPorts(1).id)
          var outputSchema = if (retainInputColumns) inputSchema else Schema()

          // For any pythonUDFType, add custom output columns (attributes).
          if (outputColumns != null) {
            if (retainInputColumns) {
              // Check if columns are duplicated
              for (column <- outputColumns) {
                if (inputSchema.containsAttribute(column.getName))
                  throw new RuntimeException(s"Column name ${column.getName} already exists!")
              }
            }
            // Add custom output columns
            outputSchema = outputSchema.add(outputColumns)
          }

          Map(operatorInfo.outputPorts.head.id -> outputSchema)
        })
      )
      .withPveName(pveName)
      .withExecutionTimeBinding(executionBinding(code))
  }

  override def operatorInfo: OperatorInfo =
    OperatorInfo(
      "2-in Python UDF",
      "User-defined function operator in Python script",
      OperatorGroupConstants.PYTHON_GROUP,
      inputPorts = List(
        InputPort(PortIdentity(), displayName = "model"),
        InputPort(
          PortIdentity(1),
          displayName = "tuples",
          dependencies = List(PortIdentity(0))
        )
      ),
      outputPorts = List(OutputPort())
    )

}
