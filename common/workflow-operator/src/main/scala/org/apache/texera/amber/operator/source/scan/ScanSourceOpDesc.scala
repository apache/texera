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

package org.apache.texera.amber.operator.source.scan

import com.fasterxml.jackson.annotation.{JsonIgnore, JsonProperty, JsonPropertyDescription}
import com.fasterxml.jackson.databind.annotation.JsonDeserialize
import com.kjetland.jackson.jsonSchema.annotations.{JsonSchemaInject, JsonSchemaTitle}
import org.apache.texera.amber.core.executor.{InputFile, OperatorInputs}
import org.apache.texera.amber.core.storage.FileResolver
import org.apache.texera.amber.core.tuple.Schema
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{OutputPort, PhysicalOp}
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.apache.texera.amber.operator.source.SourceOperatorDescriptor
import org.apache.commons.lang3.builder.EqualsBuilder

import java.net.URI

abstract class ScanSourceOpDesc extends SourceOperatorDescriptor {

  /** in the case we do not want to read the entire large file, but only
    * the first a few lines of it to do the type inference.
    */
  @JsonIgnore
  var INFER_READ_LIMIT: Int = 100

  @JsonProperty(required = true)
  @JsonSchemaTitle("File")
  @JsonDeserialize(contentAs = classOf[java.lang.String])
  var fileName: Option[String] = None

  @JsonProperty(defaultValue = "UTF_8", required = true)
  @JsonSchemaTitle("File Encoding")
  @JsonPropertyDescription("decoding charset to use on input")
  var fileEncoding: FileDecodingMethod = FileDecodingMethod.UTF_8

  @JsonIgnore
  var fileTypeName: Option[String] = None

  // Neither field means anything below zero, and a negative one is not read the
  // same way twice: the executors take the window with `drop` and `take`, where
  // a negative drop keeps every row and a negative take keeps none, while the
  // scripts that take it with `iloc` count from the end instead.
  @JsonProperty()
  @JsonSchemaTitle("Limit")
  @JsonPropertyDescription("max output count")
  @JsonDeserialize(contentAs = classOf[Int])
  @JsonSchemaInject(json = """{"minimum": 0}""")
  var limit: Option[Int] = None

  @JsonProperty()
  @JsonSchemaTitle("Offset")
  @JsonPropertyDescription("starting point of output")
  @JsonDeserialize(contentAs = classOf[Int])
  @JsonSchemaInject(json = """{"minimum": 0}""")
  var offset: Option[Int] = None

  // The bound above only reaches the property editor. A plan posted to the API, or
  // an imported workflow file, is deserialized without it, so every reader takes
  // the window through these two: a negative that arrived that way then means the
  // same empty or whole window on all of them.
  @JsonIgnore
  def windowOffset: Int = offset.getOrElse(0).max(0)

  @JsonIgnore
  def windowLimit: Option[Int] = limit.map(_.max(0))

  /** Rows actually used for type inference: INFER_READ_LIMIT, capped by `windowLimit`
    * when smaller.
    *
    * A window of no rows is still a window on this file, and the file's columns do
    * not depend on how many of its rows were asked for, so a Limit of 0 samples as
    * if no limit were set. Capping by it left nothing to infer from, and the
    * operator declared a schema of no columns at all.
    */
  @JsonIgnore
  def inferSampleSize: Int =
    windowLimit.filter(_ > 0).getOrElse(INFER_READ_LIMIT).min(INFER_READ_LIMIT)

  override def sourceSchema(): Schema = null

  override def operatorInfo: OperatorInfo = {
    val typeName = fileTypeName.getOrElse("Unknown")
    val displayName = if (typeName.isEmpty) "File Scan" else s"$typeName File Scan"
    val description =
      if (typeName.isEmpty) "Scan data from a file"
      else if ("AEIOUaeiou".contains(typeName.charAt(0))) s"Scan data from an $typeName file"
      else s"Scan data from a $typeName file"
    OperatorInfo(
      userFriendlyName = displayName,
      operatorDescription = description,
      OperatorGroupConstants.INPUT_GROUP,
      inputPorts = List.empty,
      outputPorts = List(OutputPort())
    )
  }

  /** The physical op of the scan, which names the file that its executor reads once it is known. */
  override protected def sourcePhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity,
      execClassName: String,
      parallelizable: Boolean,
      outputSchema: () => Schema
  ): PhysicalOp =
    super
      .sourcePhysicalOp(workflowId, executionId, execClassName, parallelizable, outputSchema)
      .withInputs(
        OperatorInputs(files = fileName.filter(_ => fileResolved()).map(InputFile(_)).toSeq)
      )

  def setResolvedFileName(uri: URI): Unit = {
    fileName = Some(uri.toASCIIString)
  }

  override def equals(that: Any): Boolean =
    EqualsBuilder.reflectionEquals(this, that, "context", "fileHandle")

  def fileResolved(): Boolean = fileName.isDefined && FileResolver.isFileResolved(fileName.get)
}
