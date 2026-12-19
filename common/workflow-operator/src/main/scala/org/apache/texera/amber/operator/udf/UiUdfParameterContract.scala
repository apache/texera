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

package org.apache.texera.amber.operator.udf

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import org.apache.texera.amber.core.tuple.AttributeType
import org.apache.texera.amber.util.JSONUtils.objectMapper

import scala.util.Using

/** Language-neutral metadata contract. Native value conversion belongs to each runtime. */
object UiUdfParameterContract {
  @JsonIgnoreProperties(Array("_license"))
  private case class Manifest(
      types: Map[AttributeType, List[String]],
      javaTypes: Map[AttributeType, List[String]],
      resources: Map[String, String]
  )

  private val manifest = Using.resource(
    getClass.getResourceAsStream("/udf/ui-parameter-types.json")
  )(stream => objectMapper.readValue(stream, classOf[Manifest]))
  val types: Map[AttributeType, List[String]] = manifest.types
  val typesByToken: Map[String, AttributeType] =
    types.flatMap { case (attributeType, aliases) => aliases.map(_ -> attributeType) }
  val javaTypes: Map[AttributeType, List[String]] = manifest.javaTypes
  val resourceInputTypes: Map[String, String] = manifest.resources

  // Every kind a parameter can name; also what a UDF mounts unless its language narrows that.
  private[udf] lazy val resourceInputTypeNames: Set[String] = resourceInputTypes.values.toSet

  // pytexera reads a dataset_file through the dataset API; R and Java have no such reader and
  // mount what they name, and a mount takes a version path only.
  private val pythonOnlyInputTypes: Set[String] = Set(resourceInputTypes("DATASET_FILE"))

  private[udf] def isResourceInputType(inputType: String): Boolean =
    resourceInputTypeNames.contains(inputType)

  /**
    * The kinds a UDF of `language` may name, by manifest token. `language` is the family token
    * ("python", "r" or "java") the frontend and the contract fixture use, not a runtime variant.
    */
  def resourceInputTypesFor(language: String): Map[String, String] =
    if (language == "python") resourceInputTypes
    else resourceInputTypes.filterNot { case (_, kind) => pythonOnlyInputTypes(kind) }

  def validate(uiParameters: List[UiUDFParameter], language: String): Unit = {
    val names = Option(uiParameters).getOrElse(Nil).map { parameter =>
      val attribute = Option(parameter)
        .flatMap(p => Option(p.attribute))
        .getOrElse(throw new RuntimeException("UiParameter attribute is required."))
      if (attribute.getName.trim.isEmpty)
        throw new RuntimeException("UiParameter name is required.")
      if (!types.contains(attribute.getType))
        throw new RuntimeException(
          s"UiParameter type '${attribute.getType.name()}' is not supported. " +
            "Use string, integer, long, double, boolean, or timestamp instead."
        )
      if (
        attribute.getType != AttributeType.STRING && Option(parameter.value).forall(_.trim.isEmpty)
      )
        throw new RuntimeException(
          s"UiParameter '${attribute.getName}' requires a value for type '${attribute.getType.name()}'."
        )
      if (parameter.value == null)
        throw new RuntimeException(s"UiParameter '${attribute.getName}' value must be a string.")
      val resource = Option(parameter.inputType).getOrElse("")
      if (resource.nonEmpty && !isResourceInputType(resource))
        throw new RuntimeException(s"Unknown UiParameter resource '$resource'.")
      if (resource.nonEmpty && !resourceInputTypesFor(language).values.exists(_ == resource))
        throw new RuntimeException(
          s"UiParameter '${attribute.getName}' names a $resource, which only a Python UDF can take."
        )
      if (resource.nonEmpty && attribute.getType != AttributeType.STRING)
        throw new RuntimeException("Resource UiParameters must have type STRING.")
      attribute.getName
    }
    names
      .groupBy(identity)
      .collectFirst { case (name, copies) if copies.size > 1 => name }
      .foreach { name =>
        throw new RuntimeException(s"UiParameter name '$name' is declared more than once.")
      }
  }
}
