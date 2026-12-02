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

import com.fasterxml.jackson.annotation.{JsonIgnore, JsonProperty, JsonPropertyDescription}
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaTitle
import org.apache.texera.amber.core.storage.RepositoryVersionResolver
import org.apache.texera.amber.core.workflow.RepositoryMounts

/** Shared serialized UI-parameter property, and the datasets and models that its values name. */
trait UdfUiParameterSupport {
  @JsonProperty
  @JsonSchemaTitle("Parameters")
  @JsonPropertyDescription(
    "Parameters inferred from active UiParameter declarations in the UDF script"
  )
  var uiParameters: List[UiUDFParameter] = List()

  // The locator of the repository behind each version that was looked up, by the version's path.
  @JsonIgnore
  private var locators: Map[String, String] = Map.empty

  protected def injectParameterValues(code: String, parameters: List[UiUDFParameter]): String

  /**
    * Looks up the dataset and model versions that the parameters name, so that the physical
    * operator names the repositories behind them. This is done for the plan of an execution, and
    * not while a workflow is edited, because that compiles on every edit.
    */
  final def lookUpResources(resolver: RepositoryVersionResolver): Unit =
    locators = parameters
      .filter(isResource)
      .map(selectedVersionPath)
      .distinct
      .map { versionPath =>
        val (repositoryName, commitHash) = resolver.resolve(versionPath)
        versionPath -> RepositoryMounts.locator(repositoryName, commitHash)
      }
      .toMap

  /** The repositories behind the versions that were looked up. */
  protected final def repositoryMounts: Option[RepositoryMounts] =
    Option.when(locators.nonEmpty)(RepositoryMounts(locators.values.toSet))

  /**
    * The code with the values of the parameters. A version that was looked up is named by the
    * locator of its repository, which the computing unit replaces by the directory that it mounts
    * the repository at ([[UdfRepositoryDirectories]]).
    */
  protected final def injectUiParameters(code: String): String =
    injectParameterValues(
      code,
      parameters.map {
        case resource if isResource(resource) =>
          locators.get(selectedVersionPath(resource)).fold(resource)(withValue(resource, _))
        case parameter => parameter
      }
    )

  private def parameters: List[UiUDFParameter] = Option(uiParameters).getOrElse(Nil)

  private def withValue(parameter: UiUDFParameter, value: String): UiUDFParameter = {
    val copy = new UiUDFParameter
    copy.attribute = parameter.attribute
    copy.inputType = parameter.inputType
    copy.value = value
    copy
  }

  private def isResource(parameter: UiUDFParameter): Boolean =
    parameter != null &&
      UiUdfParameterContract.isResourceInputType(Option(parameter.inputType).getOrElse(""))

  private def selectedVersionPath(parameter: UiUDFParameter): String =
    Option(parameter.value).map(_.trim).filter(_.nonEmpty).getOrElse {
      throw new RuntimeException(
        s"No ${parameter.inputType} selected for the parameter " +
          s"'${Option(parameter.attribute).map(_.getName).getOrElse("")}'."
      )
    }
}
