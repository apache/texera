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

import com.fasterxml.jackson.annotation.{JsonProperty, JsonPropertyDescription}
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaTitle
import org.apache.texera.amber.core.storage.RepositoryVersionResolver
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{PhysicalOp, PhysicalPlan, RepositoryMounts}
import org.apache.texera.amber.operator.LogicalOp

/** Shared serialized UI-parameter property, and the datasets and models that its values name. */
trait UdfUiParameterSupport extends LogicalOp {
  @JsonProperty
  @JsonSchemaTitle("Parameters")
  @JsonPropertyDescription(
    "Parameters inferred from active UiParameter declarations in the UDF script"
  )
  var uiParameters: List[UiUDFParameter] = List()

  /**
    * The code with the values of the parameters.
    *
    * @param mountPaths the [[RepositoryMounts.mountPath]] of each dataset or model that was looked
    *                   up, by the name of its parameter. The code gives such a parameter the
    *                   directory that the computing unit mounts it at. It asks the unit for that
    *                   when the UDF starts, because a plan is not made for one unit.
    */
  protected def injectParameterValues(
      code: String,
      parameters: List[UiUDFParameter],
      mountPaths: Map[String, String]
  ): String

  /**
    * Looks up the dataset and model versions that the parameters name. This is done for the plan
    * of an execution, and not while a workflow is edited, because that compiles on every edit.
    *
    * @return the locator of the repository behind each version, by the path of the version
    */
  final def resolveRepositoryVersions(resolver: RepositoryVersionResolver): Map[String, String] =
    parameters
      .filter(isResource)
      .map(selectedVersionPath)
      .distinct
      .map { versionPath =>
        val (repositoryName, commitHash) = resolver.resolve(versionPath)
        versionPath -> RepositoryMounts.locator(repositoryName, commitHash)
      }
      .toMap

  /**
    * The physical operator of this UDF, which reads its datasets and models from the repositories
    * in `locators`.
    *
    * @param locators what [[resolveRepositoryVersions]] returned. A version that is not in it was
    *                 not looked up, so the code gets its path as it was selected.
    */
  def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity,
      locators: Map[String, String]
  ): PhysicalOp

  final override def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp = getPhysicalOp(workflowId, executionId, Map.empty[String, String])

  /** The physical plan of [[getPhysicalOp]]. */
  final def getPhysicalPlan(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity,
      locators: Map[String, String]
  ): PhysicalPlan =
    PhysicalPlan(
      operators = Set(getPhysicalOp(workflowId, executionId, locators)),
      links = Set.empty
    )

  /** The repositories in `locators` that the parameters name. */
  protected final def repositoryMounts(locators: Map[String, String]): Option[RepositoryMounts] = {
    val named = parameters.flatMap(locatorOf(_, locators)).toSet
    Option.when(named.nonEmpty)(RepositoryMounts(named))
  }

  /** `code` with the values of the parameters, and the directories of those in `locators`. */
  protected final def injectUiParameters(code: String, locators: Map[String, String]): String = {
    val mountPaths = for {
      parameter <- parameters
      locator <- locatorOf(parameter, locators)
      attribute <- Option(parameter.attribute)
    } yield attribute.getName -> RepositoryMounts.mountPath(locator)
    injectParameterValues(code, parameters, mountPaths.toMap)
  }

  private def parameters: List[UiUDFParameter] = Option(uiParameters).getOrElse(Nil)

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

  private def locatorOf(
      parameter: UiUDFParameter,
      locators: Map[String, String]
  ): Option[String] =
    Option.when(isResource(parameter))(selectedVersionPath(parameter)).flatMap(locators.get)
}
