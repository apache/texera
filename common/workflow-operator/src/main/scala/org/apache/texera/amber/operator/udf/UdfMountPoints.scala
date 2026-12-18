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

import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.storage.RepositoryMountManager
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.operator.udf.java.JavaUdfUiParameterInjector
import org.apache.texera.amber.operator.udf.r.RUdfUiParameterInjector
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder.{EncodableStringRenderer, RenderMode}

import _root_.java.nio.file.Path

/**
  * Gives the code of a UDF the mount points of its datasets and models.
  *
  * A plan is not made for one computing unit, and each unit mounts repositories at a place of its
  * own. So the code in a plan names a dataset or model by the locator of its repository
  * ([[UdfUiParameterSupport]]), and the unit that executes the plan replaces the locator by its
  * mount point.
  *
  * The code holds a locator as the expression that the injector of its language wrote for it,
  * and every such expression is replaced. So a parameter of the same operator that is no dataset
  * or model, and whose name or value is exactly that locator, gets the mount point too. A
  * locator ends with the hash of a commit, so a parameter does not hold one by chance.
  */
object UdfMountPoints {

  // How the code of each language holds the value of a parameter, as its injector writes it.
  private val expressionOf: Map[String, String => String] = Map(
    "python" -> (EncodableStringRenderer(_).render(RenderMode.Encode)),
    "r-tuple" -> RUdfUiParameterInjector.rString,
    "r-table" -> RUdfUiParameterInjector.rString,
    "java" -> JavaUdfUiParameterInjector.stringExpression
  )

  /**
    * `op` with each locator in its code replaced by its mount point. An operator that reads no
    * dataset or model is returned as it is.
    *
    * @param mountPointOf where the repository of a locator is mounted
    * @throws IllegalArgumentException if the operator reads a dataset or model, and its code is
    *                                  in a language whose parameters this object does not know
    */
  def replaceLocators(
      op: PhysicalOp,
      mountPointOf: String => Path = RepositoryMountManager.mountPointOf
  ): PhysicalOp =
    (op.opExecInitInfo, op.repositoryMounts) match {
      case (OpExecWithCode(code, language), Some(mounts)) =>
        val expression = expressionOf.getOrElse(
          language,
          throw new IllegalArgumentException(
            s"Operator ${op.id.logicalOpId.id}-${op.id.layerName} reads a dataset or model, but " +
              s"its code is in $language, which has no parameters."
          )
        )
        val codeWithMountPoints = mounts.locators.foldLeft(code) { (code, locator) =>
          code.replace(expression(locator), expression(mountPointOf(locator).toString))
        }
        op.copy(opExecInitInfo = OpExecWithCode(codeWithMountPoints, language))
      case _ => op
    }
}
