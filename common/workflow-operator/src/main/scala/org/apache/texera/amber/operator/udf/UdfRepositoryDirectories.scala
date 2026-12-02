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
  * Gives the code of a UDF the directories that its datasets and models are mounted at.
  *
  * A plan is not made for one computing unit, and each unit mounts repositories at a place of its
  * own. So the code in a plan names a dataset or model by the locator of its repository
  * ([[UdfUiParameterSupport]]), and the unit that executes the plan puts the directory there.
  */
object UdfRepositoryDirectories {

  // How the code of each language holds the value of a parameter, as its injector writes it.
  private val expressionOf: Map[String, String => String] = Map(
    "python" -> (EncodableStringRenderer(_).render(RenderMode.Encode)),
    "r-tuple" -> RUdfUiParameterInjector.rString,
    "r-table" -> RUdfUiParameterInjector.rString,
    "java" -> JavaUdfUiParameterInjector.stringExpression
  )

  /**
    * `op` with the directories in its code. An operator that reads no dataset or model is returned
    * as it is.
    *
    * @param directoryOf where the repository of a locator is mounted
    */
  def putInto(
      op: PhysicalOp,
      directoryOf: String => Path = RepositoryMountManager.mountPointOf
  ): PhysicalOp =
    (op.opExecInitInfo, op.repositoryMounts) match {
      case (OpExecWithCode(code, language), Some(mounts)) =>
        val expression = expressionOf(language)
        val codeWithDirectories = mounts.locators.foldLeft(code) { (code, locator) =>
          code.replace(expression(locator), expression(directoryOf(locator).toString))
        }
        op.copy(opExecInitInfo = OpExecWithCode(codeWithDirectories, language))
      case _ => op
    }
}
