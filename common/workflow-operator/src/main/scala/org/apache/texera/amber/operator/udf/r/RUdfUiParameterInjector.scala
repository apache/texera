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

package org.apache.texera.amber.operator.udf.r

import org.apache.texera.amber.operator.udf.{UiUDFParameter, UiUdfParameterContract}
import org.apache.texera.common.config.EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT

import java.nio.charset.StandardCharsets
import java.util.HexFormat

/** Emits calls to the R plugin SDK; metadata policy is shared and runtime behavior stays in texera-rudf. */
object RUdfUiParameterInjector {
  private val byteLiterals = HexFormat.ofDelimiter(",").withPrefix("0x")

  // Encode names and values as UTF-8 bytes so user-entered text never becomes executable R syntax.
  private def rString(value: String): String = {
    val bytes = Option(value).getOrElse("").getBytes(StandardCharsets.UTF_8)
    s".texera_decode(c(${byteLiterals.formatHex(bytes)}))"
  }

  private def mountPoint(mountPath: String): String =
    s"""file.path(Sys.getenv("$ENV_MOUNT_IN_POD_ROOT"), ${rString(mountPath)})"""

  private lazy val manifestArguments = {
    def formatEntries[T](entries: Map[String, T])(render: T => String): String =
      entries.toList
        .sortBy(_._1)
        .iterator
        .map {
          case (token, value) => s"$token=${rString(render(value))}"
        }
        .mkString(",")

    val typeEntries = formatEntries(UiUdfParameterContract.typesByToken)(_.getName)
    val resourceEntries = formatEntries(UiUdfParameterContract.resourceInputTypes)(identity)
    s"attribute_types=list($typeEntries), resources=list($resourceEntries)"
  }

  /**
    * @param mountPaths the mount path of each dataset or model that was looked up, by the name of
    *                   its parameter (see `UdfUiParameterSupport.injectParameterValues`)
    */
  def inject(
      code: String,
      uiParameters: List[UiUDFParameter],
      mountPaths: Map[String, String] = Map.empty
  ): String = {
    val parameters = Option(uiParameters).getOrElse(Nil)
    UiUdfParameterContract.validate(parameters)
    val userCode = Option(code).getOrElse("")
    if (parameters.isEmpty) return userCode
    // Unlike Rscript's file reader, rpy2 parses the string directly and rejects CRLF input.
    val executableCode = userCode.replace("\r\n", "\n").replace('\r', '\n')
    val names = parameters.iterator.map(p => rString(p.attribute.getName)).mkString(",")
    val entries = parameters.iterator
      .map { parameter =>
        val value =
          mountPaths.get(parameter.attribute.getName).fold(rString(parameter.value))(mountPoint)
        s"list(type=${rString(parameter.attribute.getType.getName)}, value=$value, inputType=${rString(parameter.inputType)})"
      }
      .mkString(",")
    s"# Texera UI parameters: SDK v1\ntexera_ui_parameters({\n$executableCode\n}, parameters=setNames(list($entries), c($names)), $manifestArguments)"
  }
}
