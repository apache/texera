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

package org.apache.texera.amber.operator.visualization

import org.apache.texera.amber.pybuilder.PythonLexerUtils.commentStart
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder.pyStringLiteral

private[visualization] object StandaloneChartCode {
  def standaloneError(title: String, plural: Boolean = false, typed: Boolean = false): String =
    s"""def render_error(error_msg)${if (typed) " -> str" else ""}:
       |    return '''<h1>$title</h1>
       |                  <p>${if (plural) "Reasons are" else "Reason is"}: {} </p>
       |               '''.format(error_msg)""".stripMargin

  /**
    * A chart's runtime fragment as lines of the exported script: what stands at indent 8 moves to
    * `indent`, deeper lines keep their distance, values are quoted, and comments and blank lines are
    * dropped. Each line is handled on its own, so no string in `code` may span several lines.
    *
    * A chart can be exported before its settings are filled in. An assertion in `code` stops the
    * export of the whole workflow then.
    *
    * `table` can be the script's input frame itself, which other branches read too. A script whose
    * `code` changes `table` in place has to start from `in1df.copy()`.
    */
  def standaloneBody(code: PythonTemplateBuilder, indent: Int = 8): String =
    code.quoted
      .split("\n")
      .map(line => line.take(commentStart(line)).stripTrailing)
      .filterNot(_.isBlank)
      .map(line => " " * indent + line.stripPrefix(" " * 8))
      .mkString("\n")

  def standaloneFigure(label: String, indent: Int = 8, bothOutputs: Boolean = false): String =
    PythonCodeFragment.render(
      s"""fig.write_json(outputJson)
         |fig.write_html(outputHtml)
         |print(${pyStringLiteral(label + " saved to ")} + ${if (bothOutputs)
        """outputJson + " and " + outputHtml"""
      else "outputHtml"})""",
      indent
    )

  def standaloneErrorPage(message: String, indent: Int = 4, handle: String = "output"): String =
    PythonCodeFragment.render(
      s"""with open(outputHtml, "w", encoding="utf-8") as $handle:
         |    $handle.write(render_error(${pyStringLiteral(message)}))""",
      indent
    )
}
