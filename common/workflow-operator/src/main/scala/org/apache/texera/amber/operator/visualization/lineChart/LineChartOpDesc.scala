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

package org.apache.texera.amber.operator.visualization.lineChart

import org.apache.texera.amber.operator.visualization.StandaloneChartCode._
import org.apache.texera.amber.operator.visualization.PythonCodeFragment._
import com.fasterxml.jackson.annotation.{JsonProperty, JsonPropertyDescription}
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaTitle
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder.{
  PythonTemplateBuilderStringContext,
  join
}
import org.apache.texera.amber.pybuilder.PyStringTypes.EncodableString
import org.apache.texera.amber.operator.visualization.PlotlyStandaloneCode
import org.apache.texera.amber.operator.visualization.PythonVisualizationOpDesc
import org.apache.texera.amber.operator.metadata.{OperatorGroupConstants, OperatorInfo}
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder

import java.util
import javax.validation.constraints.NotEmpty
import scala.jdk.CollectionConverters.ListHasAsScala

class LineChartOpDesc extends PythonVisualizationOpDesc with PlotlyStandaloneCode {

  @JsonProperty(value = "yLabel", required = false, defaultValue = "Y Axis")
  @JsonSchemaTitle("Y Label")
  @JsonPropertyDescription("the label for y axis")
  var yLabel: EncodableString = ""

  @JsonProperty(value = "xLabel", required = false, defaultValue = "X Axis")
  @JsonSchemaTitle("X Label")
  @JsonPropertyDescription("the label for x axis")
  var xLabel: EncodableString = ""

  @JsonProperty(value = "lines", required = true)
  @NotEmpty(message = "At least one line must be configured")
  var lines: util.List[LineConfig] = new util.ArrayList[LineConfig]()

  override def operatorInfo: OperatorInfo =
    OperatorInfo.forVisualization(
      "Line Chart",
      "View the result in line chart",
      OperatorGroupConstants.VISUALIZATION_BASIC_GROUP
    )

  def createPlotlyFigure(): PythonTemplateBuilder = {
    assert(lines != null && !lines.isEmpty, "At least one line must be configured")
    figureCode
  }

  private def figureCode: PythonTemplateBuilder = {
    val linesPart = lines.asScala
      .map { lineConf =>
        val colorPart = if (lineConf.color != "") {
          pyb"line={'color':${lineConf.color}}, marker={'color':${lineConf.color}}, "
        } else {
          pyb""
        }

        val namePart = if (lineConf.name != "") {
          pyb"name=${lineConf.name}"
        } else {
          pyb"name=${lineConf.yValue}"
        }

        pyb"""fig.add_trace(go.Scatter(
            x=table[${lineConf.xValue}],
            y=table[${lineConf.yValue}],
            mode='${lineConf.mode.getModeInPlotly}',
            $colorPart
            $namePart
          ))"""
      }

    pyb"""
       |        fig = go.Figure()
       |        ${join(linesPart, "\n        ")}
       |        fig.update_layout(margin=dict(t=0, b=0, l=0, r=0),
       |                          xaxis_title=$xLabel,
       |                          yaxis_title=$yLabel)
       |"""
  }

  override def generatePythonCode(): String = {
    val finalCode =
      pyb"""
         |from pytexera import *
         |
         |import plotly.express as px
         |import plotly.graph_objects as go
         |import plotly.io
         |import numpy as np
         |
         |class ProcessTableOperator(UDFTableOperator):
         |
         |    # Generate custom error message as html string
         |${runtimeError("Line chart is not available.", typed = true)}
         |
         |    @overrides
         |    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
         |${emptyTableGuard("input table is empty.", bodyIndent = 4)}
         |        ${createPlotlyFigure()}
         |        # convert fig to html content
         |${plotlyHtmlYield()}
         |"""
    finalCode.encode
  }

  override def generateStandaloneCode(): String =
    s"""${standaloneError("Line chart is not available.", typed = true)}
       |
       |if in1df.empty:
       |${standaloneErrorPage("input table is empty.")}
       |else:
       |    table = in1df
       |${standaloneBody(figureCode, indent = 4)}
       |${standaloneFigure("Line chart", indent = 4, bothOutputs = true)}""".stripMargin

}
