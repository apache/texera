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

import org.apache.texera.amber.operator.StandaloneCodeGenerator
import org.apache.texera.amber.operator.visualization.StandaloneChartCode.standaloneBody
import org.apache.texera.amber.operator.visualization.boxViolinPlot.BoxViolinPlotOpDesc
import org.apache.texera.amber.operator.visualization.dendrogram.DendrogramOpDesc
import org.apache.texera.amber.operator.visualization.ecdfPlot.ECDFPlotOpDesc
import org.apache.texera.amber.operator.visualization.figureFactoryTable.FigureFactoryTableOpDesc
import org.apache.texera.amber.operator.visualization.filledAreaPlot.FilledAreaPlotOpDesc
import org.apache.texera.amber.operator.visualization.funnelPlot.FunnelPlotOpDesc
import org.apache.texera.amber.operator.visualization.lineChart.LineChartOpDesc
import org.apache.texera.amber.operator.visualization.nestedTable.NestedTableOpDesc
import org.apache.texera.amber.operator.visualization.scatter3DChart.Scatter3dChartOpDesc
import org.apache.texera.amber.operator.visualization.ternaryContour.TernaryContourOpDesc
import org.apache.texera.amber.operator.visualization.waterfallChart.WaterfallChartOpDesc
import org.apache.texera.amber.operator.visualization.wordCloud.WordCloudOpDesc
import org.apache.texera.amber.pybuilder.PyStringTypes.EncodableString
import org.apache.texera.amber.pybuilder.PythonTemplateBuilder.PythonTemplateBuilderStringContext
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class StandaloneChartCodeSpec extends AnyFlatSpec with Matchers {

  "standaloneBody" should "quote the values, keep only code and move it to the indent" in {
    val column: EncodableString = "it's \"x\" #1"
    val code = pyb"""
       |        # One bar per name
       |        for name in names:
       |            fig.add_bar(x=table[$column])  # the column's values
       |
       |        fig.show()
       |"""
    val lines = List(
      "for name in names:",
      """    fig.add_bar(x=table["it's \"x\" #1"])""",
      "fig.show()"
    )

    for (indent <- List(0, 4, 8))
      standaloneBody(code, indent) shouldBe lines.map(" " * indent + _).mkString("\n")
  }

  // The platform code of these charts cannot be generated without the settings. The script can.
  "A chart without settings" should "still export its script" in {
    val wordCloud = new WordCloudOpDesc
    wordCloud.topN = null // 100 by default
    val charts = List[StandaloneCodeGenerator](
      new BoxViolinPlotOpDesc,
      new DendrogramOpDesc,
      new ECDFPlotOpDesc,
      new FigureFactoryTableOpDesc,
      new FilledAreaPlotOpDesc,
      new FunnelPlotOpDesc,
      new LineChartOpDesc,
      new NestedTableOpDesc,
      new Scatter3dChartOpDesc,
      new TernaryContourOpDesc,
      new WaterfallChartOpDesc,
      wordCloud
    )

    for (chart <- charts)
      withClue(chart.getClass.getSimpleName + ": ") {
        noException should be thrownBy chart.generateStandaloneCode()
      }
  }
}
