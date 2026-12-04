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

package org.apache.texera.amber.operator.source.scan.csv

import com.fasterxml.jackson.annotation.{JsonInclude, JsonProperty, JsonPropertyDescription}
import com.kjetland.jackson.jsonSchema.annotations.{JsonSchemaInject, JsonSchemaTitle}
import com.univocity.parsers.csv.{CsvFormat, CsvParser, CsvParserSettings}
import org.apache.texera.amber.core.storage.DocumentFactory
import org.apache.texera.amber.core.storage.model.ReadonlyVirtualDocument
import org.apache.texera.amber.core.tuple.AttributeTypeUtils.inferSchemaFromRows
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.operator.metadata.annotations.UIWidget
import org.apache.texera.amber.operator.source.scan.ScanSourceOpDesc
import org.apache.texera.amber.operator.{StandaloneCodeGenerator, StandaloneHelpers}
import org.apache.texera.dao.SiteSettings

import java.io.{IOException, InputStreamReader}

class CSVScanSourceOpDesc extends ScanSourceOpDesc with StandaloneCodeGenerator {

  @JsonProperty(defaultValue = ",")
  @JsonSchemaTitle("Delimiter")
  @JsonPropertyDescription("single character separating the fields on each line")
  @JsonInclude(JsonInclude.Include.NON_ABSENT)
  @JsonSchemaInject(json = UIWidget.UIWidgetCharDelimiter)
  var customDelimiter: Option[String] = None

  @JsonProperty(defaultValue = "true")
  @JsonSchemaTitle("Header")
  @JsonPropertyDescription("whether the CSV file contains a header line")
  var hasHeader: Boolean = true

  fileTypeName = Option("CSV")

  @throws[IOException]
  override def getPhysicalOp(
      workflowId: WorkflowIdentity,
      executionId: ExecutionIdentity
  ): PhysicalOp = {
    if (customDelimiter.forall(_.isEmpty)) {
      customDelimiter = Option(",")
    }
    // The limit of the site is in the plan, so that the executor does not have to look it up, and
    // reads the file under the limit that its schema was inferred under.
    val maxColumns = CSVScanSourceOpDesc.maxColumnsOfSite
    val physicalOp = sourcePhysicalOp(
      workflowId,
      executionId,
      "org.apache.texera.amber.operator.source.scan.csv.CSVScanSourceOpExec",
      outputSchema = () => sourceSchema(maxColumns)
    )
    physicalOp.withInputs(physicalOp.inputs.withCsvParserMaxColumns(maxColumns))
  }

  override def sourceSchema(): Schema = sourceSchema(CSVScanSourceOpDesc.maxColumnsOfSite)

  private def sourceSchema(maxColumns: Int): Schema =
    inferSchema(
      DocumentFactory.openReadonlyDocument(CsvScanSupport.resolveCsvUri(this)),
      maxColumns
    )

  /** The schema of `file`, whose rows have at most `maxColumns` columns. */
  private[csv] def inferSchema(file: ReadonlyVirtualDocument[_], maxColumns: Int): Schema = {
    val delimiterChar = CsvScanSupport.resolveDelimiterChar(customDelimiter).charAt(0)
    val inputReader = new InputStreamReader(file.asInputStream(), fileEncoding.getCharset)

    val csvFormat = new CsvFormat()
    csvFormat.setDelimiter(delimiterChar)
    csvFormat.setLineSeparator("\n")
    val csvSetting = new CsvParserSettings()
    csvSetting.setMaxCharsPerColumn(-1)
    csvSetting.setMaxColumns(maxColumns)
    csvSetting.setFormat(csvFormat)
    csvSetting.setHeaderExtractionEnabled(hasHeader)
    val parser = new CsvParser(csvSetting)
    parser.beginParsing(inputReader)

    var data: Array[Array[String]] = Array()
    val readLimit = inferSampleSize
    for (_ <- 0 until readLimit) {
      val row = CSVScanSourceOpExec.parseNextRow(parser, maxColumns)
      if (row != null) {
        data = data :+ row
      }
    }
    parser.stopParsing()
    inputReader.close()

    val attributeTypeList: Array[AttributeType] = inferSchemaFromRows(
      data.iterator.asInstanceOf[Iterator[Array[Any]]]
    )

    val header: Array[String] =
      if (hasHeader)
        Option(parser.getContext.headers())
          .getOrElse((1 to attributeTypeList.length).map(i => "column-" + i).toArray)
      else (1 to attributeTypeList.length).map(i => "column-" + i).toArray

    header.indices.foldLeft(Schema()) { (schema, i) =>
      val name = Option(header(i)).filter(_.nonEmpty).getOrElse(s"column-${i + 1}")
      schema.add(name, attributeTypeList(i))
    }
  }

  override def standaloneSourcePath(): Option[String] = fileName

  override def standaloneHelpers(): Seq[String] = Seq(StandaloneHelpers.AttributeCasts)

  override def generateStandaloneCode(): String =
    CsvScanSupport.generateStandaloneCode(
      this,
      customDelimiter,
      hasHeader,
      dtypeByType = Map(
        AttributeType.INTEGER -> "Int32",
        AttributeType.LONG -> "Int64",
        AttributeType.BOOLEAN -> "boolean",
        AttributeType.TIMESTAMP -> "object"
      ),
      includeNaValuesBlank = true,
      includeWindow = true,
      declaredSchemaBody = (readCall, declared) =>
        s"$readCall\n${StandaloneCodeGenerator.readAsDeclared("out1df", declared)}"
    )
}

object CSVScanSourceOpDesc {

  private[csv] val DefaultMaxColumns = 512

  /** The most columns that a CSV file may have on this site, which an administrator can change. */
  private def maxColumnsOfSite: Int =
    SiteSettings.getInt("csv_parser_max_columns", DefaultMaxColumns)
}
