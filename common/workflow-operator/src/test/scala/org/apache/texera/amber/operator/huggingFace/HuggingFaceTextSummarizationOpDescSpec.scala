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

package org.apache.texera.amber.operator.huggingFace

import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.workflow.PortIdentity
import org.apache.texera.amber.operator.metadata.OperatorGroupConstants

class HuggingFaceTextSummarizationOpDescSpec extends PretrainedOpDescSpecSupport {

  private def configured(attribute: String = "text"): HuggingFaceTextSummarizationOpDesc = {
    val d = new HuggingFaceTextSummarizationOpDesc
    d.attribute = attribute
    d.resultAttribute = "summary"
    d
  }

  "HuggingFaceTextSummarizationOpDesc.operatorInfo" should
    "advertise the name, Hugging Face group, and a 1-in/1-out shape" in {
    val info = (new HuggingFaceTextSummarizationOpDesc).operatorInfo
    info.userFriendlyName shouldBe "Hugging Face Text Summarization"
    info.operatorDescription shouldBe
      "Summarize the given text content with a mini2bert pre-trained model from Hugging Face"
    info.operatorGroupName shouldBe OperatorGroupConstants.HUGGINGFACE_GROUP
    info.inputPorts should have length 1
    info.outputPorts should have length 1
  }

  "HuggingFaceTextSummarizationOpDesc" should "default attribute and resultAttribute to null" in {
    val d = new HuggingFaceTextSummarizationOpDesc
    d.attribute shouldBe null
    d.resultAttribute shouldBe null
  }

  "HuggingFaceTextSummarizationOpDesc.getOutputSchemas" should
    "append the summary column as STRING, keyed by the declared output port" in {
    val d = configured()
    val out = d.getOutputSchemas(Map(d.operatorInfo.inputPorts.head.id -> inputTable))
    val schema = out(d.operatorInfo.outputPorts.head.id)
    schema.getAttribute("text").getType shouldBe AttributeType.STRING
    schema.getAttribute("summary").getType shouldBe AttributeType.STRING
  }

  it should "reject an unset or blank result attribute name, naming the field" in {
    Seq(null, "", "   ").foreach { empty =>
      withClue(s"[$empty]: ") {
        val d = configured()
        d.resultAttribute = empty
        schemaError(d) shouldBe "Result attribute name cannot be empty"
      }
    }
  }

  it should "reject an unset input attribute" in {
    schemaError(configured(null)) shouldBe "Attribute cannot be empty"
  }

  it should "reject an input attribute that is not in the input table, listing the columns" in {
    schemaError(configured("body")) shouldBe
      "Attribute 'body' is not in the input table. Available columns: text"
  }

  it should "match the input attribute's case exactly, as the generated Python does" in {
    schemaError(configured("Text")) should startWith("Attribute 'Text' is not in the input table")
  }

  it should "read the input schema from its declared input port" in {
    // Keyed by port id, as the other three operators do, rather than taking
    // whichever schema the map yields first.
    val d = configured()
    val other = Schema().add("unrelated", AttributeType.INTEGER)
    val out = d.getOutputSchemas(
      Map(PortIdentity(7) -> other, d.operatorInfo.inputPorts.head.id -> inputTable)
    )
    out(d.operatorInfo.outputPorts.head.id).getAttributeNames shouldBe List("text", "summary")
  }

  it should "leave a readable error on its output port when the compiler propagates the schema" in {
    val d = configured()
    d.resultAttribute = null
    assertPropagatedError(d, "Result attribute name cannot be empty")
  }

  "HuggingFaceTextSummarizationOpDesc.generatePythonCode" should
    "emit the bert-mini2bert summarizer carrying the configured columns (encoded)" in {
    val d = configured()
    val code = d.generatePythonCode()
    code should include("class ProcessTupleOperator(UDFOperatorV2)")
    code should include("from transformers import BertTokenizerFast, EncoderDecoderModel")
    code should include("mrm8488/bert-mini2bert-mini-finetuned-cnn_daily_mail-summarization")
    code should include("self.decode_python_template(")
    carries(code, "text") shouldBe true
    carries(code, "summary") shouldBe true
  }

  it should "guard an empty text cell before it reaches the tokenizer" in {
    val d = configured()
    val code = d.generatePythonCode()

    // An empty cell arrives as None, and the tokenizer answers it with
    // `ValueError: text input must be of type str ...`, ending the run.
    // pandas is asked rather than None compared, because the type rule naming the
    // column string is a warning the editor prints, not a filter, and a numeric
    // column reaches the executor with its own NaN.
    assertTextGuard(code, variable = "text", before = "self.tokenizer([text]")
  }

  // The script reads a frame, where a column holding nothing else comes back as
  // float64 and its cells as NaN, which `is None` does not catch.
  it should "guard a missing text cell in the exported script, NaN included" in {
    val d = configured()
    val code = d.generateStandaloneCode()

    assertTextGuard(code, variable = "_text", before = "tokenizer([_text]")
  }

  "HuggingFaceTextSummarizationOpDesc.getPhysicalOp" should
    "wire an OpExecWithCode python executor carrying the operator's ports" in {
    assertPythonExecutor(configured())
  }

  "HuggingFaceTextSummarizationOpDesc" should
    "round-trip its config fields through the polymorphic base" in {
    val h = roundTrip(configured())
    h.attribute shouldBe "text"
    h.resultAttribute shouldBe "summary"
  }

  "HuggingFaceTextSummarizationOpDesc (class-level)" should
    "carry @JsonSchemaInject restricting `attribute` to STRING columns" in {
    assertAttributeRules(classOf[HuggingFaceTextSummarizationOpDesc], "attribute" -> Set("string"))
  }
}
