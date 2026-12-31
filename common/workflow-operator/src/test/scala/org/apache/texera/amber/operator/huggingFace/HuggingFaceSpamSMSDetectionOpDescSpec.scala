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
import org.apache.texera.amber.operator.metadata.OperatorGroupConstants

class HuggingFaceSpamSMSDetectionOpDescSpec extends PretrainedOpDescSpecSupport {

  private def configured(attribute: String = "text"): HuggingFaceSpamSMSDetectionOpDesc = {
    val d = new HuggingFaceSpamSMSDetectionOpDesc
    d.attribute = attribute
    d.resultAttributeSpam = "is_spam"
    d.resultAttributeProbability = "score"
    d
  }

  "HuggingFaceSpamSMSDetectionOpDesc.operatorInfo" should
    "advertise the name, Hugging Face group, and a 1-in/1-out shape" in {
    val info = (new HuggingFaceSpamSMSDetectionOpDesc).operatorInfo
    info.userFriendlyName shouldBe "Hugging Face Spam Detection"
    info.operatorDescription shouldBe "Spam Detection by SMS Spam Detection Model from Hugging Face"
    info.operatorGroupName shouldBe OperatorGroupConstants.HUGGINGFACE_GROUP
    info.inputPorts should have length 1
    info.outputPorts should have length 1
  }

  "HuggingFaceSpamSMSDetectionOpDesc" should "default all column fields to null" in {
    val d = new HuggingFaceSpamSMSDetectionOpDesc
    d.attribute shouldBe null
    d.resultAttributeSpam shouldBe null
    d.resultAttributeProbability shouldBe null
  }

  "HuggingFaceSpamSMSDetectionOpDesc.getOutputSchemas" should
    "append a BOOLEAN spam column and a DOUBLE score column, keyed by the declared output port" in {
    val d = configured()
    val in = Schema().add("msg", AttributeType.STRING).add("text", AttributeType.STRING)
    val out = d.getOutputSchemas(Map(d.operatorInfo.inputPorts.head.id -> in))
    val schema = out(d.operatorInfo.outputPorts.head.id)
    schema.getAttribute("msg").getType shouldBe AttributeType.STRING
    schema.getAttribute("is_spam").getType shouldBe AttributeType.BOOLEAN
    schema.getAttribute("score").getType shouldBe AttributeType.DOUBLE
  }

  it should "reject an unset or blank result attribute, naming the field" in {
    Seq(null, "", "   ").foreach { empty =>
      withClue(s"[$empty]: ") {
        val noSpamCol = configured()
        noSpamCol.resultAttributeSpam = empty
        schemaError(noSpamCol) shouldBe "Spam result attribute cannot be empty"

        val noScoreCol = configured()
        noScoreCol.resultAttributeProbability = empty
        schemaError(noScoreCol) shouldBe "Score result attribute cannot be empty"
      }
    }
  }

  it should "reject an unset input attribute" in {
    schemaError(configured(null)) shouldBe "Attribute cannot be empty"
  }

  it should "reject an input attribute that is not in the input table, listing the columns" in {
    schemaError(
      configured("txt"),
      Schema().add("text", AttributeType.STRING).add("id", AttributeType.INTEGER)
    ) shouldBe
      "Attribute 'txt' is not in the input table. Available columns: text, id"
  }

  it should "match the input attribute's case exactly, as the generated Python does" in {
    // Schema lookups ignore case, but tuple_[...] and out1df[...] do not.
    schemaError(configured("Text")) should startWith("Attribute 'Text' is not in the input table")
  }

  it should "leave a readable error on its output port when the compiler propagates the schema" in {
    // The compiler runs getOutputSchemas inside a Try and stores a thrown error on the
    // output port. A returned null escaped that Try as a NullPointerException instead.
    val d = configured()
    d.resultAttributeSpam = null
    assertPropagatedError(d, "Spam result attribute cannot be empty")
  }

  "HuggingFaceSpamSMSDetectionOpDesc.generatePythonCode" should
    "emit the spam-detection pipeline carrying the configured columns (encoded)" in {
    val d = configured()
    val code = d.generatePythonCode()
    code should include("from transformers import pipeline")
    code should include("class ProcessTupleOperator(UDFOperatorV2)")
    code should include("mrm8488/bert-tiny-finetuned-sms-spam-detection")
    code should include("result[\"label\"] == \"LABEL_1\"")
    code should include("self.decode_python_template(")
    carries(code, "text") shouldBe true
    carries(code, "is_spam") shouldBe true
    carries(code, "score") shouldBe true
  }

  it should "guard an empty text cell before it reaches the pipeline" in {
    val d = configured()
    val code = d.generatePythonCode()

    // An empty cell arrives as None, and the pipeline answers it with
    // `ValueError: You need to specify either text or text_target`, ending the run.
    // pandas is asked rather than None compared, because the type rule naming the
    // column string is a warning the editor prints, not a filter, and a numeric
    // column reaches the executor with its own NaN.
    assertTextGuard(code, variable = "text", before = "self.pipeline(")
  }

  // The script reads a frame, where a column holding nothing else comes back as
  // float64 and its cells as NaN, which `is None` does not catch.
  it should "guard a missing text cell in the exported script, NaN included" in {
    val d = configured()
    val code = d.generateStandaloneCode()

    assertTextGuard(code, variable = "_t", before = "_pipeline(_t)")
  }

  "HuggingFaceSpamSMSDetectionOpDesc.getPhysicalOp" should
    "wire an OpExecWithCode python executor carrying the operator's ports" in {
    assertPythonExecutor(configured())
  }

  "HuggingFaceSpamSMSDetectionOpDesc" should
    "round-trip its config fields through the polymorphic base" in {
    val h = roundTrip(configured())
    h.attribute shouldBe "text"
    h.resultAttributeSpam shouldBe "is_spam"
    h.resultAttributeProbability shouldBe "score"
  }

  "HuggingFaceSpamSMSDetectionOpDesc (class-level)" should
    "carry @JsonSchemaInject restricting `attribute` to STRING columns" in {
    assertAttributeRules(classOf[HuggingFaceSpamSMSDetectionOpDesc], "attribute" -> Set("string"))
  }
}
