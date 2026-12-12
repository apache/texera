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

package org.apache.texera.amber.operator.dictionary

import org.apache.texera.amber.core.tuple.{Attribute, AttributeType, Schema}
import org.apache.texera.amber.core.workflow.PortIdentity
import org.apache.texera.amber.operator.OperatorDescSpec
import org.apache.texera.amber.operator.metadata.OperatorGroupConstants
import org.apache.texera.amber.util.JSONUtils.objectMapper

class DictionaryMatcherOpDescSpec extends OperatorDescSpec {

  private def newDesc(
      dict: String,
      attr: String,
      result: String,
      mt: MatchingType
  ): DictionaryMatcherOpDesc = {
    val d = new DictionaryMatcherOpDesc
    d.dictionary = dict
    d.attribute = attr
    d.resultAttribute = result
    d.matchingType = mt
    d
  }

  "DictionaryMatcherOpDesc.operatorInfo" should
    "advertise the name, Search group, and reconfiguration support" in {
    val info = (new DictionaryMatcherOpDesc).operatorInfo
    info.userFriendlyName shouldBe "Dictionary matcher"
    info.operatorGroupName shouldBe OperatorGroupConstants.SEARCH_GROUP
    info.operatorDescription.toLowerCase should include("dictionary")
    info.inputPorts should have length 1
    info.outputPorts should have length 1
    info.supportReconfiguration shouldBe true
  }

  "DictionaryMatcherOpDesc.getPhysicalOp" should
    "wire the DictionaryMatcherOpExec class name and carry forward the operatorInfo port identities" in {
    val op = newDesc("a,b,c", "word", "matched", MatchingType.SCANBASED)
    val physical = op.getPhysicalOp(workflowId, executionId)
    expectJvmExecutor(
      physical,
      "org.apache.texera.amber.operator.dictionary.DictionaryMatcherOpExec"
    ) should not be empty
    assertDeclaredPorts(op, physical)
  }

  "DictionaryMatcherOpDesc schema propagation" should
    "append a BOOLEAN column named by resultAttribute to the input schema" in {
    val desc = newDesc("a,b,c", "word", "matched", MatchingType.SCANBASED)
    val inputSchema = Schema().add(new Attribute("word", AttributeType.STRING))
    val out = desc.getExternalOutputSchemas(Map(PortIdentity() -> inputSchema)).values.head
    out shouldBe inputSchema.add(new Attribute("matched", AttributeType.BOOLEAN))
  }

  "DictionaryMatcherOpDesc JSON round-trip" should
    "preserve all fields including MatchingType via the polymorphic base" in {
    val dm = roundTrip(newDesc("x,y", "col", "isMatch", MatchingType.CONJUNCTION_INDEXBASED))
    dm.dictionary shouldBe "x,y"
    dm.attribute shouldBe "col"
    dm.resultAttribute shouldBe "isMatch"
    dm.matchingType shouldBe MatchingType.CONJUNCTION_INDEXBASED
  }

  it should "serialize MatchingType via its @JsonValue name (e.g. SCANBASED -> \"Scan\")" in {
    val json = objectMapper.writeValueAsString(
      newDesc("a", "col", "matched", MatchingType.SCANBASED)
    )
    val tree = objectMapper.readTree(json)
    tree.get("Matching type").asText shouldBe "Scan"
  }

  // The engine reads `Text` from a column `text`, since Schema ignores case. pandas
  // would raise a KeyError on `Text`, so the script reads the column as the table
  // spells it, whichever way it matches.
  "DictionaryMatcherOpDesc.generateStandaloneCode" should
    "read a column named in a different case from the table" in {
    val inputSchemas =
      Map(PortIdentity() -> Schema().add(new Attribute("text", AttributeType.STRING)))
    MatchingType.values().foreach { mt =>
      val code = newDesc("a", "Text", "matched", mt).generateStandaloneCode(inputSchemas)
      code should include("""out1df["text"]""")
      code should not include "Text"
    }
  }

  it should "render stopwords and tokenized frozensets for conjunction matching and preserve case-folded entries for scan/substring" in {
    val inputSchemas =
      Map(PortIdentity() -> Schema().add(new Attribute("text", AttributeType.STRING)))

    val conjunction =
      newDesc("A Quick,Fox", "text", " ", MatchingType.CONJUNCTION_INDEXBASED)
        .generateStandaloneCode(inputSchemas)
    conjunction should include("""out1df["matched"]""")
    conjunction should include("_TEXERA_DM_STOPWORDS")
    conjunction should include("""_entries=[frozenset({"quick"}), frozenset({"fox"})]""")

    val scan =
      newDesc(" Alpha , BETA ", "text", "hit", MatchingType.SCANBASED)
        .generateStandaloneCode(inputSchemas)
    scan should include("""_entries=[" alpha ", " beta "]""")
    scan should include("""out1df["hit"]""")

    val sub =
      newDesc(null, "text", "hit", MatchingType.SUBSTRING).generateStandaloneCode(inputSchemas)
    sub should include("""_entries=[""]""")
  }
}
