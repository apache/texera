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

package org.apache.texera.amber.operator.udf.python

import org.apache.texera.amber.operator.udf.{UiUDFParameter, UiUdfParameterContract}

import org.apache.texera.amber.core.tuple.{Attribute, AttributeType}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class UiUDFParameterSpec extends AnyFlatSpec with Matchers {

  "UiUDFParameter" should "default value to the empty string" in {
    // `attribute` is an uninitialized `var` (null) on a fresh instance; only
    // `value` has a default and is safe to read.
    (new UiUDFParameter).value shouldBe ""
  }

  it should "round-trip attribute and value through JSON" in {
    val p = new UiUDFParameter
    p.attribute = new Attribute("col", AttributeType.STRING)
    p.value = "x"
    val restored =
      objectMapper.readValue(objectMapper.writeValueAsString(p), classOf[UiUDFParameter])
    restored.attribute shouldBe new Attribute("col", AttributeType.STRING)
    restored.value shouldBe "x"
  }

  it should "name no resource by default, and round-trip the one it names" in {
    (new UiUDFParameter).inputType shouldBe ""
    for (kind <- UiUdfParameterContract.resourceInputTypes.values) {
      val p = new UiUDFParameter
      p.attribute = new Attribute("RESOURCE", AttributeType.STRING)
      p.inputType = kind
      objectMapper
        .readValue(objectMapper.writeValueAsString(p), classOf[UiUDFParameter])
        .inputType shouldBe kind
    }
  }

  it should "offer no choices by default, and round-trip the ones it offers" in {
    (new UiUDFParameter).choices shouldBe List()
    val p = new UiUDFParameter
    p.attribute = new Attribute("method", AttributeType.STRING)
    p.choices = List("soupx", "decontx")
    val json = objectMapper.writeValueAsString(p)
    json should include(""""choices":["soupx","decontx"]""")
    objectMapper.readValue(json, classOf[UiUDFParameter]).choices shouldBe List("soupx", "decontx")
  }

  it should "default value and choices to empty when the JSON omits them" in {
    val json = """{"attribute":{"attributeName":"col","attributeType":"string"}}"""
    val restored = objectMapper.readValue(json, classOf[UiUDFParameter])
    restored.value shouldBe ""
    restored.choices shouldBe List()
    restored.attribute shouldBe new Attribute("col", AttributeType.STRING)
  }
}
