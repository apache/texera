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

package org.apache.texera.service.pages

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.Locale
import scala.jdk.CollectionConverters._

class PageValidatorSpec extends AnyFlatSpec with Matchers {

  private def page(blocks: String*): String =
    s"""{"schemaVersion":1,"blocks":[${blocks.mkString(",")}]}"""
  private def content(markdown: String): String =
    s"""{"type":"content","config":{"markdown":"$markdown"}}"""
  private def image(src: String): String =
    s"""{"type":"image","config":{"src":"$src","alt":"x"}}"""

  /** Each mistake as "keyword at path". */
  private def found(text: String): Seq[String] =
    PageValidator.validate(text).map(e => s"${e.keyword} at ${e.path}")

  "PageValidator" should "accept the default page of every configurable page" in {
    PageDefaults.settingKeys.keys.foreach { name =>
      withClue(s"$name: ") { found(PageDefaults(name)) shouldBe empty }
    }
  }

  it should "accept a page without blocks, and one with the most blocks allowed" in {
    found(page()) shouldBe empty
    found(page(Seq.fill(50)(content("x")): _*)) shouldBe empty
  }

  // One error per mistake, pointing at it: not one for every block type the schema tried.
  Seq(
    ("an unknown block type", page("""{"type":"video","config":{}}"""), "enum at /blocks/0/type"),
    ("a block without a type", page("""{"config":{}}"""), "required at /blocks/0"),
    ("a block without a config", page("""{"type":"content"}"""), "required at /blocks/0"),
    (
      "a missing field in the second block",
      page(content("x"), """{"type":"image","config":{"src":"assets/a.png"}}"""),
      "required at /blocks/1/config"
    ),
    (
      "a misspelled field",
      page("""{"type":"content","config":{"markdown":"x","algin":"left"}}"""),
      "additionalProperties at /blocks/0/config"
    ),
    (
      "a value of the wrong type",
      page("""{"type":"content","config":{"markdown":5}}"""),
      "type at /blocks/0/config/markdown"
    ),
    (
      "a space the layout doesn't have",
      page("""{"type":"content","config":{"markdown":"x"},"layout":{"spaceTop":"xl"}}"""),
      "enum at /blocks/0/layout/spaceTop"
    ),
    ("an empty text", page(content("")), "minLength at /blocks/0/config/markdown"),
    ("text over its limit", page(content("x" * 20001)), "maxLength at /blocks/0/config/markdown"),
    ("too many blocks", page(Seq.fill(51)(content("x")): _*), "maxItems at /blocks"),
    ("a later format", """{"schemaVersion":2,"blocks":[]}""", "const at /schemaVersion"),
    ("blocks that aren't a list", """{"schemaVersion":1,"blocks":"x"}""", "type at /blocks"),
    ("a block that isn't an object", page("5"), "type at /blocks/0"),
    ("a page that isn't an object", "[1,2]", "type at ")
  ).foreach {
    case (mistake, text, expected) =>
      it should s"report $mistake once, where it is" in {
        found(text) shouldBe Seq(expected)
      }
  }

  it should "check every block type the schema lists" in {
    // For a type listed without a branch of its own, the errors would be those of every other type.
    val types = new ObjectMapper()
      .readTree(PageDefaults.resource("page.schema.json"))
      .at("/definitions/block/properties/type/enum")
      .asScala
      .map(_.asText())
    types should not be empty
    types.foreach { name =>
      withClue(s"$name: ") {
        found(page(s"""{"type":"$name"}""")) shouldBe Seq("required at /blocks/0")
      }
    }
  }

  it should "report every mistake on the page" in {
    found(page(image("http://example.org/a.png"), content("x" * 20001))) shouldBe Seq(
      "pattern at /blocks/0/config/src",
      "maxLength at /blocks/1/config/markdown"
    )
  }

  it should "allow https images and files under assets/, and nothing else" in {
    Seq("https://example.org/a.png", "assets/workflow_gui.png", "assets/team/photo-1.png")
      .filterNot(src => found(page(image(src))).isEmpty) shouldBe empty
    Seq(
      "",
      "http://example.org/a.png",
      "HTTPS://example.org/a.png",
      "//example.org/a.png",
      "/assets/a.png",
      "assets/",
      "assets/.hidden",
      "assets/../../x",
      "assets/a/../b.png",
      "assets/%2e%2e/x",
      "assets//example.org",
      """assets\\..\\x""",
      "https://exаmple.org/a.png", // a Cyrillic letter in the host
      "data:image/svg+xml,<svg/>",
      "javascript:alert(1)"
    ).filter(src =>
      found(page(image(src))) != Seq("pattern at /blocks/0/config/src")
    ) shouldBe empty
  }

  it should "explain a wrong image address in words, not as a regular expression" in {
    val errors = PageValidator.validate(page(image("http://example.org/a.png")))
    errors.map(e => s"${e.keyword} at ${e.path}") shouldBe Seq("pattern at /blocks/0/config/src")
    errors.head.message should startWith("expected: An https: URL")
    errors.head.message should include("assets/")
    errors.head.message should not include "^("
  }

  it should "describe every pattern in the schema, so its error can be put in words" in {
    def patternsWithoutDescription(node: JsonNode, at: String): Seq[String] = {
      val here =
        if (node.has("pattern") && node.path("description").asText().isEmpty) Seq(at) else Nil
      here ++ node.fields().asScala.toSeq.flatMap { field =>
        patternsWithoutDescription(field.getValue, s"$at/${field.getKey}")
      }
    }
    val schema = new ObjectMapper().readTree(PageDefaults.resource("page.schema.json"))
    patternsWithoutDescription(schema, "") shouldBe empty
  }

  it should "limit a page by its size in bytes, not characters" in {
    // 45 blocks of 2,000 three-byte characters: under 100,000 characters, over 262,144 bytes.
    val text = page(Seq.fill(45)(content("€" * 2000)): _*)
    text.length should be < PageValidator.MaxBytes
    found(text) shouldBe Seq("maxBytes at ")

    val base = page(content("x"))
    val atLimit = base + " " * (PageValidator.MaxBytes - base.length)
    found(atLimit) shouldBe empty
    found(atLimit + " ") shouldBe Seq("maxBytes at ")
  }

  it should "report text that isn't one JSON value" in {
    Seq("", " \n\t ", "{", page() + " {}", "about").foreach { text =>
      withClue(s"'$text': ") { found(text) shouldBe Seq("json at ") }
    }
  }

  it should "report a field written twice, since only the last one would count" in {
    Seq(
      "blocks" -> s"""{"schemaVersion":1,"blocks":[${content("x")}],"blocks":[]}""",
      "type" -> page("""{"type":"video","type":"content","config":{"markdown":"x"}}"""),
      "markdown" -> page("""{"type":"content","config":{"markdown":"x","markdown":"y"}}""")
    ).foreach {
      case (field, text) =>
        withClue(s"$field: ") {
          found(text) shouldBe Seq("json at ")
          PageValidator.validate(text).head.message should (include(s"'$field'") and include(
            "line 1"
          ))
        }
    }
  }

  it should "report a number too large to read" in {
    // The first is too large for the schema check, the second already for the JSON parser.
    Seq("1e309", "-1e309", "1e99999999999").foreach { number =>
      withClue(s"$number: ") {
        found(s"""{"schemaVersion":$number,"blocks":[]}""") shouldBe Seq("json at ")
      }
    }
  }

  it should "say which bracket isn't closed, without the parser's note on the source" in {
    Seq("{\n  \"blocks\": [", "{\n  \"blocks\": [}").foreach { text =>
      val message = PageValidator.validate(text).head.message
      withClue(message) {
        message should (include("line 2, column 13") and not include "Source")
      }
    }
  }

  it should "say where the JSON breaks" in {
    val message = PageValidator.validate("{\n  \"schemaVersion\": 1,\n  oops\n}").head.message
    message should include("line 3")
    message should not include "Source"
  }

  it should "describe a mistake in English, whatever the server's language" in {
    val serverLanguage = Locale.getDefault
    def messageIn(language: Locale): String = {
      Locale.setDefault(language)
      PageValidator.validate(page("""{"type":"content"}""")).head.message
    }
    try messageIn(Locale.GERMAN) shouldBe messageIn(Locale.ENGLISH)
    finally Locale.setDefault(serverLanguage)
  }
}
