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

package org.apache.texera.amber.operator.huggingFace.codegen

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.texera.amber.operator.huggingFace.codegen.HuggingFaceCodegenFixtures.textContext
import org.apache.texera.amber.util.PythonTestSupport.{
  configuredPython,
  copyScriptResource,
  withProbe
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Path
import scala.jdk.CollectionConverters._

/**
  * Executes the *generated* response parser instead of matching its source text.
  *
  * Every other Hugging Face spec asserts on the emitted Python as a string, so a
  * parser that raises at runtime still passes them (review feedback on #8617).
  * This spec renders the operator, lifts `_parse_response` and its helpers out of
  * the result, and runs them under a real interpreter against the response shapes
  * providers actually return — valid, empty, missing, null and wrong-typed.
  *
  * The contract asserted here: `_parse_response` always returns a string and
  * never raises, because an uncaught exception is caught by the per-row handler
  * and replaces the cell with "Request failed" instead of the raw body.
  */
class HuggingFaceParseBehaviorSpec extends AnyFlatSpec with Matchers {

  private val mapper = new ObjectMapper()

  private lazy val pythonExe: Option[String] = configuredPython()

  private lazy val probe: Path =
    copyScriptResource(getClass.getResourceAsStream("/python/hf_parse_probe.py"), "hf_parse_probe")

  /**
    * Runs the generated parser for `task` over `bodies`; returns the probe's result for each.
    * With `stubFetch`, the network fetch is replaced by a recorder (see the probe).
    */
  private def runProbe(
      codegen: TaskCodegen,
      task: String,
      bodies: Seq[String],
      stubFetch: Boolean
  ): Seq[JsonNode] = {
    val exe = pythonExe.getOrElse(cancel("no python interpreter available to run the probe"))
    val request = mapper.createObjectNode()
    request.put("source", HuggingFaceCodegenBase.render(textContext.copy(task = task), codegen))
    request.put("task", task)
    request.put("stubFetch", stubFetch)
    val arr = request.putArray("bodies")
    bodies.foreach(b => arr.add(mapper.readTree(b)))

    withProbe(exe, probe, "hf_parse_probe", 60, mapper.writeValueAsBytes(request)) {
      (exitCode, out, err) =>
        withClue(s"probe stderr: $err\nprobe stdout: $out\n") { exitCode shouldBe 0 }
        mapper.readTree(out).get("results").elements().asScala.toSeq
    }
  }

  /** Runs the generated parser for `task` over `bodies`; returns one outcome each. */
  private def parseAll(codegen: TaskCodegen, task: String, bodies: Seq[String]): Seq[String] =
    runProbe(codegen, task, bodies, stubFetch = false).map(outcome)

  /** One probe result as an outcome string. */
  private def outcome(n: JsonNode): String =
    if (n.has("raised")) s"RAISED:${n.get("raised").asText()}"
    else if (n.get("value").isNull) "RETURNED_NONE"
    else if (!n.get("value").isTextual) s"NON_STRING:${n.get("value").getNodeType}"
    else n.get("value").asText()

  /** The URLs the parser asked the stubbed fetch for, as JSON text. */
  private def fetched(n: JsonNode): Seq[String] =
    n.get("fetched").elements().asScala.map(_.toString).toSeq

  /** Shapes seen from providers: valid, empty, missing, null and wrong-typed. */
  private val malformed = Seq(
    """{"choices": []}""",
    """{"choices": [null]}""",
    """{"choices": [{"message": null}]}""",
    """{"choices": "bad"}""",
    """{"choices": {"a": 1}}""",
    """{"choices": [42]}""",
    """{"choices": [{"message": {}}]}""",
    """{"choices": [{"message": {"content": null}}]}""",
    """{"choices": [{"message": {"content": 42}}]}""",
    """{"choices": [{"no_message": true}]}""",
    """{}""",
    """[]"""
  )

  // Every codegen that decodes a chat response. ImageTaskCodegen's extractions were
  // added here by #8634, the follow-up that routed them through the shared helper.
  private val cases = Seq(
    (TextGenCodegen: TaskCodegen, "text-generation"),
    (QaRankingCodegen, "question-answering"),
    (QaRankingCodegen, "table-question-answering"),
    (QaRankingCodegen, "zero-shot-classification"),
    (QaRankingCodegen, "sentence-similarity"),
    (QaRankingCodegen, "text-ranking"),
    (ImageTaskCodegen, "visual-question-answering"),
    (ImageTaskCodegen, "document-question-answering"),
    (ImageTaskCodegen, "zero-shot-image-classification"),
    (ImageTaskCodegen, "image-text-to-text"),
    (ImageTaskCodegen, "image-to-text")
  )

  "The generated parser" should "return the raw body, never raise, on malformed chat responses" in {
    cases.foreach {
      case (codegen, task) =>
        val outcomes = parseAll(codegen, task, malformed)
        outcomes.zip(malformed).foreach {
          case (outcome, input) =>
            withClue(s"task=$task body=$input ") {
              outcome should not startWith "RAISED:"
              outcome should not be "RETURNED_NONE"
              outcome should not startWith "NON_STRING:"
              // Pin the actual fallback, not merely "some string": the parser must
              // hand back the body it was given, serialized.
              mapper.readTree(outcome) shouldBe mapper.readTree(input)
            }
        }
    }
  }

  it should "return the assistant text for a well-formed chat response" in {
    val body = """{"choices": [{"message": {"content": "the answer"}}]}"""
    cases.foreach {
      case (codegen, task) =>
        withClue(s"task=$task ") {
          parseAll(codegen, task, Seq(body)) shouldBe Seq("the answer")
        }
    }
  }

  it should "join a content list returned as parts" in {
    val body =
      """{"choices": [{"message": {"content": [{"type": "text", "text": "a "},
        |{"type": "text", "text": "b"}]}}]}""".stripMargin.replace("\n", "")
    parseAll(TextGenCodegen, "text-generation", Seq(body)) shouldBe Seq("a b")
  }

  it should "keep the native hf-inference shapes working" in {
    parseAll(QaRankingCodegen, "question-answering", Seq("""{"answer": "Ada"}""")) shouldBe
      Seq("Ada")
    parseAll(QaRankingCodegen, "text-ranking", Seq("""[{"index": 0}]""")) shouldBe
      Seq("""[{"index": 0}]""")
    parseAll(ImageTaskCodegen, "visual-question-answering", Seq("""{"answer": "blue"}""")) shouldBe
      Seq("blue")
    parseAll(ImageTaskCodegen, "image-to-text", Seq("""{"md_results": "# doc"}""")) shouldBe
      Seq("# doc")
    // A list carrying generated_text is a success path for the image codegens and
    // an unrecognised shape for the text ones, so it is asserted per task rather
    // than with the malformed shapes above.
    parseAll(ImageTaskCodegen, "image-to-text", Seq("""[{"generated_text": "x"}]""")) shouldBe
      Seq("x")
    parseAll(TextGenCodegen, "text-generation", Seq("""[{"generated_text": "x"}]""")) shouldBe
      Seq("""[{"generated_text": "x"}]""")
  }

  // #8886: image-to-image handed images[0].url and data[0].url to the fetch unchecked,
  // while the output and outputs branches beside them only fetch an http string.
  private val imageToImageBadUrls = Seq(
    """{"images": [{"url": null}]}""",
    """{"images": [{"url": 7}]}""",
    """{"images": [{"url": "ftp://example.com/a.png"}]}""",
    """{"images": {"a": 1}}""",
    """{"data": [{"url": null}]}""",
    """{"data": [{"url": 7}]}""",
    """{"data": [{"url": "ftp://example.com/a.png"}]}"""
  )

  it should "fetch no image-to-image url that is not an http string" in {
    val results =
      runProbe(ImageTaskCodegen, "image-to-image", imageToImageBadUrls, stubFetch = true)
    results.zip(imageToImageBadUrls).foreach {
      case (result, input) =>
        withClue(s"body=$input ") {
          fetched(result) shouldBe empty
          mapper.readTree(outcome(result)) shouldBe mapper.readTree(input)
        }
    }
  }

  it should "still fetch an image-to-image url that is an http string, from each shape" in {
    val url = "https://example.com/a.png"
    val bodies = Seq(
      s"""{"output": "$url"}""",
      s"""{"images": [{"url": "$url"}]}""",
      s"""{"data": {"outputs": ["$url"]}}""",
      s"""{"data": [{"url": "$url"}]}"""
    )
    runProbe(ImageTaskCodegen, "image-to-image", bodies, stubFetch = true).zip(bodies).foreach {
      case (result, input) =>
        withClue(s"body=$input ") {
          fetched(result) shouldBe Seq(s""""$url"""")
          // the stub answers every fetch with the PNG body "png"
          outcome(result) shouldBe "data:image/png;base64,cG5n"
        }
    }
  }
}
