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

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.texera.amber.operator.huggingFace.codegen.HuggingFaceCodegenFixtures.textContext
import org.apache.texera.amber.util.PythonTestSupport.{
  configuredPython,
  copyScriptResource,
  withProbe
}
import org.scalatest.OptionValues
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Path
import scala.jdk.CollectionConverters._

/**
  * Executes the *generated* provider lookup and request loop to verify provider
  * routing (#9723) and working-provider caching across rows (#7202).
  *
  * The probe stubs only `requests`, so nothing reaches the network.
  */
class HuggingFaceProviderRouteBehaviorSpec extends AnyFlatSpec with Matchers with OptionValues {

  private case class RowOutcome(
      posts: Seq[(String, String)],
      status: Option[Int],
      summary: Option[String]
  )

  private val mapper = new ObjectMapper()

  private val model = "openai/gpt-oss-20b"

  private val routerChat = "https://router.huggingface.co/v1/chat/completions"
  private val cerebrasChat = "https://router.huggingface.co/cerebras/v1/chat/completions"
  private val sambanovaChat = "https://router.huggingface.co/sambanova/v1/chat/completions"
  private val groqChat = "https://router.huggingface.co/groq/openai/v1/chat/completions"

  private lazy val probe: Path =
    copyScriptResource(
      getClass.getResourceAsStream("/python/hf_provider_route_probe.py"),
      "hf_provider_route_probe"
    )

  /** Runs `rows` sequentially on one operator instance with the given Hub reply. */
  private def runRows(task: String, hub: String, rows: Seq[String]): Seq[RowOutcome] = {
    val exe =
      configuredPython().getOrElse(cancel("no python interpreter available to run the probe"))
    val request = mapper.createObjectNode()
    request.put(
      "source",
      HuggingFaceCodegenBase.render(textContext.copy(modelId = model), TextGenCodegen)
    )
    request.put("model", model)
    val c = request.putArray("cases").addObject()
    c.put("task", task)
    c.set("hub", mapper.readTree(hub))
    val rowArray = c.putArray("rows")
    rows.foreach(r => rowArray.add(mapper.readTree(r)))

    withProbe(exe, probe, "hf_provider_route_probe", 60, mapper.writeValueAsBytes(request)) {
      (exitCode, out, err) =>
        withClue(s"probe stderr: $err\nprobe stdout: $out\n") { exitCode shouldBe 0 }
        mapper
          .readTree(out)
          .get("results")
          .get(0)
          .get("rows")
          .elements()
          .asScala
          .map { row =>
            val rowPosts = row
              .get("posts")
              .elements()
              .asScala
              .map(p => (p.get("url").asText(), p.get("model").asText()))
              .toSeq
            val statusNode = row.get("status")
            val summaryNode = row.get("summary")
            RowOutcome(
              posts = rowPosts,
              status = if (statusNode.isNull) None else Some(statusNode.asInt()),
              summary = if (summaryNode.isNull) None else Some(summaryNode.asText())
            )
          }
          .toSeq
    }
  }

  /** Runs one row for `task` with the given Hub reply; returns the (url, model) posted. */
  private def posts(task: String, hub: String): Seq[(String, String)] =
    runRows(task, hub, Seq("{}")).head.posts

  // The exact Hub reply quoted in the issue.
  private val emptyMapping = """{"status": 200, "body": {"inferenceProviderMapping": {}}}"""

  private val threeProviders =
    """{"status": 200, "body": {"inferenceProviderMapping": {
      |"cerebras": {"status": "live", "providerId": "m-cerebras"},
      |"sambanova": {"status": "live", "providerId": "m-sambanova"},
      |"groq": {"status": "live", "providerId": "m-groq"}
      |}}}""".stripMargin

  "The generated request loop" should "send text generation to the router's chat route when the Hub lists no provider" in {
    posts("text-generation", emptyMapping) shouldBe Seq((routerChat, model))
  }

  it should "send text generation to the router's chat route when the Hub lookup fails" in {
    posts("text-generation", """{"status": 500}""") shouldBe Seq((routerChat, model))
    posts("text-generation", """{"raise": true}""") shouldBe Seq((routerChat, model))
  }

  it should "keep a live provider from the Hub on its own route and model name" in {
    val live =
      """{"status": 200, "body": {"inferenceProviderMapping":
        |{"cerebras": {"status": "live", "providerId": "gpt-oss-20b"}}}}""".stripMargin
    posts("text-generation", live) shouldBe
      Seq(("https://router.huggingface.co/cerebras/v1/chat/completions", "gpt-oss-20b"))
    posts("image-text-to-text", live) shouldBe
      Seq(("https://router.huggingface.co/cerebras/v1/chat/completions", "gpt-oss-20b"))
  }

  it should "send image-text-to-text to the router's chat route when lookup is empty or fails" in {
    // Shares the chat branch with text-generation, and hf-inference serves no
    // image-text-to-text models either, so it uses the same router fallback.
    posts("image-text-to-text", emptyMapping) shouldBe Seq((routerChat, model))
    posts("image-text-to-text", """{"status": 500}""") shouldBe Seq((routerChat, model))
    posts("image-text-to-text", """{"raise": true}""") shouldBe Seq((routerChat, model))
  }

  it should "keep the hf-inference fallback for pipeline tasks" in {
    // Only text-generation and image-text-to-text move to the router's chat
    // route; pipeline tasks have no chat payload, so they still post to
    // hf-inference with the model in the path.
    posts("question-answering", emptyMapping) shouldBe
      Seq((s"https://router.huggingface.co/hf-inference/models/$model", ""))
  }

  it should "remember the working provider instead of re-probing a dead one on subsequent rows" in {
    val outcomes = runRows(
      "text-generation",
      threeProviders,
      Seq(
        """{"cerebras": {"status": 503}, "sambanova": {"status": 200}}""",
        """{"cerebras": {"status": 503}, "sambanova": {"status": 200}}""",
        """{"cerebras": {"status": 200}, "sambanova": {"status": 200}}"""
      )
    )
    outcomes(0) shouldBe RowOutcome(
      Seq((cerebrasChat, "m-cerebras"), (sambanovaChat, "m-sambanova")),
      Some(200),
      None
    )
    outcomes(1) shouldBe RowOutcome(Seq((sambanovaChat, "m-sambanova")), Some(200), None)
    outcomes(2) shouldBe RowOutcome(Seq((sambanovaChat, "m-sambanova")), Some(200), None)
  }

  it should "fall back to the remaining providers and cache the new winner when the remembered provider fails" in {
    val outcomes = runRows(
      "text-generation",
      threeProviders,
      Seq(
        """{"cerebras": {"raise": true}, "sambanova": {"status": 200}}""",
        """{"cerebras": {"raise": true}, "sambanova": {"status": 200}}""",
        """{"sambanova": {"status": 503}, "cerebras": {"status": 503}, "groq": {"status": 200}}""",
        """{"cerebras": {"status": 503}, "sambanova": {"status": 503}, "groq": {"status": 200}}"""
      )
    )
    outcomes(0) shouldBe RowOutcome(
      Seq((cerebrasChat, "m-cerebras"), (sambanovaChat, "m-sambanova")),
      Some(200),
      None
    )
    outcomes(1) shouldBe RowOutcome(Seq((sambanovaChat, "m-sambanova")), Some(200), None)
    outcomes(2) shouldBe RowOutcome(
      Seq((sambanovaChat, "m-sambanova"), (cerebrasChat, "m-cerebras"), (groqChat, "m-groq")),
      Some(200),
      None
    )
    outcomes(3) shouldBe RowOutcome(Seq((groqChat, "m-groq")), Some(200), None)
  }

  it should "switch back to a cheaper provider when the remembered provider raises and the cheaper one recovers" in {
    val outcomes = runRows(
      "text-generation",
      threeProviders,
      Seq(
        """{"cerebras": {"status": 503}, "sambanova": {"status": 200}}""",
        """{"sambanova": {"raise": true}, "cerebras": {"status": 200}}""",
        """{"cerebras": {"status": 200}, "sambanova": {"status": 200}}"""
      )
    )
    outcomes(0).posts shouldBe Seq((cerebrasChat, "m-cerebras"), (sambanovaChat, "m-sambanova"))
    outcomes(1) shouldBe RowOutcome(
      Seq((sambanovaChat, "m-sambanova"), (cerebrasChat, "m-cerebras")),
      Some(200),
      None
    )
    outcomes(2) shouldBe RowOutcome(Seq((cerebrasChat, "m-cerebras")), Some(200), None)
  }

  it should "clear the remembered provider after a non-retryable error or total failure" in {
    val nonRetryable = runRows(
      "text-generation",
      threeProviders,
      Seq(
        """{"cerebras": {"status": 503}, "sambanova": {"status": 200}}""",
        """{"sambanova": {"status": 500}, "cerebras": {"status": 200}}""",
        """{"cerebras": {"status": 200}, "sambanova": {"status": 500}}"""
      )
    )
    nonRetryable(1).posts shouldBe Seq((sambanovaChat, "m-sambanova"))
    nonRetryable(1).status shouldBe Some(500)
    nonRetryable(1).summary.value should include("sambanova: HTTP 500")
    nonRetryable(2) shouldBe RowOutcome(Seq((cerebrasChat, "m-cerebras")), Some(200), None)

    val allFailed = runRows(
      "text-generation",
      threeProviders,
      Seq(
        """{"cerebras": {"status": 503}, "sambanova": {"status": 200}}""",
        """{"sambanova": {"raise": true}, "cerebras": {"status": 503}, "groq": {"status": 503}}""",
        """{"cerebras": {"status": 200}, "sambanova": {"status": 200}}"""
      )
    )
    allFailed(1).posts shouldBe
      Seq((sambanovaChat, "m-sambanova"), (cerebrasChat, "m-cerebras"), (groqChat, "m-groq"))
    allFailed(1).status shouldBe Some(503)
    allFailed(1).summary.value should (
      include("sambanova: ConnectionError") and
        include("cerebras: HTTP 503") and
        include("groq: HTTP 503")
    )
    allFailed(2) shouldBe RowOutcome(Seq((cerebrasChat, "m-cerebras")), Some(200), None)
  }
}
