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

import com.fasterxml.jackson.core.{JacksonException, JsonParser}
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.networknt.schema.path.PathType
import com.networknt.schema.{
  Error => SchemaError,
  Schema,
  SchemaRegistry,
  SchemaRegistryConfig,
  SpecificationVersion
}

import java.nio.charset.StandardCharsets
import java.util.Locale
import scala.jdk.CollectionConverters._

/**
  * One mistake in a page: a JSON pointer to it (`""` for the whole page), the schema keyword it
  * breaks, and a message for the admin.
  */
final case class PageError(path: String, keyword: String, message: String)

/** Checks a configurable page against `pages/page.schema.json` before it is stored. */
object PageValidator {

  /** The most a page may take, in UTF-8 bytes. */
  val MaxBytes: Int = 256 * 1024

  // Jackson would otherwise ignore what follows the first value, and all but the last of the fields
  // with the same name.
  private val mapper = new ObjectMapper()
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)

  private val schemaJson: JsonNode = mapper.readTree(PageDefaults.resource("page.schema.json"))

  private val schema: Schema = SchemaRegistry
    .withDefaultDialect(
      SpecificationVersion.DRAFT_7,
      (builder: SchemaRegistry.Builder) =>
        builder.schemaRegistryConfig(
          new SchemaRegistryConfig.Builder()
            .pathType(PathType.JSON_POINTER)
            .locale(Locale.ENGLISH) // The default is the server's language.
            .build()
        ): Unit
    )
    .getSchema(schemaJson)

  /** Every mistake in `text`; empty when the page is valid. */
  def validate(text: String): Seq[PageError] = {
    val bytes = text.getBytes(StandardCharsets.UTF_8).length
    if (bytes > MaxBytes)
      Seq(PageError("", "maxBytes", s"The page is $bytes bytes; the most is $MaxBytes."))
    else
      try {
        val page = mapper.readTree(text)
        if (page.isMissingNode) Seq(PageError("", "json", "The page is empty."))
        else schemaErrors(page)
      } catch {
        case e: JacksonException => Seq(PageError("", "json", jsonMessage(e)))
        // For a number like 1e309 the schema library throws this, and for a larger one Jackson does.
        case _: NumberFormatException =>
          Seq(PageError("", "json", "A number in the page is too large."))
      }
  }

  // getMessage also carries a note that the source text is hidden; the admin needs only the place.
  // For a bracket that isn't closed, the message itself has the same note with the bracket's place.
  private def jsonMessage(e: JacksonException): String = {
    val where = Option(e.getLocation).map(l => s" (line ${l.getLineNr}, column ${l.getColumnNr})")
    val bracket = """\[Source: [^;]*; line: (\d+), column: (\d+)\]"""
    e.getOriginalMessage.replaceAll(bracket, "line $1, column $2") + where.getOrElse("")
  }

  // `block` is a oneOf with a branch per type, so a mistake in one block is reported once by every
  // branch. These are the types in branch order, to keep only the errors of the block's own branch.
  private val branchTypes: IndexedSeq[String] =
    schemaJson
      .at("/definitions/block/oneOf")
      .elements()
      .asScala
      .map { branch =>
        val definition = branch.get("$ref").asText().stripPrefix("#")
        schemaJson.at(s"$definition/properties/type/const").asText()
      }
      .toIndexedSeq

  private val Branch = """.*/blocks/items/\$ref/oneOf/(\d+)/.*""".r
  private val Block = """^(/blocks/\d+)(?:/.*)?$""".r

  private def schemaErrors(page: JsonNode): Seq[PageError] = {
    val (specific, rest) = schema.validate(page).asScala.toSeq.partition { error =>
      (error.getEvaluationPath.toString, error.getInstanceLocation.toString) match {
        case (Branch(i), Block(block)) =>
          branchTypes(i.toInt) == page.at(s"$block/type").asText()
        // The oneOf itself says only that no branch matched; another error always says why.
        case (path, _) => !path.endsWith("/blocks/items/$ref/oneOf")
      }
    }
    // Leaving errors out must never make an invalid page look valid.
    (if (specific.nonEmpty) specific else rest)
      .map(e => PageError(e.getInstanceLocation.toString, e.getKeyword, message(e)))
  }

  // A pattern's own message is the regular expression, so say what the field's description allows.
  private def message(error: SchemaError): String = {
    val description =
      if (error.getKeyword != "pattern") ""
      else {
        val pattern = error.getSchemaLocation.getFragment.toString
        schemaJson.at(s"${pattern.stripSuffix("/pattern")}/description").asText()
      }
    if (description.isEmpty) error.getMessage else s"expected: $description"
  }
}
