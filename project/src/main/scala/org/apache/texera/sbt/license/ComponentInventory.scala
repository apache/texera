// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.texera.sbt.license

import com.typesafe.config.{Config, ConfigException, ConfigFactory, ConfigValueType}

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.Locale
import scala.collection.JavaConverters._

/**
  * Reads the components a non-JVM part of a distribution bundles, as listed by
  * the collectors that run where those packages are installed:
  *
  *  - `bin/licensing/collect_python_components.py` (Python), which writes
  *    `{"ecosystem": "pypi", "components": [{"name", "version", "licenses":
  *    [{"name", "url"?, "expression"?}], "notice"?}]}`;
  *  - the frontend build's `dist/3rdpartylicenses.json` and agent-service's
  *    `bin/collect-licenses.ts` (npm), which write `[{"name", "version",
  *    "license", "notice"?}]`, `license` being an SPDX expression.
  */
object ComponentInventory {

  def read(file: File, ecosystem: Ecosystem): Seq[BundledDependency] = {
    require(file.isFile, s"component inventory not found: $file")
    val text = new String(Files.readAllBytes(file.toPath), StandardCharsets.UTF_8)
    try parse(text, ecosystem)
    catch {
      case e: ConfigException =>
        throw new IllegalArgumentException(
          s"malformed component inventory $file: ${e.getMessage}",
          e
        )
    }
  }

  def parse(json: String, ecosystem: Ecosystem): Seq[BundledDependency] = {
    // typesafe-config reads JSON, but only an object at the root.
    val root = ConfigFactory.parseString(s"""{"root": $json}""")
    val components: Seq[Config] =
      root.getValue("root").valueType match {
        case ConfigValueType.LIST => root.getConfigList("root").asScala.toList
        case ConfigValueType.OBJECT =>
          val inventory = root.getConfig("root")
          if (inventory.hasPath("ecosystem")) {
            val declared = Ecosystem.parse(inventory.getString("ecosystem"))
            require(
              declared == ecosystem,
              s"inventory lists ${declared.id} components, expected ${ecosystem.id}"
            )
          }
          inventory.getConfigList("components").asScala.toList
        case other =>
          throw new IllegalArgumentException(
            s"expected a JSON object or array, found ${other.name.toLowerCase(Locale.ROOT)}"
          )
      }
    components.map(component(_, ecosystem))
  }

  private def component(c: Config, ecosystem: Ecosystem): BundledDependency = {
    val name = normalizeName(c.getString("name"), ecosystem)
    val version = c.getString("version")
    val declared =
      if (c.hasPath("licenses"))
        c.getConfigList("licenses").asScala.toList.map { l =>
          DeclaredLicense(
            l.getString("name"),
            if (l.hasPath("url")) Some(l.getString("url")) else None,
            l.hasPath("expression") && l.getBoolean("expression")
          )
        }
      else if (c.hasPath("license") && c.getValue("license").valueType == ConfigValueType.STRING)
        Seq(DeclaredLicense(c.getString("license"), None, expression = true))
      else Nil
    BundledDependency(
      Gav(ecosystem.id, name, version),
      ecosystem,
      ecosystem.entry(name, version),
      declared.filterNot(d => d.name.trim.isEmpty || d.name.trim.equalsIgnoreCase("UNKNOWN")),
      notice =
        Some(c).filter(_.hasPath("notice")).map(_.getString("notice")).map(clean).filter(_.nonEmpty)
    )
  }

  /** Python names compare case-insensitively with runs of `-_.` equal (PEP 503); list them that way. */
  def normalizeName(name: String, ecosystem: Ecosystem): String =
    ecosystem match {
      case Ecosystem.PyPI => name.replaceAll("[-_.]+", "-").toLowerCase(Locale.ROOT)
      case _              => name
    }

  private def clean(text: String): String =
    NoticeCollector.pythonStrip(text.replace("\r\n", "\n").replace("\r", "\n"))
}
