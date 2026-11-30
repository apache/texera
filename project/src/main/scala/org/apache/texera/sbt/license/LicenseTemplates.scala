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

import freemarker.template.{Configuration, TemplateExceptionHandler}

import java.io.{File, StringWriter}
import java.nio.charset.StandardCharsets
import java.util.{Map => JMap}
import scala.collection.JavaConverters._

/**
  * Renders FreeMarker templates over a resolved distribution, as the hyracks
  * license-automation-plugin does. Templates see plain maps and lists:
  *
  *  - `apacheLicense`: the Apache License 2.0 text from the root LICENSE
  *  - `projectNotice`: the root NOTICE
  *  - `sections`: one per LICENSE heading, in configuration order, each with
  *    `heading`, `headingLines` (wrapped to 80 columns) and `parts`; a part has
  *    `licenseId`, `subHeading` (absent unless configured), `subHeadingUnderline`,
  *    `sources` (`name`, `url`, `paths`) and `jars` (file names, sorted)
  *  - `dependencies`: every bundled third-party jar (`gav`, `jarName`, `path`, `licenseId`)
  *  - `notices`: embedded NOTICE blocks (`heading`, `text`, `artifacts`)
  *  - `extraNotices`: texts of extra NOTICE files, trailing whitespace removed
  *  - every template property set on the project
  */
object LicenseTemplates {

  def model(
      config: LicenseConfig,
      resolution: LicenseResolution,
      notices: Seq[NoticeBlock],
      apacheLicense: String,
      projectNotice: String,
      extraNotices: Seq[String],
      properties: Map[String, String]
  ): JMap[String, AnyRef] = {
    val byLicense = resolution.dependencies.groupBy(_.license.id)
    val sourcesByLicense = resolution.sources.groupBy(_.license)
    val sections = config.licenses
      .filter(l => byLicense.contains(l.id) || sourcesByLicense.contains(l.id))
      .groupBy(_.heading)
      .toSeq
      .sortBy { case (_, specs) => config.licenses.indexOf(specs.head) }
      .map {
        case (heading, specs) =>
          jmap(
            "heading" -> heading,
            "headingLines" -> jlist(wrap(heading, 80)),
            "parts" -> jlist(specs.map { spec =>
              jmap(
                "licenseId" -> spec.id,
                "subHeading" -> spec.subHeading.orNull,
                "subHeadingUnderline" -> spec.subHeading.map(h => "~" * h.length).orNull,
                "sources" -> jlist(sourcesByLicense.getOrElse(spec.id, Nil).map { s =>
                  jmap("name" -> s.name, "url" -> s.url, "paths" -> jlist(s.paths))
                }),
                "jars" -> jlist(
                  byLicense.getOrElse(spec.id, Nil).map(_.dependency.jarName).distinct.sorted
                )
              )
            })
          )
      }
    val dependencies = resolution.dependencies.sortBy(_.dependency.jarName).map { r =>
      jmap(
        "gav" -> r.dependency.gav.toString,
        "jarName" -> r.dependency.jarName,
        "path" -> r.dependency.path,
        "licenseId" -> r.license.id
      )
    }
    val base = Map[String, AnyRef](
      "apacheLicense" -> apacheLicense,
      "projectNotice" -> projectNotice,
      "sections" -> jlist(sections),
      "dependencies" -> jlist(dependencies),
      "notices" -> jlist(notices.map { n =>
        jmap("heading" -> n.heading, "text" -> n.text, "artifacts" -> jlist(n.labels))
      }),
      "extraNotices" -> jlist(extraNotices)
    )
    (properties ++ base).asJava
  }

  def render(templateDirectory: File, template: String, model: JMap[String, AnyRef]): String = {
    val cfg = new Configuration(Configuration.VERSION_2_3_34)
    cfg.setDirectoryForTemplateLoading(templateDirectory)
    cfg.setDefaultEncoding(StandardCharsets.UTF_8.name)
    cfg.setTemplateExceptionHandler(TemplateExceptionHandler.RETHROW_HANDLER)
    cfg.setLogTemplateExceptions(false)
    val out = new StringWriter()
    cfg.getTemplate(template).process(model, out)
    out.toString
  }

  /** Greedy word wrap; a word longer than the width gets a line of its own. */
  def wrap(text: String, width: Int): Seq[String] =
    text.split("\\s+").filter(_.nonEmpty).foldLeft(Vector.empty[String]) {
      case (lines, word) if lines.nonEmpty && lines.last.length + 1 + word.length <= width =>
        lines.init :+ (lines.last + " " + word)
      case (lines, word) => lines :+ word
    }

  private def jmap(entries: (String, AnyRef)*): JMap[String, AnyRef] =
    entries.filter(_._2 != null).toMap.asJava
  private def jlist(items: Seq[AnyRef]): java.util.List[AnyRef] = items.asJava
}
