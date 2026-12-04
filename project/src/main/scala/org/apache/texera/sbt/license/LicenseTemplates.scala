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
  *  - `ecosystems`: ids of the ecosystems the distribution bundles components of
  *    (`maven`, `pypi`, `npm`), and `hasSources` whether it bundles source components
  *  - `sections`: one per LICENSE heading, in configuration order, each with
  *    `heading`, `headingLines` (wrapped to 80 columns) and `parts`; a part has
  *    `licenseId`, `file` (the full text under licenses/, absent for Apache-2.0),
  *    `subHeading` (absent unless configured), `subHeadingUnderline`, `sources`
  *    and `assets` (`name`, `url`, `paths`) and `lists`, one per ecosystem
  *    (`heading`, `entries`)
  *  - `dependencies`: every bundled third-party component (`gav`, `ecosystem`,
  *    `entry`, `licenseIds`)
  *  - `notices`: NOTICE blocks (`heading`, `text`, `artifacts`), the bundled
  *    components' own first, then configured ones
  *  - every template property set for the distribution
  */
object LicenseTemplates {

  def model(
      config: LicenseConfig,
      resolution: LicenseResolution,
      notices: Seq[NoticeBlock],
      apacheLicense: String,
      projectNotice: String,
      properties: Map[String, String]
  ): JMap[String, AnyRef] = {
    val byLicense: Map[String, Seq[ResolvedDependency]] =
      resolution.dependencies
        .flatMap(r => r.licenses.map(_.id -> r))
        .groupBy(_._1)
        .map { case (id, rs) => id -> rs.map(_._2) }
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
              val deps = byLicense.getOrElse(spec.id, Nil)
              jmap(
                "licenseId" -> spec.id,
                "file" -> spec.file.orNull,
                "subHeading" -> spec.subHeading.orNull,
                "subHeadingUnderline" -> spec.subHeading.map(h => "~" * h.length).orNull,
                "sources" -> jlist(sourcesByLicense.getOrElse(spec.id, Nil).filterNot(_.asset).map {
                  s =>
                    jmap("name" -> s.name, "url" -> s.url, "paths" -> jlist(s.paths))
                }),
                "assets" -> jlist(sourcesByLicense.getOrElse(spec.id, Nil).filter(_.asset).map {
                  s =>
                    jmap("name" -> s.name, "url" -> s.url, "paths" -> jlist(s.paths))
                }),
                "lists" -> jlist(Ecosystem.all.flatMap { eco =>
                  val entries = deps
                    .filter(_.dependency.ecosystem == eco)
                    .map(_.dependency.entry)
                    .distinct
                    .sorted
                  if (entries.isEmpty) None
                  else Some(jmap("heading" -> eco.listHeading, "entries" -> jlist(entries)))
                })
              )
            })
          )
      }
    val dependencies =
      resolution.dependencies.sortBy(r => (r.dependency.ecosystem.id, r.dependency.entry)).map {
        r =>
          jmap(
            "gav" -> r.dependency.gav.toString,
            "ecosystem" -> r.dependency.ecosystem.id,
            "entry" -> r.dependency.entry,
            "licenseIds" -> jlist(r.licenses.map(_.id))
          )
      }
    val allNotices = notices ++ resolution.notices.map(n => NoticeBlock(n.heading, n.text, Nil))
    val base = Map[String, AnyRef](
      "apacheLicense" -> apacheLicense,
      "projectNotice" -> projectNotice,
      "ecosystems" -> jlist(
        Ecosystem.all
          .filter(e => resolution.dependencies.exists(_.dependency.ecosystem == e))
          .map(_.id)
      ),
      "hasSources" -> java.lang.Boolean.valueOf(resolution.sources.nonEmpty),
      "sections" -> jlist(sections),
      "dependencies" -> jlist(dependencies),
      "notices" -> jlist(allNotices.map { n =>
        jmap("heading" -> n.heading, "text" -> n.text, "artifacts" -> jlist(n.labels))
      })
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
