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

import com.typesafe.config.{Config, ConfigFactory}

import java.io.File
import java.util.Locale
import java.util.regex.Pattern
import scala.collection.JavaConverters._

/**
  * ASF third-party license category, see https://www.apache.org/legal/resolved.html.
  *
  * Category A may be bundled freely, category B only in binary form, and category X
  * may not be bundled at all.
  */
sealed trait AsfCategory
object AsfCategory {
  case object A extends AsfCategory
  case object B extends AsfCategory
  case object X extends AsfCategory

  def parse(value: String): AsfCategory =
    value.trim.toUpperCase(Locale.ROOT) match {
      case "A" => A
      case "B" => B
      case "X" => X
      case other =>
        throw new IllegalArgumentException(
          s"unknown ASF license category '$other' (expected A, B or X)"
        )
    }
}

/**
  * A canonical license that dependencies are grouped under.
  *
  * @param id         stable identifier, the SPDX id where one exists; overrides refer to it
  * @param category   ASF category
  * @param heading    title of the LICENSE section this license is listed under; licenses
  *                   sharing a heading are listed in one section, each under its own
  *                   `subHeading` (e.g. CDDL 1.0 and CDDL 1.1)
  * @param subHeading optional heading within a shared section
  * @param urls       license URLs, as declared in POMs, that mean this license
  * @param names      license names, as declared in metadata (POM names, SPDX ids,
  *                   Python trove classifiers), that mean this license; only
  *                   consulted when no URL matches
  * @param file       the license's full text in the distribution's licenses/
  *                   directory, cited by its LICENSE section; None only for the
  *                   Apache License, whose text heads the LICENSE itself
  */
final case class LicenseSpec(
    id: String,
    category: AsfCategory,
    heading: String,
    subHeading: Option[String],
    urls: Seq[String],
    names: Seq[String],
    file: Option[String] = None
)

/** A `group:artifact[:version]` pattern; `*` matches any run of characters within one part. */
final case class GavPattern(spec: String) {
  private val parts = spec.split(":", -1)
  require(
    parts.length == 2 || parts.length == 3,
    s"artifact pattern '$spec' must be group:artifact or group:artifact:version"
  )
  private val regex: Pattern = {
    val withVersion = if (parts.length == 2) parts :+ "*" else parts
    Pattern.compile(
      withVersion.map(p => p.split("\\*", -1).map(Pattern.quote).mkString("[^:]*")).mkString(":")
    )
  }

  def matches(gav: Gav): Boolean = regex.matcher(gav.toString).matches()
  override def toString: String = spec
}

/**
  * Replaces what a dependency's POM declares, for POMs that declare no usable license,
  * the wrong one, or one too vague to classify (for example a bare "BSD").
  *
  * @param artifacts the dependencies this override applies to
  * @param license   id of the [[LicenseSpec]] they are distributed under
  * @param reason    why the POM metadata is not used; required so the override can be reviewed
  */
final case class LicenseOverride(artifacts: Seq[GavPattern], license: String, reason: String) {
  def matches(gav: Gav): Boolean = artifacts.exists(_.matches(gav))
}

/**
  * Third-party code or assets inside this project's own content (a jar, the
  * frontend bundle, the Python sources). It is listed whenever that content ships.
  *
  * @param name      the upstream project
  * @param license   id of the [[LicenseSpec]] the code is under
  * @param bundledIn the project's own component that contains the code
  * @param url       the upstream project's home page
  * @param paths     where the code lives in this source tree
  * @param asset     whether it is an asset (icons, logos) rather than code
  */
final case class SourceComponent(
    name: String,
    license: String,
    bundledIn: GavPattern,
    url: String,
    paths: Seq[String],
    asset: Boolean = false
)

/**
  * NOTICE text for components that do not ship it themselves (hyracks'
  * `noticeUrl` overrides): added to the NOTICE whenever a matching component is
  * bundled.
  *
  * @param artifacts the components the text belongs to
  * @param heading   heading of its NOTICE block
  * @param text      the attribution
  */
final case class ConfiguredNotice(artifacts: Seq[GavPattern], heading: String, text: String) {
  def matches(gav: Gav): Boolean = artifacts.exists(_.matches(gav))
}

final case class LicenseConfig(
    licenses: Seq[LicenseSpec],
    overrides: Seq[LicenseOverride],
    sources: Seq[SourceComponent],
    excludes: Seq[GavPattern],
    notices: Seq[ConfiguredNotice] = Nil
) {
  private val byId: Map[String, LicenseSpec] = licenses.map(l => l.id -> l).toMap
  private val byUrl: Map[String, LicenseSpec] =
    licenses.flatMap(l => l.urls.map(u => LicenseConfig.normalizeUrl(u) -> l)).toMap
  private val byName: Map[String, LicenseSpec] =
    licenses.flatMap(l => (l.id +: l.names).map(n => LicenseConfig.normalizeName(n) -> l)).toMap

  validate()

  def license(id: String): Option[LicenseSpec] = byId.get(id)

  /** The canonical license a POM `<license>` entry stands for, matched on URL first, then on name. */
  def lookup(declared: DeclaredLicense): Option[LicenseSpec] =
    declared.url
      .map(LicenseConfig.normalizeUrl)
      .filter(_.nonEmpty)
      .flatMap(byUrl.get)
      .orElse(byName.get(LicenseConfig.normalizeName(declared.name)))

  def isExcluded(gav: Gav): Boolean = excludes.exists(_.matches(gav))

  private def validate(): Unit = {
    def duplicates(keys: Seq[(String, String)]): Seq[String] =
      keys
        .groupBy(_._1)
        .collect { case (k, owners) if owners.map(_._2).distinct.size > 1 => k }
        .toSeq
        .sorted

    val dupIds = licenses.groupBy(_.id).collect { case (id, ls) if ls.size > 1 => id }
    require(dupIds.isEmpty, s"license ids defined more than once: ${dupIds.mkString(", ")}")
    val dupUrls = duplicates(
      licenses.flatMap(l => l.urls.map(u => LicenseConfig.normalizeUrl(u) -> l.id))
    )
    require(
      dupUrls.isEmpty,
      s"license URLs mapped to more than one license: ${dupUrls.mkString(", ")}"
    )
    val dupNames =
      duplicates(
        licenses.flatMap(l => (l.id +: l.names).map(n => LicenseConfig.normalizeName(n) -> l.id))
      )
    require(
      dupNames.isEmpty,
      s"license names mapped to more than one license: ${dupNames.mkString(", ")}"
    )

    val referenced =
      overrides.map(o => o.license -> s"override for ${o.artifacts.mkString(", ")}") ++
        sources.map(s => s.license -> s"source component ${s.name}")
    referenced.foreach {
      case (id, where) => require(byId.contains(id), s"$where refers to unknown license '$id'")
    }
    overrides.foreach(o =>
      require(o.reason.trim.nonEmpty, s"override for ${o.artifacts.mkString(", ")} needs a reason")
    )
  }
}

object LicenseConfig {

  /**
    * Reduces the many spellings of one license URL to a single key: scheme, `www.`,
    * case, trailing slashes and a trailing `.txt`/`.html`/`.htm`/`.php`/`.md` are ignored.
    */
  def normalizeUrl(url: String): String = {
    val lower = url.trim.toLowerCase(Locale.ROOT)
    val noScheme = lower.replaceFirst("^[a-z]+://", "")
    val noWww = noScheme.replaceFirst("^www\\.", "")
    noWww.replaceAll("/+$", "").replaceFirst("\\.(txt|html|htm|php|md)$", "")
  }

  /** License names are compared ignoring case and runs of whitespace. */
  def normalizeName(name: String): String =
    name.trim.replaceAll("\\s+", " ").toLowerCase(Locale.ROOT)

  def load(file: File): LicenseConfig = {
    require(file.isFile, s"license configuration not found: $file")
    parse(ConfigFactory.parseFile(file).resolve())
  }

  def parse(unresolved: Config): LicenseConfig = {
    val config = unresolved.resolve()
    def strings(c: Config, path: String): Seq[String] =
      if (c.hasPath(path)) c.getStringList(path).asScala.toList else Nil
    def optString(c: Config, path: String): Option[String] =
      if (c.hasPath(path)) Some(c.getString(path)) else None
    def objects(path: String): Seq[Config] =
      if (config.hasPath(path)) config.getConfigList(path).asScala.toList else Nil

    LicenseConfig(
      licenses = objects("licenses").map { c =>
        LicenseSpec(
          id = c.getString("id"),
          category = AsfCategory.parse(c.getString("category")),
          heading = c.getString("heading"),
          subHeading = optString(c, "sub-heading"),
          urls = strings(c, "urls"),
          names = strings(c, "names"),
          file = optString(c, "file")
        )
      },
      overrides = objects("overrides").map { c =>
        LicenseOverride(
          artifacts = strings(c, "artifacts").map(GavPattern),
          license = c.getString("license"),
          reason = c.getString("reason")
        )
      },
      sources = objects("sources").map { c =>
        SourceComponent(
          name = c.getString("name"),
          license = c.getString("license"),
          bundledIn = GavPattern(c.getString("bundled-in")),
          url = c.getString("url"),
          paths = strings(c, "paths"),
          asset = optString(c, "kind") match {
            case None | Some("source") => false
            case Some("asset")         => true
            case Some(other) =>
              throw new IllegalArgumentException(
                s"source ${c.getString("name")}: unknown kind '$other' (source or asset)"
              )
          }
        )
      },
      excludes = strings(config, "excludes").map(GavPattern),
      notices = objects("notices").map { c =>
        ConfiguredNotice(
          artifacts = strings(c, "artifacts").map(GavPattern),
          heading = c.getString("heading"),
          text = c.getString("text").trim
        )
      }
    )
  }
}
