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

import sbt._
import sbt.Keys._
import sbt.complete.DefaultParsers._
import sbt.plugins.JvmPlugin

/** A component inventory written by a collector (see [[ComponentInventory]]). */
final case class LicenseInventory(ecosystem: Ecosystem, file: File)

/**
  * A release artifact (a Docker image) whose LICENSE and NOTICE are assembled
  * from everything it bundles.
  *
  * @param description names the artifact in its LICENSE, e.g. "the computing-unit-master Docker image"
  * @param inventories components of other ecosystems it bundles, as collected where they are installed
  * @param ownContent  this project's own non-jar content it ships (e.g.
  *                    `org.apache.texera:frontend`), so the third-party sources
  *                    configured as bundled in that content are listed
  * @param includeDist whether it ships the defining project's Java distribution
  * @param properties  template properties for this artifact, e.g. `npmLocation`
  */
final case class LicenseArtifact(
    description: String,
    inventories: Seq[LicenseInventory] = Nil,
    ownContent: Seq[String] = Nil,
    includeDist: Boolean = true,
    properties: Map[String, String] = Map.empty
)

/**
  * Assembles the LICENSE and NOTICE of release artifacts that combine a Java
  * distribution with Python or npm packages, or ship only the latter. Enabled on
  * every project, the root included (for artifacts without a Java distribution).
  */
object LicenseAssemblyPlugin extends AutoPlugin {

  override def requires: Plugins = JvmPlugin
  override def trigger: PluginTrigger = allRequirements

  object autoImport {
    val licenseConfigFile = settingKey[File](
      "HOCON file with the canonical licenses, overrides, source components, notices and excludes."
    )
    val licenseTemplateDirectory = settingKey[File]("Directory holding the FreeMarker templates.")
    val licenseTemplates = settingKey[Seq[(String, String)]](
      "Templates to render, as (template path in licenseTemplateDirectory, output file name)."
    )
    val licenseTemplateProperties =
      settingKey[Map[String, String]]("Extra string values made available to the templates.")
    val licenseOutputDirectory = settingKey[File]("Where the generated files are written.")
    val licenseBundledDependencies = taskKey[(Seq[BundledDependency], Seq[String])](
      "Managed dependencies bundled under the dist's lib/, and paths of bundled jars that are not managed."
    )
    val licenseArtifacts = settingKey[Map[String, LicenseArtifact]](
      "Release artifacts whose LICENSE and NOTICE licenseAssemble writes, by name."
    )
    val licenseAssemble = inputKey[Seq[File]](
      "Writes the LICENSE and NOTICE of the named release artifacts (all, if none named) under " +
        "licenseOutputDirectory/<name>/; fails if a bundled component's license is unresolved."
    )
    val licenseCheckInventory = inputKey[Unit](
      "licenseCheckInventory <ecosystem> <file>: fails if a component in the inventory has an unresolved license."
    )

    val LicenseArtifact = org.apache.texera.sbt.license.LicenseArtifact
    val LicenseInventory = org.apache.texera.sbt.license.LicenseInventory
    val LicenseEcosystem = org.apache.texera.sbt.license.Ecosystem
  }
  import autoImport._

  override def projectSettings: Seq[Setting[_]] =
    Seq(
      licenseConfigFile := (LocalRootProject / baseDirectory).value / "project" / "licensing" / "licenses.conf",
      licenseTemplateDirectory := (LocalRootProject / baseDirectory).value / "project" / "licensing" / "templates",
      licenseTemplates := Seq("LICENSE-binary.ftl" -> "LICENSE", "NOTICE-binary.ftl" -> "NOTICE"),
      licenseTemplateProperties := Map.empty,
      licenseOutputDirectory := target.value / "license",
      licenseBundledDependencies := ((Nil, Nil)),
      licenseArtifacts := Map.empty,
      // The root aggregates every module; these act on the project they are run in.
      licenseAssemble / aggregate := false,
      licenseCheckInventory / aggregate := false,
      licenseAssemble := {
        val names = spaceDelimited("<artifact>").parsed
        val artifacts = licenseArtifacts.value
        val unknown = names.filterNot(artifacts.contains)
        if (unknown.nonEmpty)
          throw new MessageOnlyException(
            s"${name.value} defines no license artifact ${unknown.mkString(", ")}; " +
              s"it defines: ${artifacts.keys.toSeq.sorted.mkString(", ")}"
          )
        val root = (LocalRootProject / baseDirectory).value
        val (dist, distUnidentified) = licenseBundledDependencies.value
        val selected =
          if (names.isEmpty) artifacts.toSeq.sortBy(_._1) else names.map(n => n -> artifacts(n))
        selected.flatMap {
          case (artifactName, artifact) =>
            val fromInventories = artifact.inventories.flatMap { inv =>
              val file = if (inv.file.isAbsolute) inv.file else root / inv.file.getPath
              ComponentInventory.read(file, inv.ecosystem)
            }
            val own = artifact.ownContent.map { spec =>
              val Array(group, artifactId) = spec.split(":", 2)
              BundledDependency(Gav(group, artifactId, ""), Ecosystem.Maven, spec, Nil)
            }
            val bundled = (if (artifact.includeDist) dist else Nil) ++ fromInventories ++ own
            generate(
              artifactName,
              bundled,
              if (artifact.includeDist) distUnidentified else Nil,
              licenseTemplateProperties.value ++ artifact.properties + ("distribution" -> artifact.description),
              licenseConfigFile.value,
              licenseTemplateDirectory.value,
              licenseTemplates.value,
              root,
              licenseOutputDirectory.value / artifactName,
              streams.value.log
            )
        }
      },
      licenseCheckInventory := {
        val args = spaceDelimited("<ecosystem> <file>").parsed
        if (args.size != 2)
          throw new MessageOnlyException(
            "usage: licenseCheckInventory <maven|pypi|npm> <inventory file>"
          )
        val file = new File(args(1))
        val ecosystem = Ecosystem.parse(args.head)
        val config = LicenseConfig.load(licenseConfigFile.value)
        val resolution = LicenseResolver.resolve(config, ComponentInventory.read(file, ecosystem))
        report(resolution, licenseConfigFile.value, file.getName, streams.value.log)
        checkLicenseTexts(
          resolution,
          config,
          licenseConfigFile.value,
          (LocalRootProject / baseDirectory).value,
          file.getName
        )
      }
    )

  /**
    * Resolves `bundled`, fails on unresolved licenses or missing license texts, and
    * renders the templates into `outDir`.
    */
  def generate(
      label: String,
      bundled: Seq[BundledDependency],
      unidentified: Seq[String],
      properties: Map[String, String],
      configFile: File,
      templateDirectory: File,
      templates: Seq[(String, String)],
      root: File,
      outDir: File,
      log: Logger
  ): Seq[File] = {
    val config = LicenseConfig.load(configFile)
    val resolution = LicenseResolver.resolve(config, bundled, unidentified)
    report(resolution, configFile, label, log)
    checkLicenseTexts(resolution, config, configFile, root, label)

    val thirdParty = bundled.filterNot(d => config.isExcluded(d.gav))
    val notices = NoticeCollector.collect(
      thirdParty.flatMap(d => d.jar.map(_ -> d.entry)),
      thirdParty.flatMap(d => d.notice.map(text => s"${d.gav.group}:${d.gav.artifact}" -> text))
    )
    val model = LicenseTemplates.model(
      config,
      resolution,
      notices,
      RootLicenseFiles.apacheLicenseText(root),
      RootLicenseFiles.projectNotice(root),
      properties
    )
    templates.map {
      case (template, output) =>
        val file = outDir / output
        IO.write(file, LicenseTemplates.render(templateDirectory, template, model))
        log.info(s"Wrote $file")
        file
    }
  }

  /** Fails if a license the resolution lists cites a text that licenses/ does not hold. */
  def checkLicenseTexts(
      resolution: LicenseResolution,
      config: LicenseConfig,
      configFile: File,
      root: File,
      label: String
  ): Unit = {
    val missing = (resolution.dependencies.flatMap(_.licenses) ++
      resolution.sources.flatMap(s => config.license(s.license)))
      .flatMap(_.file)
      .distinct
      .filterNot(f => (root / "licenses" / f).isFile)
    if (missing.nonEmpty)
      throw new MessageOnlyException(
        s"$label: license texts cited by $configFile are missing from licenses/: ${missing.mkString(", ")}"
      )
  }

  def report(resolution: LicenseResolution, configFile: File, label: String, log: Logger): Unit = {
    resolution.redundantOverrides.foreach {
      case (gav, o) =>
        log.warn(
          s"$gav: the override for ${o.artifacts.mkString(", ")} is redundant; its metadata already resolves to " +
            s"${o.license}. Remove it from $configFile."
        )
    }
    if (resolution.problems.nonEmpty) {
      resolution.problems.foreach(p => log.error(p.toString))
      val n = resolution.problems.size
      throw new MessageOnlyException(
        s"$label: $n bundled component${if (n == 1) " has" else "s have"} an unresolved license " +
          s"(see above). Configuration: $configFile"
      )
    }
    val counts =
      resolution.dependencies.flatMap(_.licenses).groupBy(_.id).map {
        case (id, ls) => s"$id: ${ls.size}"
      }
    log.info(
      s"$label bundles ${resolution.dependencies.size} third-party components " +
        s"(${counts.toSeq.sorted.mkString(", ")})"
    )
  }
}
