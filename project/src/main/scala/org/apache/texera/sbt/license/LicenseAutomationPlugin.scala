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

import com.typesafe.sbt.packager.archetypes.JavaAppPackaging
import com.typesafe.sbt.packager.archetypes.JavaAppPackaging.autoImport.scriptClasspathOrdering
import sbt._
import sbt.Keys._

/**
  * Generates the LICENSE and NOTICE of a module's binary distribution from the
  * dependencies it actually bundles: an sbt port of the hyracks
  * license-automation-plugin used by Apache AsterixDB.
  *
  * For every jar under the dist's lib/ the plugin reads the licenses its POM
  * declares, maps each to a canonical license from [[licenseConfigFile]] (by URL,
  * then by name), and renders the FreeMarker templates in
  * [[licenseTemplateDirectory]]. NOTICE files embedded in the jars are collected
  * into the NOTICE. Only a dependency whose license cannot be classified (or may
  * not be bundled) needs attention; it fails the build with an explanation.
  *
  * Enabled on every module that builds a JavaAppPackaging distribution.
  */
object LicenseAutomationPlugin extends AutoPlugin {

  override def requires: Plugins = JavaAppPackaging
  override def trigger: PluginTrigger = allRequirements

  object autoImport {
    val licenseConfigFile = settingKey[File](
      "HOCON file with the canonical licenses, overrides, source components and excludes."
    )
    val licenseTemplateDirectory = settingKey[File]("Directory holding the FreeMarker templates.")
    val licenseTemplates = settingKey[Seq[(String, String)]](
      "Templates to render, as (template path in licenseTemplateDirectory, output file name)."
    )
    val licenseTemplateProperties =
      settingKey[Map[String, String]]("Extra string values made available to the templates.")
    val licenseExtraNotices = settingKey[Seq[File]](
      "Files appended verbatim to the NOTICE, for bundled content that is not a jar."
    )
    val licenseOutputDirectory = settingKey[File]("Where the generated files are written.")
    val licenseBundledDependencies = taskKey[(Seq[BundledDependency], Seq[String])](
      "Managed dependencies bundled under the dist's lib/, and paths of bundled jars that are not managed."
    )
    val licenseResolve = taskKey[LicenseResolution](
      "Resolves the license of every bundled third-party dependency."
    )
    val licenseCheck = taskKey[Unit](
      "Fails if any bundled dependency's license cannot be determined or may not be distributed."
    )
    val licenseGenerate = taskKey[Seq[File]](
      "Generates the distribution's LICENSE and NOTICE; fails on the same problems as licenseCheck."
    )
  }
  import autoImport._

  override def projectSettings: Seq[Setting[_]] =
    Seq(
      licenseConfigFile := (LocalRootProject / baseDirectory).value / "project" / "licensing" / "licenses.conf",
      licenseTemplateDirectory := (LocalRootProject / baseDirectory).value / "project" / "licensing" / "templates",
      licenseTemplates := Seq("LICENSE-binary.ftl" -> "LICENSE", "NOTICE-binary.ftl" -> "NOTICE"),
      licenseTemplateProperties := Map.empty,
      licenseExtraNotices := Nil,
      licenseOutputDirectory := target.value / "license",
      licenseBundledDependencies := bundledDependencies(
        scriptClasspathOrdering.value,
        (Runtime / fullClasspathAsJars).value,
        (Runtime / update).value
      ),
      licenseResolve := {
        val (bundled, unidentified) = licenseBundledDependencies.value
        val config = LicenseConfig.load(licenseConfigFile.value)
        LicenseResolver.resolve(config, bundled, unidentified)
      },
      licenseCheck := {
        val resolution = licenseResolve.value
        report(resolution, licenseConfigFile.value, name.value, streams.value.log)
      },
      licenseGenerate := {
        val resolution = licenseResolve.value
        val log = streams.value.log
        report(resolution, licenseConfigFile.value, name.value, log)

        val root = (LocalRootProject / baseDirectory).value
        val config = LicenseConfig.load(licenseConfigFile.value)
        val (bundled, _) = licenseBundledDependencies.value
        val thirdPartyJars =
          bundled.filterNot(d => config.isExcluded(d.gav)).map(d => d.jar -> d.jarName)
        val model = LicenseTemplates.model(
          config,
          resolution,
          NoticeCollector.collect(thirdPartyJars),
          RootLicenseFiles.apacheLicenseText(root),
          RootLicenseFiles.projectNotice(root),
          licenseExtraNotices.value.map(f => IO.read(f).replaceAll("\\s+$", "")),
          licenseTemplateProperties.value
        )
        val outDir = licenseOutputDirectory.value
        licenseTemplates.value.map {
          case (template, output) =>
            val file = outDir / output
            IO.write(file, LicenseTemplates.render(licenseTemplateDirectory.value, template, model))
            log.info(s"Wrote $file")
            file
        }
      }
    )

  private def report(
      resolution: LicenseResolution,
      configFile: File,
      module: String,
      log: Logger
  ): Unit = {
    resolution.redundantOverrides.foreach {
      case (gav, o) =>
        log.warn(
          s"$gav: the override for ${o.artifacts.mkString(", ")} is redundant; its POM already resolves to " +
            s"${o.license}. Remove it from $configFile."
        )
    }
    if (resolution.problems.nonEmpty) {
      resolution.problems.foreach(p => log.error(p.toString))
      throw new MessageOnlyException(
        s"$module: ${resolution.problems.size} bundled dependenc${if (resolution.problems.size == 1) "y has"
        else "ies have"} " +
          s"an unresolved license (see above). Configuration: $configFile"
      )
    }
    val counts =
      resolution.dependencies.groupBy(_.license.id).map { case (id, ds) => s"$id: ${ds.size}" }
    log.info(
      s"$module bundles ${resolution.dependencies.size} third-party jars (${counts.toSeq.sorted.mkString(", ")})"
    )
  }

  /**
    * Joins the dist's lib/ mapping with the classpath (jar -> module) and the update
    * report (module -> POM licenses). Jars that are not managed dependencies (for
    * example unmanaged jars) are returned separately, by distribution path.
    */
  private def bundledDependencies(
      bundled: Seq[(File, String)],
      classpath: Classpath,
      report: UpdateReport
  ): (Seq[BundledDependency], Seq[String]) = {
    val moduleByJar: Map[File, ModuleID] =
      classpath
        .flatMap(entry => entry.get(moduleID.key).map(entry.data.getCanonicalFile -> _))
        .toMap
    val reportByModule: Map[(String, String, String), ModuleReport] =
      report.configurations
        .flatMap(_.modules)
        .map(m => (m.module.organization, m.module.name, m.module.revision) -> m)
        .toMap
    val resolved = bundled.map {
      case (file, path) =>
        val dependency = for {
          module <- moduleByJar.get(file.getCanonicalFile)
          gav = Gav(module.organization, module.name, module.revision)
        } yield BundledDependency(
          gav,
          file,
          path,
          reportByModule
            .get((module.organization, module.name, module.revision))
            .toSeq
            .flatMap(_.licenses.map {
              case (licenseName, url) => DeclaredLicense(licenseName, url)
            })
        )
        dependency.toRight(path)
    }
    (resolved.collect { case Right(d) => d }, resolved.collect { case Left(p) => p })
  }
}
