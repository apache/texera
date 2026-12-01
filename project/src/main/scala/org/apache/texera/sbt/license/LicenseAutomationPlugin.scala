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
  * Enabled on every module that builds a JavaAppPackaging distribution. Release
  * artifacts that add Python or npm packages to such a dist are assembled by
  * [[LicenseAssemblyPlugin]].
  */
object LicenseAutomationPlugin extends AutoPlugin {

  override def requires: Plugins = JavaAppPackaging && LicenseAssemblyPlugin
  override def trigger: PluginTrigger = allRequirements

  object autoImport {
    val licenseResolve = taskKey[LicenseResolution](
      "Resolves the license of every third-party jar bundled in this module's dist."
    )
    val licenseCheck = taskKey[Unit](
      "Fails if any bundled jar's license cannot be determined or may not be distributed."
    )
    val licenseGenerate = taskKey[Seq[File]](
      "Generates the dist's LICENSE and NOTICE; fails on the same problems as licenseCheck."
    )
  }
  import autoImport._
  import LicenseAssemblyPlugin.autoImport._

  override def projectSettings: Seq[Setting[_]] =
    Seq(
      licenseBundledDependencies := bundledDependencies(
        scriptClasspathOrdering.value,
        (Runtime / fullClasspathAsJars).value,
        (Runtime / update).value
      ),
      licenseResolve := {
        val (bundled, unidentified) = licenseBundledDependencies.value
        LicenseResolver.resolve(LicenseConfig.load(licenseConfigFile.value), bundled, unidentified)
      },
      licenseCheck := {
        LicenseAssemblyPlugin
          .report(licenseResolve.value, licenseConfigFile.value, name.value, streams.value.log)
      },
      licenseGenerate := {
        val (bundled, unidentified) = licenseBundledDependencies.value
        LicenseAssemblyPlugin.generate(
          name.value,
          bundled,
          unidentified,
          licenseTemplateProperties.value,
          licenseConfigFile.value,
          licenseTemplateDirectory.value,
          licenseTemplates.value,
          (LocalRootProject / baseDirectory).value,
          licenseOutputDirectory.value,
          streams.value.log
        )
      }
    )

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
        } yield BundledDependency.jar(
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
