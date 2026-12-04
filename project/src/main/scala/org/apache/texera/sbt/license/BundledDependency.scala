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

import java.io.File
import java.util.Locale

/**
  * Coordinates of one bundled component. For Maven these are the artifact's
  * coordinates; for other ecosystems the group is the ecosystem's id (`pypi`,
  * `npm`), so configuration patterns read `pypi:numpy` or `npm:@angular/core`.
  */
final case class Gav(group: String, artifact: String, version: String) {
  override def toString: String = s"$group:$artifact:$version"
}

/** A package ecosystem whose components a distribution can bundle. */
sealed abstract class Ecosystem(
    val id: String,
    /** Heading of this ecosystem's list within a LICENSE section. */
    val listHeading: String
) {

  /** How a component is listed in the LICENSE. */
  def entry(name: String, version: String): String
}

object Ecosystem {

  /** Jars, listed by the file name they ship under. */
  case object Maven extends Ecosystem("maven", "Scala/Java jars:") {
    def entry(name: String, version: String): String = name
  }
  case object PyPI extends Ecosystem("pypi", "Python packages:") {
    def entry(name: String, version: String): String = s"$name==$version"
  }
  case object Npm extends Ecosystem("npm", "npm packages:") {
    def entry(name: String, version: String): String = s"$name@$version"
  }

  /** In the order their lists appear within a LICENSE section. */
  val all: Seq[Ecosystem] = Seq(Maven, PyPI, Npm)

  def parse(id: String): Ecosystem =
    all
      .find(_.id == id.trim.toLowerCase(Locale.ROOT))
      .getOrElse(
        throw new IllegalArgumentException(
          s"unknown ecosystem '$id' (expected ${all.map(_.id).mkString(", ")})"
        )
      )
}

/**
  * A license as a component's metadata declares it.
  *
  * @param expression whether `name` is an SPDX license expression (npm `license`,
  *                   PEP 639 `License-Expression`) rather than a free-form name
  */
final case class DeclaredLicense(name: String, url: Option[String], expression: Boolean = false)

/**
  * One third-party component that ships in a distribution.
  *
  * @param gav              the component's coordinates
  * @param entry            how it is listed: a jar's file name, `name==version`, `name@version`
  * @param declaredLicenses licenses from its metadata, most authoritative first
  * @param jar              the jar on the local file system, read for embedded NOTICE files
  * @param notice           the component's NOTICE text, for components that are not jars
  */
final case class BundledDependency(
    gav: Gav,
    ecosystem: Ecosystem,
    entry: String,
    declaredLicenses: Seq[DeclaredLicense],
    jar: Option[File] = None,
    notice: Option[String] = None
)

object BundledDependency {

  /** A jar under a JVM distribution's lib/, listed by the file name it ships under. */
  def jar(gav: Gav, file: File, path: String, declared: Seq[DeclaredLicense]): BundledDependency =
    BundledDependency(
      gav,
      Ecosystem.Maven,
      path.substring(path.lastIndexOf('/') + 1),
      declared,
      jar = Some(file)
    )
}
