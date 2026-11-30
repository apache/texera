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

/** Maven coordinates of one bundled artifact. */
final case class Gav(group: String, artifact: String, version: String) {
  override def toString: String = s"$group:$artifact:$version"
}

/** A license as declared in a dependency's POM `<licenses>` block. */
final case class DeclaredLicense(name: String, url: Option[String])

/**
  * One third-party jar that ships in a distribution.
  *
  * @param gav              the artifact's Maven coordinates
  * @param jar              the jar on the local file system (used to read embedded NOTICE files)
  * @param path             where the jar lands in the distribution, e.g. `lib/org.foo.bar-1.0.jar`
  * @param declaredLicenses licenses from the artifact's POM metadata, in declaration order
  */
final case class BundledDependency(
    gav: Gav,
    jar: File,
    path: String,
    declaredLicenses: Seq[DeclaredLicense]
) {

  /** The file name the jar ships under, e.g. `org.foo.bar-1.0.jar`. */
  def jarName: String = path.substring(path.lastIndexOf('/') + 1)
}
