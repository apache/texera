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

import java.io.{File, FileOutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.zip.{ZipEntry, ZipOutputStream}

object TestFiles {

  /** A file under the build's project/ directory, whether the tests run from the repository root or from project/. */
  def projectFile(path: String): File =
    Seq(new File("project", path), new File(path))
      .find(_.exists)
      .getOrElse(new File("project", path))

  /** Writes a jar holding the given entries (name -> UTF-8 content). */
  def jar(name: String, entries: (String, String)*): File = {
    val dir = Files.createTempDirectory("license-test").toFile
    dir.deleteOnExit()
    val file = new File(dir, name)
    val out = new ZipOutputStream(new FileOutputStream(file))
    try entries.foreach {
      case (entry, content) =>
        out.putNextEntry(new ZipEntry(entry))
        out.write(content.getBytes(StandardCharsets.UTF_8))
        out.closeEntry()
    } finally out.close()
    file.deleteOnExit()
    file
  }

  def pomProperties(group: String, artifact: String): (String, String) =
    s"META-INF/maven/$group/$artifact/pom.properties" -> s"#generated\ngroupId=$group\nartifactId=$artifact\nversion=1.0\n"
}
