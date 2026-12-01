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

import sbt.IO

import java.io.File

/** Reads the project's own LICENSE and NOTICE at the repository root. */
object RootLicenseFiles {

  private val ThirdPartyHeader = "THIRD-PARTY DEPENDENCIES"

  /**
    * The Apache License 2.0 text: the root LICENSE up to its THIRD-PARTY
    * DEPENDENCIES section, verbatim apart from leading blank lines and trailing
    * whitespace, so that its centered title keeps its indentation and the
    * generated LICENSE diffs cleanly against the root one.
    */
  def apacheLicenseText(rootDir: File): String = {
    val lines = IO.readLines(rootDir / "LICENSE")
    val headerIndex = lines.indexWhere(_.trim == ThirdPartyHeader)
    val cutoffIndex =
      if (headerIndex >= 0) {
        // Cut at the "---" delimiter line preceding the header
        val delimiterIndex = lines.lastIndexWhere(_.startsWith("---"), headerIndex - 1)
        if (delimiterIndex >= 0) delimiterIndex else headerIndex
      } else {
        lines.length
      }
    lines.take(cutoffIndex).dropWhile(_.trim.isEmpty).mkString("\n").replaceAll("\\s+$", "") + "\n"
  }

  /** The root NOTICE without trailing whitespace. */
  def projectNotice(rootDir: File): String =
    IO.read(rootDir / "NOTICE").replaceAll("\\s+$", "")

  private implicit class FileOps(private val f: File) extends AnyVal {
    def /(child: String): File = new File(f, child)
  }
}
