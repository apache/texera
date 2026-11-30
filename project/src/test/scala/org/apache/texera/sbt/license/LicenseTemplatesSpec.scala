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

import com.typesafe.config.ConfigFactory
import freemarker.core.InvalidReferenceException
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.Files

class LicenseTemplatesSpec extends AnyFlatSpec with Matchers {

  private val templates = TestFiles.projectFile("licensing/templates")
  private val sep = "-" * 80

  private val config = LicenseConfig.parse(
    ConfigFactory.parseString(
      """licenses = [
      |  { id = "Apache-2.0", category = A, heading = "Dependencies under the Apache License, Version 2.0" }
      |  { id = "MIT", category = A, heading = "Dependencies under the MIT License" }
      |  { id = "BSD-3-Clause", category = A, heading = "Dependencies under the BSD 3-Clause License" }
      |  { id = "CDDL-1.0", category = B, sub-heading = "CDDL 1.0",
      |    heading = "Dependencies under the Common Development and Distribution License (CDDL) (some are dual licensed with GPL-2.0 with Classpath Exception)" }
      |  { id = "CDDL-1.1", category = B, sub-heading = "CDDL 1.1",
      |    heading = "Dependencies under the Common Development and Distribution License (CDDL) (some are dual licensed with GPL-2.0 with Classpath Exception)" }
      |]
      |sources = [{ name = "vendored-lib", license = "MIT", bundled-in = "org.apache.texera:core",
      |             url = "https://example.org/vendored", paths = ["core/src/A.scala", "core/src/B.scala"] }]
      |""".stripMargin
    )
  )

  private def resolved(id: String, jarName: String): ResolvedDependency =
    ResolvedDependency(
      BundledDependency(Gav("g", jarName, "1"), new File(jarName), s"lib/$jarName", Nil),
      config.license(id).get,
      overridden = false
    )

  private def render(
      template: String,
      resolution: LicenseResolution = LicenseResolution(Nil, Nil, Nil, Nil),
      notices: Seq[NoticeBlock] = Nil,
      extraNotices: Seq[String] = Nil,
      properties: Map[String, String] = Map.empty
  ): String =
    LicenseTemplates.render(
      templates,
      template,
      LicenseTemplates.model(
        config,
        resolution,
        notices,
        "APACHE LICENSE TEXT\n",
        "PROJECT NOTICE",
        extraNotices,
        properties
      )
    )

  "the NOTICE template" should "lay out blocks exactly as bin/licensing/generate_notice_binary.py did" in {
    val out = render(
      "NOTICE-binary.ftl",
      notices = Seq(
        NoticeBlock("org.a", "A notice\nline 2", Seq("org.a.x")),
        NoticeBlock("org.b.y", "B notice", Seq("org.b.y"))
      ),
      extraNotices = Seq("Python extras")
    )
    // "\n".join([notice, "", block1, block2, extras, ""]) with block = "\n".join([SEP, heading, SEP, "", text, ""])
    out shouldBe
      s"PROJECT NOTICE\n\n$sep\norg.a\n$sep\n\nA notice\nline 2\n\n$sep\norg.b.y\n$sep\n\nB notice\n\nPython extras\n"
  }

  it should "end after the last block when there are no extras" in {
    render("NOTICE-binary.ftl", notices = Seq(NoticeBlock("h", "t", Seq("h")))) shouldBe
      s"PROJECT NOTICE\n\n$sep\nh\n$sep\n\nt\n"
  }

  "the LICENSE template" should "group jars by license section, in configuration order, sorted by name" in {
    val resolution = LicenseResolution(
      Seq(
        resolved("MIT", "z-mit.jar"),
        resolved("Apache-2.0", "b.jar"),
        resolved("Apache-2.0", "a.jar")
      ),
      Nil,
      Nil,
      Nil
    )
    val out = render("LICENSE-binary.ftl", resolution)
    out should startWith("APACHE LICENSE TEXT\n\n" + "=" * 80 + "\nTHIRD-PARTY COMPONENTS\n")
    out should include(
      s"$sep\nDependencies under the Apache License, Version 2.0\n$sep\n\nScala/Java jars:\n  - a.jar\n  - b.jar\n\n"
    )
    out.indexOf("Apache License, Version 2.0\n") should be < out.indexOf(
      "Dependencies under the MIT License"
    )
    out should not include "BSD 3-Clause"
    out should not include "Source files derived"
    out should include("binary distribution of this service includes")
    out should endWith("the use of those components.\n")
  }

  it should "list licenses that share a heading in one section under their sub-headings, heading wrapped at 80" in {
    val resolution =
      LicenseResolution(
        Seq(resolved("CDDL-1.0", "old.jar"), resolved("CDDL-1.1", "new.jar")),
        Nil,
        Nil,
        Nil
      )
    val out = render("LICENSE-binary.ftl", resolution)
    out should include(
      s"""$sep
         |Dependencies under the Common Development and Distribution License (CDDL) (some
         |are dual licensed with GPL-2.0 with Classpath Exception)
         |$sep
         |
         |CDDL 1.0
         |~~~~~~~~
         |
         |Scala/Java jars:
         |  - old.jar
         |
         |CDDL 1.1
         |~~~~~~~~
         |
         |Scala/Java jars:
         |  - new.jar
         |""".stripMargin
    )
    "Dependencies under the Common".r.findAllIn(out) should have size 1
  }

  it should "list source components with their paths, and mention them in the preamble" in {
    val resolution = LicenseResolution(Nil, config.sources, Nil, Nil)
    val out = render(
      "LICENSE-binary.ftl",
      resolution,
      properties = Map("distribution" -> "the Foo service")
    )
    out should include(
      """Source files derived from third-party MIT-licensed projects:
        |  - vendored-lib
        |    core/src/A.scala
        |    core/src/B.scala
        |    https://example.org/vendored
        |""".stripMargin
    )
    out should include("Source files derived from third-party projects are compiled")
    out should include("binary distribution of the Foo service includes")
  }

  "render" should "fail on a template that references an undefined value" in {
    val dir = Files.createTempDirectory("templates").toFile
    Files.write(new File(dir, "bad.ftl").toPath, "${noSuchValue}".getBytes)
    an[InvalidReferenceException] should be thrownBy LicenseTemplates.render(
      dir,
      "bad.ftl",
      new java.util.HashMap()
    )
  }

  "wrap" should "break greedily at the width, keeping overlong words whole" in {
    LicenseTemplates.wrap("aaa bbb ccc", 7) shouldBe Seq("aaa bbb", "ccc")
    LicenseTemplates.wrap("a " + "x" * 10, 5) shouldBe Seq("a", "x" * 10)
    LicenseTemplates.wrap("  ", 80) shouldBe empty
  }
}
