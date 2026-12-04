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

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.Files

class ComponentInventorySpec extends AnyFlatSpec with Matchers {
  import ComponentInventory.parse

  "parse" should "read the npm array form, treating `license` as an SPDX expression" in {
    val deps = parse(
      """[{"name": "@angular/core", "version": "21.0.1", "license": "MIT"},
        | {"name": "pako", "version": "1.0.0", "license": "(MIT AND Zlib)", "notice": "Pako\r\nnotice\n"}]""".stripMargin,
      Ecosystem.Npm
    )
    deps.map(_.gav) shouldBe Seq(Gav("npm", "@angular/core", "21.0.1"), Gav("npm", "pako", "1.0.0"))
    deps.map(_.entry) shouldBe Seq("@angular/core@21.0.1", "pako@1.0.0")
    deps.head.declaredLicenses shouldBe Seq(DeclaredLicense("MIT", None, expression = true))
    deps(1).notice shouldBe Some("Pako\nnotice")
    deps.head.notice shouldBe None
    deps.head.jar shouldBe None
  }

  it should "read the collector's object form, normalizing Python names" in {
    val deps = parse(
      """{"ecosystem": "pypi", "components": [
        |  {"name": "Typing_Extensions", "version": "4.14.1",
        |   "licenses": [{"name": "PSF-2.0", "expression": true}, {"name": "Python Software Foundation License"}]},
        |  {"name": "Pympler", "version": "1.1", "licenses": [{"name": "Apache License, Version 2.0", "url": "https://x"}]}
        |]}""".stripMargin,
      Ecosystem.PyPI
    )
    deps.map(_.gav.artifact) shouldBe Seq("typing-extensions", "pympler")
    deps.map(_.entry) shouldBe Seq("typing-extensions==4.14.1", "pympler==1.1")
    deps.head.declaredLicenses shouldBe Seq(
      DeclaredLicense("PSF-2.0", None, expression = true),
      DeclaredLicense("Python Software Foundation License", None)
    )
    deps(1).declaredLicenses shouldBe Seq(
      DeclaredLicense("Apache License, Version 2.0", Some("https://x"))
    )
  }

  it should "drop UNKNOWN and empty licenses, leaving the component undeclared" in {
    parse(
      """[{"name": "a", "version": "1", "license": "UNKNOWN"}, {"name": "b", "version": "1", "license": " "}]""",
      Ecosystem.Npm
    ).flatMap(_.declaredLicenses) shouldBe empty
    parse("""[{"name": "c", "version": "1"}]""", Ecosystem.Npm).head.declaredLicenses shouldBe empty
  }

  it should "keep text that looks like HOCON substitution or comments literal" in {
    parse(
      """[{"name": "x", "version": "1", "license": "MIT", "notice": "${HOME} // not a comment # nor this"}]""",
      Ecosystem.Npm
    ).head.notice shouldBe Some("${HOME} // not a comment # nor this")
  }

  it should "reject an inventory of another ecosystem" in {
    val e = the[IllegalArgumentException] thrownBy parse(
      """{"ecosystem": "npm", "components": []}""",
      Ecosystem.PyPI
    )
    e.getMessage should include("npm")
  }

  it should "reject an unknown ecosystem, a scalar root, and components without a name" in {
    an[IllegalArgumentException] should be thrownBy parse(
      """{"ecosystem": "cargo", "components": []}""",
      Ecosystem.Npm
    )
    an[IllegalArgumentException] should be thrownBy parse("\"just a string\"", Ecosystem.Npm)
    an[Exception] should be thrownBy parse("""[{"version": "1"}]""", Ecosystem.Npm)
  }

  it should "read an empty inventory" in {
    parse("[]", Ecosystem.Npm) shouldBe empty
    parse("""{"components": []}""", Ecosystem.PyPI) shouldBe empty
  }

  "read" should "report a missing or malformed file clearly" in {
    the[IllegalArgumentException]
      .thrownBy(ComponentInventory.read(new File("no/such.json"), Ecosystem.Npm))
      .getMessage should include("no/such.json")
    val bad = Files.createTempFile("inventory", ".json").toFile
    Files.write(bad.toPath, "[{\"name\": ".getBytes)
    the[IllegalArgumentException]
      .thrownBy(ComponentInventory.read(bad, Ecosystem.Npm))
      .getMessage should include("malformed")
  }
}
