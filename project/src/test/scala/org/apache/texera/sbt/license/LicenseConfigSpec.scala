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
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.File

class LicenseConfigSpec extends AnyFlatSpec with Matchers {

  private def parse(hocon: String): LicenseConfig =
    LicenseConfig.parse(ConfigFactory.parseString(hocon))

  private val twoLicenses =
    """licenses = [
      |  { id = "Apache-2.0", category = A, heading = "Apache",
      |    urls = ["https://www.apache.org/licenses/LICENSE-2.0"], names = ["Apache License, Version 2.0"] }
      |  { id = "LGPL-2.1", category = X, heading = "LGPL", names = ["GNU Lesser General Public License"] }
      |]
      |""".stripMargin

  "normalizeUrl" should "treat scheme, www, case, trailing slashes and extensions as equivalent" in {
    val variants = Seq(
      "http://www.apache.org/licenses/LICENSE-2.0",
      "https://www.apache.org/licenses/LICENSE-2.0.txt",
      "https://apache.org/licenses/LICENSE-2.0.html",
      "HTTP://WWW.APACHE.ORG/licenses/LICENSE-2.0/",
      "  https://www.apache.org/licenses/LICENSE-2.0  "
    )
    variants.map(LicenseConfig.normalizeUrl).distinct shouldBe Seq(
      "apache.org/licenses/license-2.0"
    )
  }

  it should "keep different paths apart" in {
    LicenseConfig.normalizeUrl("https://opensource.org/licenses/BSD-2-Clause") should not be
      LicenseConfig.normalizeUrl("https://opensource.org/licenses/BSD-3-Clause")
  }

  it should "only strip a known extension at the very end" in {
    LicenseConfig.normalizeUrl(
      "https://example.org/licenses.txt/MIT"
    ) shouldBe "example.org/licenses.txt/mit"
  }

  "lookup" should "match a POM license by URL" in {
    parse(twoLicenses)
      .lookup(DeclaredLicense("whatever", Some("http://apache.org/licenses/LICENSE-2.0.txt")))
      .map(_.id) shouldBe Some("Apache-2.0")
  }

  it should "fall back to the name, ignoring case and whitespace, when the URL is unknown" in {
    val config = parse(twoLicenses)
    config
      .lookup(
        DeclaredLicense("apache  license,\tversion 2.0", Some("https://aws.amazon.com/apache2.0"))
      )
      .map(_.id) shouldBe Some("Apache-2.0")
    config
      .lookup(DeclaredLicense("GNU Lesser General Public License", None))
      .map(_.id) shouldBe Some("LGPL-2.1")
  }

  it should "match the license id as a name" in {
    parse(twoLicenses).lookup(DeclaredLicense("apache-2.0", None)).map(_.id) shouldBe Some(
      "Apache-2.0"
    )
  }

  it should "prefer the URL over the name" in {
    parse(twoLicenses)
      .lookup(
        DeclaredLicense(
          "GNU Lesser General Public License",
          Some("https://www.apache.org/licenses/LICENSE-2.0")
        )
      )
      .map(_.id) shouldBe Some("Apache-2.0")
  }

  it should "not match an unknown license, nor treat an empty URL as a match" in {
    val config = parse(twoLicenses)
    config.lookup(DeclaredLicense("BSD", Some("LICENSE.txt"))) shouldBe None
    config.lookup(DeclaredLicense("Some License", Some(""))) shouldBe None
    config.lookup(DeclaredLicense("", None)) shouldBe None
  }

  "GavPattern" should "match any version when none is given" in {
    GavPattern("org.foo:bar").matches(Gav("org.foo", "bar", "1.2.3")) shouldBe true
    GavPattern("org.foo:bar").matches(Gav("org.foo", "baz", "1.2.3")) shouldBe false
  }

  it should "support wildcards within a part, not across parts" in {
    GavPattern("org.eclipse.jetty:*:11.*").matches(
      Gav("org.eclipse.jetty", "jetty-io", "11.0.20")
    ) shouldBe true
    GavPattern("org.eclipse.jetty:*:11.*").matches(
      Gav("org.eclipse.jetty", "jetty-io", "9.4.58")
    ) shouldBe false
    GavPattern("org.*:bar").matches(Gav("org.foo", "bar", "1")) shouldBe true
    GavPattern("org.*:bar").matches(Gav("org.foo:x", "bar", "1")) shouldBe false
  }

  it should "treat dots and other regex characters literally" in {
    GavPattern("org.foo:bar").matches(Gav("orgXfoo", "bar", "1")) shouldBe false
    GavPattern("org.foo:bar+").matches(Gav("org.foo", "bar+", "1")) shouldBe true
  }

  it should "reject patterns that are not group:artifact[:version]" in {
    an[IllegalArgumentException] should be thrownBy GavPattern("org.foo")
    an[IllegalArgumentException] should be thrownBy GavPattern("a:b:c:d")
  }

  "parse" should "read overrides, sources and excludes" in {
    val config = parse(
      twoLicenses +
        """overrides = [{ artifacts = ["org.foo:bar"], license = "Apache-2.0", reason = "POM says nothing" }]
          |sources = [{ name = "vendored", license = "Apache-2.0", bundled-in = "org.me:core",
          |             url = "https://example.org", paths = ["a/b.scala"] }]
          |excludes = ["org.me:*"]
          |""".stripMargin
    )
    config.overrides.map(_.license) shouldBe Seq("Apache-2.0")
    config.sources.map(_.paths) shouldBe Seq(Seq("a/b.scala"))
    config.isExcluded(Gav("org.me", "core", "1.0")) shouldBe true
    config.isExcluded(Gav("org.foo", "bar", "1.0")) shouldBe false
  }

  it should "reject an unknown ASF category" in {
    an[IllegalArgumentException] should be thrownBy parse(
      """licenses = [{ id = "MIT", category = C, heading = "MIT" }]"""
    )
  }

  it should "reject a license id defined twice" in {
    val e = the[IllegalArgumentException] thrownBy parse(
      """licenses = [{ id = "MIT", category = A, heading = "a" }, { id = "MIT", category = A, heading = "b" }]"""
    )
    e.getMessage should include("MIT")
  }

  it should "reject a URL (after normalization) mapped to two licenses" in {
    val e = the[IllegalArgumentException] thrownBy parse(
      """licenses = [
        |  { id = "A", category = A, heading = "a", urls = ["http://example.org/license"] }
        |  { id = "B", category = A, heading = "b", urls = ["https://www.example.org/license.txt"] }
        |]""".stripMargin
    )
    e.getMessage should include("example.org/license")
  }

  it should "reject a name mapped to two licenses" in {
    an[IllegalArgumentException] should be thrownBy parse(
      """licenses = [
        |  { id = "A", category = A, heading = "a", names = ["BSD"] }
        |  { id = "B", category = A, heading = "b", names = ["bsd"] }
        |]""".stripMargin
    )
  }

  it should "reject an override or source that names an unknown license" in {
    an[IllegalArgumentException] should be thrownBy parse(
      twoLicenses + """overrides = [{ artifacts = ["a:b"], license = "MIT", reason = "r" }]"""
    )
    an[IllegalArgumentException] should be thrownBy parse(
      twoLicenses + """sources = [{ name = "n", license = "MIT", bundled-in = "a:b", url = "u", paths = [] }]"""
    )
  }

  it should "reject an override without a reason" in {
    an[IllegalArgumentException] should be thrownBy parse(
      twoLicenses + """overrides = [{ artifacts = ["a:b"], license = "Apache-2.0", reason = "  " }]"""
    )
  }

  it should "fail on a missing required field" in {
    an[Exception] should be thrownBy parse("""licenses = [{ id = "MIT", category = A }]""")
  }

  "load" should "fail clearly when the file does not exist" in {
    val e =
      the[IllegalArgumentException] thrownBy LicenseConfig.load(new File("does/not/exist.conf"))
    e.getMessage should include("does/not/exist.conf")
  }

  it should "load the project's own configuration" in {
    val config = LicenseConfig.load(TestFiles.projectFile("licensing/licenses.conf"))
    config.license("Apache-2.0") shouldBe defined
    config.isExcluded(Gav("org.apache.texera", "amber", "1.0")) shouldBe true
  }

  it should "read license files, source kinds and configured notices" in {
    val config = parse(
      """licenses = [{ id = "MIT", category = A, heading = "MIT", file = "LICENSE-MIT.txt" }]
        |sources = [{ name = "icons", license = "MIT", kind = "asset", bundled-in = "a:b", url = "u", paths = [] },
        |           { name = "code", license = "MIT", bundled-in = "a:b", url = "u", paths = [] }]
        |notices = [{ artifacts = ["pypi:aiohttp"], heading = "llhttp", text = "\n  MIT License\n" }]
        |""".stripMargin
    )
    config.license("MIT").flatMap(_.file) shouldBe Some("LICENSE-MIT.txt")
    config.sources.map(_.asset) shouldBe Seq(true, false)
    config.notices.map(n => (n.heading, n.text)) shouldBe Seq("llhttp" -> "MIT License")
    config.notices.head.matches(Gav("pypi", "aiohttp", "3.0")) shouldBe true
  }

  it should "reject an unknown source kind" in {
    an[IllegalArgumentException] should be thrownBy parse(
      twoLicenses + """sources = [{ name = "n", license = "Apache-2.0", kind = "font", bundled-in = "a:b", url = "u", paths = [] }]"""
    )
  }

  it should "cite a text under licenses/ for every license of the project's configuration but Apache-2.0" in {
    val config = LicenseConfig.load(TestFiles.projectFile("licensing/licenses.conf"))
    val licensesDir =
      new File(TestFiles.projectFile("licensing").getParentFile.getParentFile, "licenses")
    config.licenses.filter(_.category != AsfCategory.X).filterNot(_.id == "Apache-2.0").foreach {
      l =>
        withClue(l.id) {
          l.file shouldBe defined
          new File(licensesDir, l.file.get).isFile shouldBe true
        }
    }
  }
}
