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

class LicenseResolverSpec extends AnyFlatSpec with Matchers {

  private val baseConfig =
    """excludes = ["org.apache.texera:*"]
      |licenses = [
      |  { id = "Apache-2.0", category = A, heading = "Apache", urls = ["https://www.apache.org/licenses/LICENSE-2.0"] }
      |  { id = "EPL-2.0", category = B, heading = "EPL", urls = ["https://www.eclipse.org/legal/epl-2.0"] }
      |  { id = "MIT", category = A, heading = "MIT", names = ["MIT License"] }
      |  { id = "LGPL-2.1", category = X, heading = "LGPL", names = ["LGPL 2.1"] }
      |]
      |""".stripMargin

  private def config(extra: String = ""): LicenseConfig =
    LicenseConfig.parse(ConfigFactory.parseString(baseConfig + extra))

  private val apache = DeclaredLicense(
    "The Apache Software License",
    Some("http://www.apache.org/licenses/LICENSE-2.0.txt")
  )
  private val epl = DeclaredLicense("EPL 2.0", Some("http://www.eclipse.org/legal/epl-2.0"))
  private val mit = DeclaredLicense("MIT License", None)
  private val lgpl = DeclaredLicense("LGPL 2.1", None)
  private val unknown = DeclaredLicense("BSD", Some("LICENSE.txt"))

  private def dep(group: String, artifact: String, licenses: DeclaredLicense*): BundledDependency =
    BundledDependency(
      Gav(group, artifact, "1.0"),
      new File(s"$artifact.jar"),
      s"lib/$group.$artifact-1.0.jar",
      licenses
    )

  private def licenseOf(resolution: LicenseResolution): Map[String, String] =
    resolution.dependencies.map(r => r.dependency.gav.artifact -> r.license.id).toMap

  "resolve" should "list a dependency under the license its POM declares" in {
    val r =
      LicenseResolver.resolve(config(), Seq(dep("org.a", "a", apache), dep("org.b", "b", mit)))
    licenseOf(r) shouldBe Map("a" -> "Apache-2.0", "b" -> "MIT")
    r.problems shouldBe empty
  }

  it should "take the first declared license when several are permitted, like the hyracks plugin" in {
    // Jersey's POM lists its own EPL-2.0 first, then the licenses of bundled pieces.
    val r = LicenseResolver.resolve(config(), Seq(dep("org.glassfish", "jersey", epl, apache, mit)))
    licenseOf(r) shouldBe Map("jersey" -> "EPL-2.0")
  }

  it should "skip a category X license in favour of a permitted alternative" in {
    val r = LicenseResolver.resolve(config(), Seq(dep("ch.qos", "logback", lgpl, epl)))
    licenseOf(r) shouldBe Map("logback" -> "EPL-2.0")
    r.problems shouldBe empty
  }

  it should "skip an unrecognized license when a later one is recognized" in {
    val r = LicenseResolver.resolve(config(), Seq(dep("org.a", "a", unknown, apache)))
    licenseOf(r) shouldBe Map("a" -> "Apache-2.0")
  }

  it should "report a dependency available only under category X licenses as prohibited" in {
    val r = LicenseResolver.resolve(config(), Seq(dep("org.gpl", "gpl", lgpl)))
    r.dependencies shouldBe empty
    r.problems shouldBe Seq(
      LicenseProblem.Prohibited(Gav("org.gpl", "gpl", "1.0"), Seq(config().license("LGPL-2.1").get))
    )
    r.problems.head.message should include("category X")
  }

  it should "report a category X dependency with an unrecognized alternative as unrecognized, not prohibited" in {
    val r = LicenseResolver.resolve(config(), Seq(dep("org.el", "el", unknown, lgpl)))
    r.problems.map(_.getClass) shouldBe Seq(classOf[LicenseProblem.Unrecognized])
    r.problems.head.message should (include("BSD <LICENSE.txt>") and include("LGPL 2.1"))
  }

  it should "report a dependency whose licenses are all unrecognized" in {
    val r = LicenseResolver.resolve(config(), Seq(dep("org.x", "x", unknown)))
    r.dependencies shouldBe empty
    r.problems shouldBe Seq(LicenseProblem.Unrecognized(Gav("org.x", "x", "1.0"), Seq(unknown)))
    r.problems.head.toString should startWith("org.x:x:1.0: ")
  }

  it should "report a dependency whose POM declares no license" in {
    val r = LicenseResolver.resolve(config(), Seq(dep("org.x", "x")))
    r.problems shouldBe Seq(LicenseProblem.Undeclared(Gav("org.x", "x", "1.0")))
  }

  it should "report jars that are not managed dependencies" in {
    val r = LicenseResolver.resolve(config(), Nil, Seq("lib/vendored.jar"))
    r.problems shouldBe Seq(LicenseProblem.Unidentified("lib/vendored.jar"))
    r.problems.head.subject shouldBe "lib/vendored.jar"
  }

  it should "apply an override instead of the POM metadata" in {
    val c = config(
      """overrides = [{ artifacts = ["org.x:x"], license = "MIT", reason = "generic BSD in POM" }]"""
    )
    val r = LicenseResolver.resolve(c, Seq(dep("org.x", "x", unknown)))
    licenseOf(r) shouldBe Map("x" -> "MIT")
    r.dependencies.head.overridden shouldBe true
    r.problems shouldBe empty
    r.redundantOverrides shouldBe empty
  }

  it should "apply a version-specific override only to that version" in {
    val c =
      config("""overrides = [{ artifacts = ["org.x:x:2.*"], license = "MIT", reason = "r" }]""")
    val v1 = dep("org.x", "x", unknown)
    val v2 = v1.copy(gav = v1.gav.copy(version = "2.1"))
    LicenseResolver.resolve(c, Seq(v2)).problems shouldBe empty
    LicenseResolver.resolve(c, Seq(v1)).problems should have size 1
  }

  it should "flag an override that only restates the POM metadata as redundant" in {
    val c =
      config("""overrides = [{ artifacts = ["org.a:a"], license = "Apache-2.0", reason = "r" }]""")
    val r = LicenseResolver.resolve(c, Seq(dep("org.a", "a", apache)))
    r.redundantOverrides.map(_._1) shouldBe Seq(Gav("org.a", "a", "1.0"))
    licenseOf(r) shouldBe Map("a" -> "Apache-2.0")
  }

  it should "not let an override distribute a category X license" in {
    val c =
      config("""overrides = [{ artifacts = ["org.x:x"], license = "LGPL-2.1", reason = "r" }]""")
    val r = LicenseResolver.resolve(c, Seq(dep("org.x", "x", apache)))
    r.dependencies shouldBe empty
    r.problems.map(_.getClass) shouldBe Seq(classOf[LicenseProblem.Prohibited])
  }

  it should "leave out excluded (own) artifacts, even without license metadata" in {
    val r = LicenseResolver.resolve(
      config(),
      Seq(dep("org.apache.texera", "amber"), dep("org.a", "a", apache))
    )
    licenseOf(r).keySet shouldBe Set("a")
    r.problems shouldBe empty
  }

  it should "list a source component only when the jar it is compiled into is bundled" in {
    val c = config(
      """sources = [{ name = "vendored", license = "MIT", bundled-in = "org.apache.texera:workflow-operator",
        |             url = "https://example.org", paths = ["x.scala"] }]""".stripMargin
    )
    LicenseResolver
      .resolve(c, Seq(dep("org.apache.texera", "workflow-operator")))
      .sources
      .map(_.name) shouldBe
      Seq("vendored")
    LicenseResolver.resolve(c, Seq(dep("org.apache.texera", "dao"))).sources shouldBe empty
  }

  it should "handle an empty distribution" in {
    val r = LicenseResolver.resolve(config(), Nil)
    r shouldBe LicenseResolution(Nil, Nil, Nil, Nil)
  }
}
