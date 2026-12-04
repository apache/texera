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
    BundledDependency.jar(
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

  private def pkg(name: String, licenses: DeclaredLicense*): BundledDependency =
    BundledDependency(Gav("pypi", name, "1.0"), Ecosystem.PyPI, s"$name==1.0", licenses)
  private def expr(e: String) = DeclaredLicense(e, None, expression = true)
  private def licensesOf(r: LicenseResolution): Map[String, Seq[String]] =
    r.dependencies.map(d => d.dependency.gav.artifact -> d.licenses.map(_.id)).toMap

  "an SPDX expression" should "list an AND component under every license that applies, primary first" in {
    val r = LicenseResolver.resolve(config(), Seq(pkg("aiohttp", expr("Apache-2.0 AND MIT"))))
    licensesOf(r) shouldBe Map("aiohttp" -> Seq("Apache-2.0", "MIT"))
    r.dependencies.head.license.id shouldBe "Apache-2.0"
  }

  it should "take the category A alternative of an OR, whatever the order" in {
    licensesOf(LicenseResolver.resolve(config(), Seq(pkg("x", expr("EPL-2.0 OR MIT"))))) shouldBe
      Map("x" -> Seq("MIT"))
    licensesOf(
      LicenseResolver.resolve(config(), Seq(pkg("y", expr("(EPL-2.0 OR Apache-2.0)"))))
    ) shouldBe
      Map("y" -> Seq("Apache-2.0"))
  }

  it should "take a category B alternative when it is the only permitted one" in {
    licensesOf(
      LicenseResolver.resolve(config(), Seq(pkg("x", expr("LGPL-2.1 OR EPL-2.0"))))
    ) shouldBe
      Map("x" -> Seq("EPL-2.0"))
  }

  it should "skip an alternative with an unrecognized license" in {
    licensesOf(LicenseResolver.resolve(config(), Seq(pkg("x", expr("AFL-2.1 OR MIT"))))) shouldBe
      Map("x" -> Seq("MIT"))
  }

  it should "prohibit a component whose every alternative includes category X" in {
    val r = LicenseResolver.resolve(config(), Seq(pkg("x", expr("MIT AND LGPL-2.1"))))
    r.problems.map(_.getClass) shouldBe Seq(classOf[LicenseProblem.Prohibited])
    r.problems.head.message should (include("LGPL-2.1") and not include "MIT,")
  }

  it should "report an AND with an unrecognized license as unrecognized" in {
    val r = LicenseResolver.resolve(config(), Seq(pkg("x", expr("MIT AND Zlib"))))
    r.problems.map(_.getClass) shouldBe Seq(classOf[LicenseProblem.Unrecognized])
  }

  it should "be authoritative over trove classifiers and free-form names" in {
    val r = LicenseResolver.resolve(config(), Seq(pkg("x", mit, expr("Apache-2.0"))))
    licensesOf(r) shouldBe Map("x" -> Seq("Apache-2.0"))
  }

  it should "fall back to the name when an expression is malformed" in {
    licensesOf(LicenseResolver.resolve(config(), Seq(pkg("x", expr("MIT License"))))) shouldBe
      Map("x" -> Seq("MIT"))
  }

  it should "not be mistaken for a free-form name, nor vice versa" in {
    // a free-form name with a lower-case "with" is looked up whole
    val c = config(
      """licenses += { id = "GPL-CPE", category = X, heading = "g", names = ["GPL version 2 with the Classpath Exception"] }"""
    )
    LicenseResolver
      .resolve(
        c,
        Seq(pkg("x", DeclaredLicense("GPL version 2 with the Classpath Exception", None)))
      )
      .problems
      .map(_.getClass) shouldBe Seq(classOf[LicenseProblem.Prohibited])
  }

  "an override" should "replace an expression's licenses, and be redundant only if it restates all of them" in {
    val c =
      config("""overrides = [{ artifacts = ["pypi:x"], license = "Apache-2.0", reason = "r" }]""")
    val r = LicenseResolver.resolve(c, Seq(pkg("x", expr("Apache-2.0 AND MIT"))))
    licensesOf(r) shouldBe Map("x" -> Seq("Apache-2.0"))
    r.redundantOverrides shouldBe empty
  }

  "configured notices" should "be included only when a matching component is bundled" in {
    val c = config(
      """notices = [{ artifacts = ["pypi:matplotlib"], heading = "Matplotlib", text = "  (c) 2012-  " }]"""
    )
    LicenseResolver
      .resolve(c, Seq(pkg("matplotlib", mit)))
      .notices
      .map(n => n.heading -> n.text) shouldBe
      Seq("Matplotlib" -> "(c) 2012-")
    LicenseResolver.resolve(c, Seq(pkg("numpy", mit))).notices shouldBe empty
  }

  "own content" should "trigger its source components without being listed" in {
    val c = config(
      """sources = [{ name = "icons", license = "MIT", kind = "asset", bundled-in = "org.apache.texera:frontend",
        |             url = "u", paths = ["a.png"] }]""".stripMargin
    )
    val own = BundledDependency(
      Gav("org.apache.texera", "frontend", ""),
      Ecosystem.Maven,
      "org.apache.texera:frontend",
      Nil
    )
    val r = LicenseResolver.resolve(c, Seq(own))
    r.sources.map(s => s.name -> s.asset) shouldBe Seq("icons" -> true)
    r.dependencies shouldBe empty
    r.problems shouldBe empty
  }
}
