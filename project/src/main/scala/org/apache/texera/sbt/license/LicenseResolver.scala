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

/** A dependency together with the license it is distributed under. */
final case class ResolvedDependency(
    dependency: BundledDependency,
    license: LicenseSpec,
    overridden: Boolean
)

/** Something that keeps a distribution's LICENSE from being trustworthy. */
sealed trait LicenseProblem {

  /** The dependency (or jar) the problem is about. */
  def subject: String
  def message: String
  override def toString: String = s"$subject: $message"
}

object LicenseProblem {
  private def describe(declared: Seq[DeclaredLicense]): String =
    declared.map(d => d.name + d.url.map(u => s" <$u>").getOrElse("")).mkString("; ")

  sealed trait OfDependency extends LicenseProblem {
    def gav: Gav
    def subject: String = gav.toString
  }

  /** A jar in the distribution that no resolved dependency accounts for, so its provenance is unknown. */
  final case class Unidentified(path: String) extends LicenseProblem {
    def subject: String = path
    def message: String =
      "bundled, but not a managed dependency, so its license cannot be determined from POM metadata."
  }

  /** The POM declares licenses, but none of them is in the configuration. */
  final case class Unrecognized(gav: Gav, declared: Seq[DeclaredLicense]) extends OfDependency {
    def message: String =
      s"no configured license matches the POM's license(s) [${describe(declared)}]. " +
        "If it is a known license under another URL or name, add that to the license's `urls` or `names`; " +
        "otherwise review it and add an `overrides` entry."
  }

  /** The POM declares no license at all. */
  final case class Undeclared(gav: Gav) extends OfDependency {
    def message: String =
      "the POM declares no license. Review the project's license and add an `overrides` entry."
  }

  /** Every license the dependency is offered under is ASF category X, so it may not be bundled. */
  final case class Prohibited(gav: Gav, licenses: Seq[LicenseSpec]) extends OfDependency {
    def message: String =
      s"only available under ${licenses.map(_.id).distinct.mkString(", ")}, which the ASF does not allow " +
        "in a distribution (category X, https://www.apache.org/legal/resolved.html#category-x)."
  }
}

/** The outcome of resolving every bundled dependency of one distribution. */
final case class LicenseResolution(
    dependencies: Seq[ResolvedDependency],
    sources: Seq[SourceComponent],
    problems: Seq[LicenseProblem],
    /** Overrides that matched a dependency whose POM metadata already resolves to the same license. */
    redundantOverrides: Seq[(Gav, LicenseOverride)]
)

object LicenseResolver {

  /**
    * @param bundled      every managed dependency in the distribution, including this project's own
    * @param unidentified distribution paths of bundled jars that are not managed dependencies
    */
  def resolve(
      config: LicenseConfig,
      bundled: Seq[BundledDependency],
      unidentified: Seq[String] = Nil
  ): LicenseResolution = {
    val thirdParty = bundled.filterNot(d => config.isExcluded(d.gav))
    val outcomes = thirdParty.map(d => d -> resolveOne(config, d))
    val sources = config.sources.filter(s => bundled.exists(d => s.bundledIn.matches(d.gav)))
    LicenseResolution(
      dependencies = outcomes.collect { case (_, Outcome(Some(r), _, _)) => r },
      sources = sources,
      problems = unidentified.map(LicenseProblem.Unidentified) ++ outcomes.flatMap(_._2.problem),
      redundantOverrides = outcomes.flatMap { case (d, o) => o.redundantOverride.map(d.gav -> _) }
    )
  }

  private final case class Outcome(
      resolved: Option[ResolvedDependency],
      problem: Option[LicenseProblem],
      redundantOverride: Option[LicenseOverride]
  )

  private def resolveOne(config: LicenseConfig, dep: BundledDependency): Outcome = {
    val fromPom = fromDeclared(config, dep)
    config.overrides.find(_.matches(dep.gav)) match {
      case Some(o) =>
        val spec = config.license(o.license).get // validated when the configuration was loaded
        if (spec.category == AsfCategory.X)
          Outcome(None, Some(LicenseProblem.Prohibited(dep.gav, Seq(spec))), None)
        else {
          val redundant = fromPom match {
            case Right(r) if r.license.id == spec.id => Some(o)
            case _                                   => None
          }
          Outcome(Some(ResolvedDependency(dep, spec, overridden = true)), None, redundant)
        }
      case None =>
        fromPom.fold(p => Outcome(None, Some(p), None), r => Outcome(Some(r), None, None))
    }
  }

  /**
    * Picks the license to list a dependency under from its POM: the first declared
    * license that is configured and may be distributed. POMs list the project's own
    * license first; several entries can mean a choice (EPL-2.0 or GPL-2.0 with the
    * Classpath Exception) or the licenses of bundled pieces (Jersey lists ten), so
    * declaration order, not permissiveness, decides, as in the hyracks plugin. If no
    * declared license may be distributed, an unrecognized one could still be a
    * permitted alternative, so that is reported before concluding the dependency is
    * prohibited.
    */
  private def fromDeclared(
      config: LicenseConfig,
      dep: BundledDependency
  ): Either[LicenseProblem, ResolvedDependency] =
    if (dep.declaredLicenses.isEmpty) Left(LicenseProblem.Undeclared(dep.gav))
    else {
      val looked = dep.declaredLicenses.map(d => d -> config.lookup(d))
      val known = looked.flatMap(_._2)
      known.find(_.category != AsfCategory.X) match {
        case Some(spec) => Right(ResolvedDependency(dep, spec, overridden = false))
        case None if looked.exists(_._2.isEmpty) =>
          Left(LicenseProblem.Unrecognized(dep.gav, dep.declaredLicenses))
        case None => Left(LicenseProblem.Prohibited(dep.gav, known))
      }
    }
}
