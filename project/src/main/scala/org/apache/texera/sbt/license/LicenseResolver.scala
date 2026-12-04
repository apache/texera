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

/**
  * A dependency together with the licenses it is distributed under: one, or for a
  * component under several licenses at once (SPDX `AND`), each of them, the
  * primary one first.
  */
final case class ResolvedDependency(
    dependency: BundledDependency,
    licenses: Seq[LicenseSpec],
    overridden: Boolean
) {
  require(licenses.nonEmpty, s"${dependency.gav} resolved to no license")
  def license: LicenseSpec = licenses.head
}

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
      "bundled, but not a managed dependency, so its license cannot be determined from its metadata."
  }

  /** The metadata declares licenses, but none of them is in the configuration. */
  final case class Unrecognized(gav: Gav, declared: Seq[DeclaredLicense]) extends OfDependency {
    def message: String =
      s"no configured license matches the declared license(s) [${describe(declared)}]. " +
        "If it is a known license under another URL or name, add that to the license's `urls` or `names`; " +
        "otherwise review it and add an `overrides` entry."
  }

  /** The metadata declares no license at all. */
  final case class Undeclared(gav: Gav) extends OfDependency {
    def message: String =
      "its metadata declares no license. Review the project's license and add an `overrides` entry."
  }

  /** Every license choice the dependency offers includes ASF category X, so it may not be bundled. */
  final case class Prohibited(gav: Gav, licenses: Seq[LicenseSpec]) extends OfDependency {
    def message: String =
      s"only available under terms that include ${licenses.filter(_.category == AsfCategory.X).map(_.id).distinct.mkString(", ")}, " +
        "which the ASF does not allow in a distribution (category X, https://www.apache.org/legal/resolved.html#category-x)."
  }
}

/** The outcome of resolving every bundled dependency of one distribution. */
final case class LicenseResolution(
    dependencies: Seq[ResolvedDependency],
    sources: Seq[SourceComponent],
    problems: Seq[LicenseProblem],
    /** Overrides that matched a dependency whose metadata already resolves to the same license. */
    redundantOverrides: Seq[(Gav, LicenseOverride)],
    /** Configured NOTICE texts whose components are bundled. */
    notices: Seq[ConfiguredNotice] = Nil
)

object LicenseResolver {

  /**
    * @param bundled      every component in the distribution, including this project's own
    * @param unidentified distribution paths of bundled jars that are not managed dependencies
    */
  def resolve(
      config: LicenseConfig,
      bundled: Seq[BundledDependency],
      unidentified: Seq[String] = Nil
  ): LicenseResolution = {
    val thirdParty = bundled.filterNot(d => config.isExcluded(d.gav))
    val outcomes = thirdParty.map(d => d -> resolveOne(config, d))
    def ships(p: Gav => Boolean) = bundled.exists(d => p(d.gav))
    LicenseResolution(
      dependencies = outcomes.collect { case (_, Outcome(Some(r), _, _)) => r },
      sources = config.sources.filter(s => ships(s.bundledIn.matches)),
      problems = unidentified.map(LicenseProblem.Unidentified) ++ outcomes.flatMap(_._2.problem),
      redundantOverrides = outcomes.flatMap { case (d, o) => o.redundantOverride.map(d.gav -> _) },
      notices = config.notices.filter(n => ships(n.matches))
    )
  }

  private final case class Outcome(
      resolved: Option[ResolvedDependency],
      problem: Option[LicenseProblem],
      redundantOverride: Option[LicenseOverride]
  )

  private def resolveOne(config: LicenseConfig, dep: BundledDependency): Outcome = {
    val fromMetadata = fromDeclared(config, dep)
    config.overrides.find(_.matches(dep.gav)) match {
      case Some(o) =>
        val spec = config.license(o.license).get // validated when the configuration was loaded
        if (spec.category == AsfCategory.X)
          Outcome(None, Some(LicenseProblem.Prohibited(dep.gav, Seq(spec))), None)
        else {
          val redundant = fromMetadata match {
            case Right(r) if r.licenses == Seq(spec) => Some(o)
            case _                                   => None
          }
          Outcome(Some(ResolvedDependency(dep, Seq(spec), overridden = true)), None, redundant)
        }
      case None =>
        fromMetadata.fold(p => Outcome(None, Some(p), None), r => Outcome(Some(r), None, None))
    }
  }

  /**
    * The license choices a component's metadata offers, grouped by declared
    * license, in order. Each declared license is one choice, except an SPDX
    * expression, which offers one choice per `OR` alternative, each naming every
    * license that applies together (`AND`). When the metadata carries an SPDX
    * expression (PEP 639, npm), it is authoritative and the rest (trove
    * classifiers, free-form fields) is ignored.
    */
  def choices(dep: BundledDependency): Seq[Seq[Seq[DeclaredLicense]]] = {
    val declared =
      if (dep.declaredLicenses.exists(_.expression)) dep.declaredLicenses.filter(_.expression)
      else dep.declaredLicenses
    declared.map { d =>
      SpdxExpression.alternatives(d.name) match {
        case Some(alternatives) if SpdxExpression.isCompound(d.name) =>
          alternatives.map(_.map(term => DeclaredLicense(term, None, expression = true)))
        case _ => Seq(Seq(d))
      }
    }
  }

  /**
    * Picks the licenses to list a dependency under. Declared licenses are tried in
    * order and the first that may be distributed wins: POMs list the project's own
    * license first, and several entries can mean a choice (EPL-2.0 or GPL-2.0 with
    * the Classpath Exception) or the licenses of bundled pieces (Jersey lists ten),
    * so declaration order, not permissiveness, decides, as in the hyracks plugin.
    * Within one SPDX expression, though, `OR` is an explicit choice, so the
    * alternative with the most permissive ASF category is taken (A before B). An
    * alternative may be taken only if every license in it is configured and not
    * category X. If none may, an unrecognized license could still be part of a
    * permitted one, so that is reported before concluding the dependency is
    * prohibited.
    */
  private def fromDeclared(
      config: LicenseConfig,
      dep: BundledDependency
  ): Either[LicenseProblem, ResolvedDependency] =
    if (dep.declaredLicenses.isEmpty) Left(LicenseProblem.Undeclared(dep.gav))
    else {
      val looked = choices(dep).map(_.map(_.map(term => term -> config.lookup(term))))
      def permitted(choice: Seq[(DeclaredLicense, Option[LicenseSpec])]) =
        choice.forall { case (_, spec) => spec.exists(_.category != AsfCategory.X) }
      def strictness(choice: Seq[(DeclaredLicense, Option[LicenseSpec])]) =
        if (choice.forall(_._2.exists(_.category == AsfCategory.A))) 0 else 1
      looked.iterator.map(_.filter(permitted)).find(_.nonEmpty).map(_.minBy(strictness)) match {
        case Some(choice) =>
          Right(ResolvedDependency(dep, choice.flatMap(_._2).distinct, overridden = false))
        case None if looked.flatten.exists(_.exists(_._2.isEmpty)) =>
          Left(LicenseProblem.Unrecognized(dep.gav, dep.declaredLicenses))
        case None =>
          Left(LicenseProblem.Prohibited(dep.gav, looked.flatten.flatten.flatMap(_._2).distinct))
      }
    }
}
