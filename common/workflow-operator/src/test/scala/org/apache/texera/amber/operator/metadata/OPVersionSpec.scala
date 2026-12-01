/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.amber.operator.metadata

import org.apache.texera.amber.operator.filter.SpecializedFilterOpDesc
import org.apache.texera.amber.operator.sort.SortOpDesc
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.Properties
import scala.util.Using

/**
  * `OPVersion` answers an operator package's version from operator-versions.properties,
  * which the build (project/OperatorVersions.scala) generates from the operator source: a
  * SHA-256 of each package directory's files. No git is read at runtime, so the same source
  * gives the same versions in a clone, a worktree, the source tarball and a Docker image.
  *
  * The catalog cases enumerate the operators the metadata endpoint serves, so a new operator
  * is covered without editing this spec.
  */
class OPVersionSpec extends AnyFlatSpec with Matchers {

  /** operator-versions.properties as the build put it on the classpath. */
  private def generatedVersions: Properties = {
    val in = classOf[OPVersion].getResourceAsStream("operator-versions.properties")
    in should not be null
    val versions = new Properties()
    Using.resource(in)(stream => versions.load(stream))
    versions
  }

  behavior of "OPVersion"

  // -- the operator catalog ----------------------------------------------------

  it should "give every operator in the catalog a version of 64 lowercase hex characters" in {
    // The operators the metadata endpoint serves to the property panel.
    val operators = OperatorMetadataGenerator.allOperatorMetadata.operators
    operators should not be empty
    val unversioned = operators
      .filterNot(op => Option(op.operatorVersion).exists(_.matches("[0-9a-f]{64}")))
      .map(op => s"${op.operatorType}: ${op.operatorVersion}")
      .sorted
    unversioned shouldBe empty
  }

  it should "give operators in different packages different versions" in {
    val filter = new SpecializedFilterOpDesc
    val sort = new SortOpDesc
    filter.getClass.getPackage.getName should not be sort.getClass.getPackage.getName
    filter.operatorVersion should not be sort.operatorVersion
  }

  it should "match the entry for the operator's package in operator-versions.properties" in {
    val versions = generatedVersions
    val classByType = OperatorMetadataGenerator.operatorTypeMap.map(_.swap)
    val mismatches = OperatorMetadataGenerator.allOperatorMetadata.operators.flatMap { op =>
      val packageName = classByType(op.operatorType).getPackage.getName
      val expected = versions.getProperty(packageName)
      if (expected != null && expected == op.operatorVersion) None
      else Some(s"${op.operatorType} ($packageName): ${op.operatorVersion}, expected $expected")
    }
    mismatches shouldBe empty
  }

  // -- lookups by package name -------------------------------------------------

  it should "answer \"N/A\", never null, for an unknown package, on every call" in {
    val unknown = "org.apache.texera.amber.operator.nosuchoperator"
    generatedVersions.getProperty(unknown) shouldBe null
    val first = OPVersion.getVersion(unknown)
    first should not be null
    first shouldBe "N/A"
    OPVersion.getVersion(unknown) shouldBe first
  }

  it should "answer \"N/A\" for an empty name and for a package outside the operator tree" in {
    OPVersion.getVersion("") shouldBe "N/A"
    // the parent of the operator tree, a real package beside it, and a JDK package
    OPVersion.getVersion("org.apache.texera.amber") shouldBe "N/A"
    OPVersion.getVersion("org.apache.texera.amber.core.tuple") shouldBe "N/A"
    OPVersion.getVersion("java.lang") shouldBe "N/A"
    // a path instead of a package name: the keys are dotted package names only
    OPVersion.getVersion("org/apache/texera/amber/operator/filter") shouldBe "N/A"
  }

  it should "answer \"N/A\" for a null package name" in {
    OPVersion.getVersion(null) shouldBe "N/A"
  }
}
