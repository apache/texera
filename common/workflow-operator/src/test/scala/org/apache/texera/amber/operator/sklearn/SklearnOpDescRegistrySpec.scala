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

package org.apache.texera.amber.operator.sklearn

import org.apache.texera.amber.operator.sklearn.training._
import org.apache.texera.amber.pybuilder.PythonReflectionUtils
import org.scalatest.flatspec.AnyFlatSpec

/**
  * Pins the wiring (Python import statement + user-friendly model name) for
  * every concrete `SklearnClassifierOpDesc` and `SklearnTrainingOpDesc`. A
  * typo in either string would silently misroute downstream UI labels and
  * cause breakage in the generated Python pipeline.
  */
class SklearnOpDescRegistrySpec extends AnyFlatSpec {

  private def entries[T](models: List[SklearnModelCases.Model[T]]): List[(T, String, String)] =
    models.map(model => (model.create(), model.importStatement, model.name))

  private val classifierEntries = entries(SklearnModelCases.classifiers)
  private val trainingEntries = entries(SklearnModelCases.trainers)

  private def registerWiringSpecs[T](entries: Seq[(T, String, String)])(
      importsOf: T => String,
      nameOf: T => String
  ): Unit =
    entries.foreach {
      case (desc, expectedImport, expectedName) =>
        val cls = desc.getClass.getSimpleName
        cls should s"return import statement '$expectedImport'" in {
          assert(importsOf(desc) == expectedImport)
        }
        it should s"return user-friendly model name '$expectedName'" in {
          assert(nameOf(desc) == expectedName)
        }
    }

  registerWiringSpecs(classifierEntries)(_.getImportStatements, _.getUserFriendlyModelName)

  "SklearnClassifierOpDesc" should "embed the import statement into generatePythonCode for a concrete subclass" in {
    val desc = new SklearnLogisticRegressionOpDesc()
    desc.target = "y"
    desc.countVectorizer = false
    // `tfidfTransformer` is defined on the shared base class, defaults to false.
    val code = desc.generatePythonCode()
    assert(code.contains("from sklearn.linear_model import LogisticRegression"))
    // Classifier OpDescs emit a UDFTableOperator pipeline.
    assert(code.contains("ProcessTableOperator"))
  }

  registerWiringSpecs(trainingEntries)(_.getImportStatements, _.getUserFriendlyModelName)

  "SklearnTrainingOpDesc" should "embed the import statement into generatePythonCode for a concrete subclass" in {
    val desc = new SklearnTrainingLogisticRegressionOpDesc()
    desc.target = "y"
    desc.countVectorizer = false
    desc.tfidfTransformer = false
    val code = desc.generatePythonCode()
    assert(code.contains("from sklearn.linear_model import LogisticRegression"))
    assert(code.contains("ProcessTableOperator"))
  }

  // ---------------------------------------------------------------------------
  // Completeness — guard against a new subclass silently bypassing this spec
  // ---------------------------------------------------------------------------
  //
  // Reuse the same classpath scanner that PythonCodeRawInvalidTextSpec uses,
  // so the two suites agree on what counts as a "concrete" descriptor.

  private def scanConcrete[T](base: Class[T], pkg: String): Set[Class[_]] =
    PythonReflectionUtils
      .scanCandidates(
        base = base,
        acceptPackages = Seq(pkg),
        classLoader = Thread.currentThread().getContextClassLoader
      )
      .toSet

  private def assertRegistryCoversConcrete[T](
      entryName: String,
      base: Class[T],
      pkg: String,
      entries: Seq[(T, String, String)]
  ): Unit = {
    val scanned = scanConcrete(base, pkg)
    val tested = entries.map(_._1.getClass).toSet[Class[_]]
    val missing = scanned.diff(tested)
    val extra = tested.diff(scanned)
    assert(
      missing.isEmpty && extra.isEmpty,
      s"$entryName drift — missing on classpath: ${missing
        .map(_.getName)}, no longer concrete: ${extra.map(_.getName)}"
    )
  }

  "classifierEntries" should
    "cover every concrete SklearnClassifierOpDesc subclass on the classpath" in {
    assertRegistryCoversConcrete(
      "classifierEntries",
      classOf[SklearnClassifierOpDesc],
      "org.apache.texera.amber.operator.sklearn",
      classifierEntries
    )
  }

  "trainingEntries" should
    "cover every concrete SklearnTrainingOpDesc subclass on the classpath" in {
    assertRegistryCoversConcrete(
      "trainingEntries",
      classOf[SklearnTrainingOpDesc],
      "org.apache.texera.amber.operator.sklearn.training",
      trainingEntries
    )
  }
}
