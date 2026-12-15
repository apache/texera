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

package org.apache.texera.amber.operator.udf

import com.fasterxml.jackson.annotation.JsonSubTypes
import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.executor.{JavaRuntimeCompilation, OpExecWithCode}
import org.apache.texera.amber.core.storage.RepositoryVersionResolver
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{PhysicalOp, RepositoryMounts}
import org.apache.texera.amber.operator.LogicalOp
import org.apache.texera.amber.operator.udf.java.{JavaUDFOpDesc, JavaUdfUiParameterInjector}
import org.apache.texera.amber.operator.udf.python.source.PythonUDFSourceOpDescV2
import org.apache.texera.amber.operator.udf.python.{
  DualInputPortsPythonUDFOpDescV2,
  PythonUDFOpDescV2,
  PythonUdfUiParameterInjector
}
import org.apache.texera.amber.operator.udf.r.{
  RUDFOpDesc,
  RUDFSourceOpDesc,
  RUdfUiParameterInjector
}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import _root_.java.nio.file.{Path, Paths}
import scala.collection.mutable.ListBuffer

/** The datasets and models that a UDF of any language names, from the parameter to its code. */
class UdfUiParameterSupportSpec extends AnyFlatSpec with Matchers {

  private type Udf = LogicalOp with UdfUiParameterSupport
  private type Inject = (String, List[UiUDFParameter]) => String

  private val datasetPath = "/dataset/owner@test.com/sales/v1"
  private val modelPath = "/model/owner@test.com/iris/v2"
  private val resolver: RepositoryVersionResolver = {
    case `datasetPath` => ("dataset-1", "d4t4")
    case `modelPath`   => ("model-1", "m0d3l")
    case path          => throw new FileNotFoundException(path)
  }
  private def mountPointOf(locator: String): Path = {
    val (repository, commit) = RepositoryMounts.parseLocator(locator)
    Paths.get("/mnt/unit", repository, commit)
  }

  private def parameter(name: String, inputType: String, value: String): UiUDFParameter = {
    val parameter = new UiUDFParameter
    parameter.attribute = new Attribute(name, AttributeType.STRING)
    parameter.inputType = inputType
    parameter.value = value
    parameter
  }

  // The dataset is read through two parameters, and one value only looks like its repository.
  private def parameters(dataset: String, model: String): List[UiUDFParameter] =
    List(
      parameter("DATA", "dataset", dataset),
      parameter("MODEL", "model", model),
      parameter("AGAIN", "dataset", dataset),
      parameter("label", "", "dataset-1")
    )

  private val pythonCode =
    """from pytexera import *
      |
      |class ProcessTupleOperator(UDFOperatorV2):
      |    def process_tuple(self, tuple_, port):
      |        yield tuple_
      |""".stripMargin
  private val rCode = "function() { data.frame() }"
  private val javaCode =
    """import org.apache.texera.amber.operator.udf.java.UiParameter;
      |public class JavaUDFOpExec {
      |  @UiParameter(value="DATA", resource="dataset") public String data;
      |  @UiParameter(value="MODEL", resource="model") public String model;
      |  @UiParameter(value="AGAIN", resource="dataset") public String again;
      |  @UiParameter("label") public String label;
      |}
      |""".stripMargin

  private def python(udf: PythonUDFOpDescV2): Udf = { udf.code = pythonCode; udf }
  private def r(udf: RUDFOpDesc, tupleApi: Boolean): Udf = {
    udf.code = rCode
    udf.useTupleAPI = tupleApi
    udf
  }
  private def r(udf: RUDFSourceOpDesc, tupleApi: Boolean): Udf = {
    udf.code = rCode
    udf.useTupleAPI = tupleApi
    udf
  }
  private def java(workers: Int): Udf = {
    val udf = new JavaUDFOpDesc
    udf.code = javaCode
    udf.workers = workers
    udf
  }

  /** Every UDF operator: how to make it, its code and language, and what injects its parameters. */
  private val udfs: List[(() => Udf, String, String, Inject)] = List(
    (
      () => python(new PythonUDFOpDescV2),
      pythonCode,
      "python",
      PythonUdfUiParameterInjector.inject
    ),
    (
      () => {
        val udf = new DualInputPortsPythonUDFOpDescV2
        udf.code = pythonCode
        udf
      },
      pythonCode,
      "python",
      PythonUdfUiParameterInjector.inject
    ),
    (
      () => {
        val udf = new PythonUDFSourceOpDescV2
        udf.code = pythonCode
        udf
      },
      pythonCode,
      "python",
      PythonUdfUiParameterInjector.inject
    ),
    (() => r(new RUDFOpDesc, tupleApi = true), rCode, "r-tuple", RUdfUiParameterInjector.inject),
    (() => r(new RUDFOpDesc, tupleApi = false), rCode, "r-table", RUdfUiParameterInjector.inject),
    (
      () => r(new RUDFSourceOpDesc, tupleApi = true),
      rCode,
      "r-tuple",
      RUdfUiParameterInjector.inject
    ),
    (
      () => r(new RUDFSourceOpDesc, tupleApi = false),
      rCode,
      "r-table",
      RUdfUiParameterInjector.inject
    ),
    (() => java(workers = 1), javaCode, "java", JavaUdfUiParameterInjector.inject),
    (() => java(workers = 2), javaCode, "java", JavaUdfUiParameterInjector.inject)
  )

  private def physicalOpOf(udf: Udf): PhysicalOp =
    udf.getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1))

  "This spec" should "cover every operator that takes parameters" in {
    val operatorsWithParameters = classOf[LogicalOp]
      .getAnnotation(classOf[JsonSubTypes])
      .value
      .map(_.value)
      .filter(classOf[UdfUiParameterSupport].isAssignableFrom)
    val covered = udfs.map { case (make, _, _, _) => make().getClass }
    covered.toSet shouldBe operatorsWithParameters.toSet
  }

  "A UDF" should "name the repository of each dataset and model in the plan of an execution" in {
    udfs.foreach {
      case (make, code, language, inject) =>
        withClue(s"$language, ${make().getClass.getSimpleName}: ") {
          val udf = make()
          udf.uiParameters = parameters(datasetPath, modelPath)
          udf.resolveRepositoryVersions(resolver)
          val op = physicalOpOf(udf)

          op.repositoryMounts shouldBe
            Some(RepositoryMounts(Set("dataset-1:d4t4", "model-1:m0d3l")))
          op.opExecInitInfo shouldBe
            OpExecWithCode(inject(code, parameters("dataset-1:d4t4", "model-1:m0d3l")), language)

          // The unit that executes the plan hands its workers the directories that it mounts.
          UdfMountPoints.replaceLocators(op, mountPointOf) shouldBe op.copy(opExecInitInfo =
            OpExecWithCode(
              inject(code, parameters("/mnt/unit/dataset-1/d4t4", "/mnt/unit/model-1/m0d3l")),
              language
            )
          )
        }
    }
  }

  it should "name the versions as they were selected while the workflow is edited" in {
    udfs.foreach {
      case (make, code, language, inject) =>
        withClue(s"$language, ${make().getClass.getSimpleName}: ") {
          val udf = make()
          udf.uiParameters = parameters(datasetPath, modelPath)
          val op = physicalOpOf(udf)

          op.repositoryMounts shouldBe None
          op.opExecInitInfo shouldBe
            OpExecWithCode(inject(code, parameters(datasetPath, modelPath)), language)
        }
    }
  }

  it should "look up each version once, and none when it names none" in {
    val asked = ListBuffer.empty[String]
    val udf = python(new PythonUDFOpDescV2)
    udf.uiParameters = parameters(s" $datasetPath ", modelPath)
    udf.resolveRepositoryVersions { path =>
      asked += path
      resolver.resolve(path)
    }
    asked.toList shouldBe List(datasetPath, modelPath)

    val own = python(new PythonUDFOpDescV2)
    own.uiParameters = List(parameter("label", "", "dataset-1:d4t4"))
    own.resolveRepositoryVersions(_ => fail("there is nothing to resolve"))
    val op = physicalOpOf(own)
    op.repositoryMounts shouldBe None
    val unchanged =
      UdfMountPoints.replaceLocators(op, _ => fail("there is no mount point to ask for"))
    unchanged should be theSameInstanceAs op

    own.uiParameters = null
    own.resolveRepositoryVersions(_ => fail("there is nothing to resolve"))
    physicalOpOf(own).opExecInitInfo shouldBe OpExecWithCode(pythonCode, "python")
  }

  it should "reject a dataset for code in a language that has no parameters" in {
    val udf = python(new PythonUDFOpDescV2)
    udf.setOperatorId("udf")
    udf.uiParameters = List(parameter("DATA", "dataset", datasetPath))
    udf.resolveRepositoryVersions(resolver)
    val op = physicalOpOf(udf).copy(opExecInitInfo = OpExecWithCode("code", "scala"))
    the[IllegalArgumentException] thrownBy UdfMountPoints.replaceLocators(op, mountPointOf) should
      have message "Operator udf-main reads a dataset or model, but its code is in scala, which " +
      "has no parameters."
  }

  it should "report a version that does not resolve, or that was not selected" in {
    val udf = python(new PythonUDFOpDescV2)
    udf.uiParameters = List(parameter("DATA", "dataset", "/dataset/owner@test.com/sales/v9"))
    the[FileNotFoundException] thrownBy udf.resolveRepositoryVersions(resolver) should have message
      new FileNotFoundException("/dataset/owner@test.com/sales/v9").getMessage

    Seq(null, "", "  ").foreach { unselected =>
      udf.uiParameters = List(parameter("DATA", "dataset", unselected))
      val message = "No dataset selected for the parameter 'DATA'."
      the[RuntimeException] thrownBy udf.resolveRepositoryVersions(
        resolver
      ) should have message message
      the[RuntimeException] thrownBy physicalOpOf(udf) should have message message
    }
  }

  it should "keep what was looked up out of its JSON" in {
    val udf = python(new PythonUDFOpDescV2)
    udf.uiParameters = parameters(datasetPath, modelPath)
    val before = objectMapper.writeValueAsString(udf)
    udf.resolveRepositoryVersions(resolver)
    objectMapper.writeValueAsString(udf) shouldBe before
  }

  "A Java UDF" should "start with the directories in its fields" in {
    val udf = java(workers = 1)
    udf.uiParameters = parameters(datasetPath, modelPath)
    udf.resolveRepositoryVersions(resolver)
    val OpExecWithCode(code, _) =
      UdfMountPoints.replaceLocators(physicalOpOf(udf), mountPointOf).opExecInitInfo: @unchecked
    val compiled = JavaRuntimeCompilation.compileCode(code)
    val instance = compiled.getDeclaredConstructor().newInstance()
    def valueOf(field: String): Any = compiled.getField(field).get(instance)
    valueOf("data") shouldBe "/mnt/unit/dataset-1/d4t4"
    valueOf("model") shouldBe "/mnt/unit/model-1/m0d3l"
    valueOf("again") shouldBe "/mnt/unit/dataset-1/d4t4"
    valueOf("label") shouldBe "dataset-1"
  }
}
