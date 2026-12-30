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
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import _root_.java.nio.file.{Files, Paths}
import _root_.java.util.concurrent.TimeUnit
import scala.collection.mutable.ListBuffer
import scala.util.Try

/** The datasets and models that a UDF of any language names, from the parameter to its code. */
class UdfUiParameterSupportSpec extends AnyFlatSpec with Matchers {

  private type Inject = (String, List[UiUDFParameter], Map[String, String]) => String

  private val datasetPath = "/dataset/owner@test.com/sales/v1"
  private val modelPath = "/model/owner@test.com/iris/v2"
  private val resolver: RepositoryVersionResolver = {
    case `datasetPath` => ("dataset-1", "d4t4")
    case `modelPath`   => ("model-1", "m0d3l")
    case path          => throw new FileNotFoundException(path)
  }
  private val mountPaths =
    Map("DATA" -> "dataset-1/d4t4", "MODEL" -> "model-1/m0d3l", "AGAIN" -> "dataset-1/d4t4")

  private def parameter(name: String, inputType: String, value: String): UiUDFParameter = {
    val parameter = new UiUDFParameter
    parameter.attribute = new Attribute(name, AttributeType.STRING)
    parameter.inputType = inputType
    parameter.value = value
    parameter
  }

  // The dataset is read through two parameters, and the last one only has its path as a text.
  private val parameters: List[UiUDFParameter] =
    List(
      parameter("DATA", "dataset", s" $datasetPath "),
      parameter("MODEL", "model", modelPath),
      parameter("AGAIN", "dataset", datasetPath),
      parameter("label", "", datasetPath)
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

  private def python(udf: PythonUDFOpDescV2): UdfUiParameterSupport = { udf.code = pythonCode; udf }
  private def r(udf: RUDFOpDesc, tupleApi: Boolean, workers: Int = 1): UdfUiParameterSupport = {
    udf.code = rCode
    udf.useTupleAPI = tupleApi
    udf.workers = workers
    udf
  }
  private def r(udf: RUDFSourceOpDesc, tupleApi: Boolean): UdfUiParameterSupport = {
    udf.code = rCode
    udf.useTupleAPI = tupleApi
    udf
  }
  private def java(workers: Int): UdfUiParameterSupport = {
    val udf = new JavaUDFOpDesc
    udf.code = javaCode
    udf.workers = workers
    udf
  }

  /** Every UDF operator: how to make it, its code and language, and what injects its parameters. */
  private val udfs: List[(() => UdfUiParameterSupport, String, String, Inject)] = List(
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
      () => r(new RUDFOpDesc, tupleApi = true, workers = 2),
      rCode,
      "r-tuple",
      RUdfUiParameterInjector.inject
    ),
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

  private def physicalOpOf(
      udf: UdfUiParameterSupport,
      locators: Map[String, String] = Map.empty
  ): PhysicalOp =
    udf.getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1), locators)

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
          udf.uiParameters = parameters
          // What another UDF of the workflow reads was looked up too.
          val locators = udf.resolveRepositoryVersions(resolver) + ("/dataset/x/y/v1" -> "other:1")
          val op = physicalOpOf(udf, locators)

          op.repositoryMounts shouldBe
            Some(RepositoryMounts(Set("dataset-1:d4t4", "model-1:m0d3l")))
          op.opExecInitInfo shouldBe OpExecWithCode(inject(code, parameters, mountPaths), language)
          udf
            .getPhysicalPlan(WorkflowIdentity(1), ExecutionIdentity(1), locators)
            .operators
            .map(op => (op.opExecInitInfo, op.repositoryMounts)) shouldBe
            Set((op.opExecInitInfo, op.repositoryMounts))
        }
    }
  }

  it should "name the versions as they were selected while the workflow is edited" in {
    udfs.foreach {
      case (make, code, language, inject) =>
        withClue(s"$language, ${make().getClass.getSimpleName}: ") {
          val udf = make()
          udf.uiParameters = parameters
          // An earlier execution of the same descriptor leaves nothing behind.
          physicalOpOf(udf, udf.resolveRepositoryVersions(resolver))
          val op = udf.getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1))

          op.repositoryMounts shouldBe None
          op.opExecInitInfo shouldBe OpExecWithCode(inject(code, parameters, Map.empty), language)
        }
    }
  }

  it should "look up each version once, and none when it names none" in {
    val asked = ListBuffer.empty[String]
    val udf = python(new PythonUDFOpDescV2)
    udf.uiParameters = parameters
    udf.resolveRepositoryVersions { path =>
      asked += path
      resolver.resolve(path)
    } shouldBe Map(datasetPath -> "dataset-1:d4t4", modelPath -> "model-1:m0d3l")
    asked.toList shouldBe List(datasetPath, modelPath)

    udf.uiParameters = List(parameter("label", "", datasetPath))
    udf.resolveRepositoryVersions(_ => fail("there is nothing to look up")) shouldBe empty
    physicalOpOf(udf, Map(datasetPath -> "dataset-1:d4t4")).repositoryMounts shouldBe None

    udf.uiParameters = null
    udf.resolveRepositoryVersions(_ => fail("there is nothing to look up")) shouldBe empty
    physicalOpOf(udf).opExecInitInfo shouldBe OpExecWithCode(pythonCode, "python")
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

  it should "report a dataset parameter without an attribute, whether or not it was looked up" in {
    val udf = python(new PythonUDFOpDescV2)
    val nameless = parameter("DATA", "dataset", datasetPath)
    nameless.attribute = null
    udf.uiParameters = List(nameless)
    Seq(Map.empty[String, String], udf.resolveRepositoryVersions(resolver)).foreach { locators =>
      the[RuntimeException] thrownBy physicalOpOf(udf, locators) should have message
        "UiParameter attribute is required."
    }
  }

  // ----- the code asks the unit that runs it for the directories -----

  private val units = List("/mnt/unit-5", "/mnt/another unit")

  /** The code of `udf` in the plan of an execution, which is the same for every unit. */
  private def codeOf(udf: UdfUiParameterSupport): String = {
    udf.uiParameters = parameters
    physicalOpOf(udf, udf.resolveRepositoryVersions(resolver)).opExecInitInfo
      .asInstanceOf[OpExecWithCode]
      .code
  }

  /**
    * What `command` prints when it runs on the unit that mounts repositories in `mountRoot`. Its
    * paths have a `/` between the directories, also on Windows.
    */
  private def outputOnUnit(mountRoot: String, command: String*): List[String] = {
    val output = Files.createTempFile("udf-on-unit-", ".log")
    val builder = new ProcessBuilder(command: _*)
      .redirectErrorStream(true)
      .redirectOutput(output.toFile)
    builder.environment().put("TEXERA_MOUNT_IN_POD_ROOT", mountRoot)
    val process = builder.start()
    try {
      process.waitFor(60, TimeUnit.SECONDS) shouldBe true
      withClue(Files.readString(output)) { process.exitValue() shouldBe 0 }
      Files.readString(output).replace('\\', '/').linesIterator.toList
    } finally {
      process.destroyForcibly()
      Files.deleteIfExists(output)
    }
  }

  private def valuesOnUnit(mountRoot: String): List[String] =
    List(
      s"$mountRoot/dataset-1/d4t4",
      s"$mountRoot/model-1/m0d3l",
      s"$mountRoot/dataset-1/d4t4",
      datasetPath
    )

  private def withFile(name: String, content: String)(test: String => Unit): Unit = {
    val file = Files.createTempFile(name, null)
    try {
      Files.writeString(file, content)
      test(file.toString)
    } finally Files.deleteIfExists(file)
  }

  "The code of a Python UDF" should "read from the directories of the unit that it runs on" in {
    val interpreter = List("python3", "python")
      .find(name => Try(outputOnUnit("/", name, "--version")).isSuccess)
      .getOrElse(cancel("there is no Python to run the code with"))
    // The two names that the code uses of the package that it imports.
    val stub =
      """import base64
        |def overrides(method): return method
        |class UDFOperatorV2:
        |    def decode_python_template(self, data): return base64.b64decode(data).decode("utf-8")
        |""".stripMargin
    val code = codeOf(python(new PythonUDFOpDescV2))
      .replace("from pytexera import *", stub + "from typing import Any, Dict")
    val printValues =
      "for value in ProcessTupleOperator()._texera_injected_ui_parameters().values(): print(value)"
    withFile("udf", s"$code\n$printValues\n") { file =>
      units.foreach(unit => outputOnUnit(unit, interpreter, file) shouldBe valuesOnUnit(unit))
    }
  }

  "The code of a Java UDF" should "read from the directories of the unit that it runs on" in {
    // In an argument file, because the class path is too long for a command line on Windows.
    val classPath = System.getProperty("java.class.path").replace('\\', '/')
    withFile("class-path", "-cp \"" + classPath + "\"") { arguments =>
      withFile("udf", codeOf(java(workers = 1))) { file =>
        units.foreach { unit =>
          outputOnUnit(
            unit,
            Paths.get(System.getProperty("java.home"), "bin", "java").toString,
            s"@$arguments",
            "org.apache.texera.amber.operator.udf.JavaUdfFieldsProbe",
            file
          ) shouldBe valuesOnUnit(unit)
        }
      }
    }
  }
}

/** Prints the fields of the Java UDF in the file that it is given, as a worker creates the UDF. */
object JavaUdfFieldsProbe {
  def main(args: Array[String]): Unit = {
    val compiled = JavaRuntimeCompilation.compileCode(Files.readString(Paths.get(args.head)))
    val udf = compiled.getDeclaredConstructor().newInstance()
    Seq("data", "model", "again", "label").foreach(field =>
      println(compiled.getField(field).get(udf))
    )
  }
}
