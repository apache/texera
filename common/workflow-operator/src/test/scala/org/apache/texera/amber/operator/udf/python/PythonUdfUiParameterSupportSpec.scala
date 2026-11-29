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

package org.apache.texera.amber.operator.udf.python

import org.apache.texera.amber.operator.udf.UiUDFParameter

import org.apache.commons.vfs2.FileNotFoundException
import org.apache.texera.amber.core.executor.{OpExecWithCode, JavaRuntimeCompilation}
import org.apache.texera.amber.operator.udf.java.JavaUDFOpDesc
import org.apache.texera.amber.core.storage.RepositoryMountManager
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.common.config.EnvironmentalVariable
import org.apache.texera.amber.operator.udf.r.{
  RUDFOpDesc,
  RUDFSourceOpDesc,
  RUdfUiParameterInjector
}
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.daos.{
  DatasetDao,
  DatasetVersionDao,
  ModelDao,
  ModelVersionDao,
  UserDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  Dataset,
  DatasetVersion,
  Model,
  ModelVersion,
  User
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.Paths

/** Forces a Python UDF's execution-time binding against real dataset and model rows. */
class PythonUdfUiParameterSupportSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB {

  private val owner: User = {
    val user = new User
    user.setUid(1)
    user.setName("owner")
    user.setEmail("owner@test.com")
    user.setRole(UserRoleEnum.ADMIN)
    user
  }

  private val dataset: Dataset = {
    val dataset = new Dataset
    dataset.setDid(1)
    dataset.setName("sales")
    dataset.setRepositoryName("dataset-1")
    dataset.setDescription("")
    dataset.setIsPublic(false)
    dataset.setOwnerUid(owner.getUid)
    dataset
  }

  private val datasetVersion: DatasetVersion = {
    val version = new DatasetVersion
    version.setDvid(1)
    version.setDid(dataset.getDid)
    version.setName("v1")
    version.setCreatorUid(owner.getUid)
    version.setVersionHash("d4t4")
    version
  }

  private val model: Model = {
    val model = new Model
    model.setMid(1)
    model.setName("iris")
    model.setRepositoryName("model-1")
    model.setDescription("")
    model.setIsPublic(false)
    model.setIsDownloadable(true)
    model.setOwnerUid(owner.getUid)
    model
  }

  private val modelVersion: ModelVersion = {
    val version = new ModelVersion
    version.setMvid(1)
    version.setMid(model.getMid)
    version.setName("v2")
    version.setCreatorUid(owner.getUid)
    version.setVersionHash("m0d3l")
    version
  }

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    val config = getDSLContext.configuration()
    new UserDao(config).insert(owner)
    new DatasetDao(config).insert(dataset)
    new DatasetVersionDao(config).insert(datasetVersion)
    new ModelDao(config).insert(model)
    new ModelVersionDao(config).insert(modelVersion)
  }

  override protected def afterAll(): Unit = closeConnectionPool()

  private val code =
    """from pytexera import *
      |
      |class ProcessTupleOperator(UDFOperatorV2):
      |    def process_tuple(self, tuple_, port):
      |        yield tuple_
      |""".stripMargin

  private def parameter(
      name: String,
      attributeType: AttributeType,
      inputType: String,
      value: String
  ): UiUDFParameter = {
    val parameter = new UiUDFParameter
    parameter.attribute = new Attribute(name, attributeType)
    parameter.inputType = inputType
    parameter.value = value
    parameter
  }

  // The in-pod mount manager, given the root the chart passes to each computing-unit pod.
  private val podMounts = new RepositoryMountManager(
    Map(EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT -> "/mnt/texera-mounts").get,
    (_, _, _) => (),
    _ => false,
    0
  )

  private def udfWith(parameters: UiUDFParameter*): PythonUDFOpDescV2 = {
    val udf = new PythonUDFOpDescV2 {
      override protected def mounts: RepositoryMountManager = podMounts
    }
    udf.code = code
    udf.uiParameters = parameters.toList
    udf
  }

  // The version the user browsed to, and a file inside it: what each dataset kind carries.
  private val datasetVersionPath = "/dataset/owner@test.com/sales/v1"
  private val datasetFile = s"$datasetVersionPath/reads.csv"

  "A Python UDF's execution-time binding" should
    "hand workers the mount directory of every model it names, and each dataset path as chosen" in {
    val count = parameter("count", AttributeType.INTEGER, "", "7")
    val op = udfWith(
      parameter("DATA", AttributeType.STRING, "dataset", datasetVersionPath),
      parameter("READS", AttributeType.STRING, "dataset_file", datasetFile),
      parameter("MODEL", AttributeType.STRING, "model", "/model/owner@test.com/iris/v2"),
      count
    ).getPhysicalOp(WorkflowIdentity(1L), ExecutionIdentity(1L))

    // Only the model is mounted, though the dataset these paths name exists and could be.
    op.mountLocators shouldBe Set("model-1:m0d3l")
    val bound = PythonUdfUiParameterInjector.inject(
      code,
      List(
        parameter("DATA", AttributeType.STRING, "dataset", datasetVersionPath),
        parameter("READS", AttributeType.STRING, "dataset_file", datasetFile),
        parameter(
          "MODEL",
          AttributeType.STRING,
          "model",
          Paths.get("/mnt/texera-mounts/model-1/m0d3l").toString
        ),
        count
      )
    )
    op.executableOpExecInitInfo shouldBe OpExecWithCode(bound, "python")
    // The compile-time view still names the version; only the run sees the mount.
    op.opExecInitInfo should not be op.executableOpExecInitInfo
  }

  it should "leave a UDF that names only datasets with nothing to bind" in {
    // Neither kind mounts, so a workflow built from them runs on a local deployment too.
    val op = udfWith(
      parameter("DATA", AttributeType.STRING, "dataset", datasetVersionPath),
      parameter("READS", AttributeType.STRING, "dataset_file", datasetFile)
    ).getPhysicalOp(WorkflowIdentity(1L), ExecutionIdentity(1L))

    op.executionTimeBinding shouldBe None
    op.mountLocators shouldBe empty
    op.executableOpExecInitInfo shouldBe op.opExecInitInfo
  }

  it should "report a version that no longer exists when the run starts, not while editing" in {
    val op = udfWith(
      parameter("MODEL", AttributeType.STRING, "model", "/model/owner@test.com/iris/v9")
    ).getPhysicalOp(WorkflowIdentity(1L), ExecutionIdentity(1L))

    val failure = the[FileNotFoundException] thrownBy op.mountLocators
    failure.getMessage should include("/model/owner@test.com/iris/v9")
  }

  // R and Java mount every resource kind, datasets included: the two sections below pin that.

  "An R UDF's execution-time binding" should "resolve resource selections for both operators and APIs" in {
    for (source <- Seq(false, true); tuple <- Seq(false, true)) {
      val parameters = List(
        parameter("DATA", AttributeType.STRING, "dataset", "/dataset/owner@test.com/sales/v1"),
        parameter("MODEL", AttributeType.STRING, "model", "/model/owner@test.com/iris/v2")
      )
      val rCode = "function() { data.frame() }"
      val descriptor = if (source) {
        val udf = new RUDFSourceOpDesc {
          override protected def mounts: RepositoryMountManager = podMounts
        }
        udf.code = rCode
        udf.uiParameters = parameters
        udf.useTupleAPI = tuple
        udf
      } else {
        val udf = new RUDFOpDesc {
          override protected def mounts: RepositoryMountManager = podMounts
        }
        udf.code = rCode
        udf.uiParameters = parameters
        udf.useTupleAPI = tuple
        udf
      }
      val op = descriptor.getPhysicalOp(WorkflowIdentity(1L), ExecutionIdentity(1L))
      descriptor.uiParameters =
        Nil // A later edit must not change the compiled binding's parameters.
      op.mountLocators shouldBe Set("dataset-1:d4t4", "model-1:m0d3l")
      val bound = RUdfUiParameterInjector.inject(
        rCode,
        List(
          parameter(
            "DATA",
            AttributeType.STRING,
            "dataset",
            Paths.get("/mnt/texera-mounts/dataset-1/d4t4").toString
          ),
          parameter(
            "MODEL",
            AttributeType.STRING,
            "model",
            Paths.get("/mnt/texera-mounts/model-1/m0d3l").toString
          )
        )
      )
      op.executableOpExecInitInfo shouldBe OpExecWithCode(
        bound,
        if (tuple) "r-tuple" else "r-table"
      )
      parameters.head.value shouldBe "/dataset/owner@test.com/sales/v1"
    }
  }
  "A Java UDF's execution-time binding" should "initialize fields with the selected resource mount directories" in {
    for (workers <- Seq(1, 2)) {
      val descriptor = new JavaUDFOpDesc {
        override protected def mounts: RepositoryMountManager = podMounts
      }
      descriptor.code = """import org.apache.texera.amber.operator.udf.java.UiParameter;
        |public class JavaUDFOpExec {
        |  @UiParameter(value="DATA", resource="dataset") public String data;
        |  @UiParameter(value="MODEL", resource="model") public String model;
        |}
        |""".stripMargin
      descriptor.workers = workers
      descriptor.uiParameters = List(
        parameter("DATA", AttributeType.STRING, "dataset", "/dataset/owner@test.com/sales/v1"),
        parameter("MODEL", AttributeType.STRING, "model", "/model/owner@test.com/iris/v2")
      )
      val op = descriptor.getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1))
      descriptor.uiParameters = Nil
      op.mountLocators shouldBe Set("dataset-1:d4t4", "model-1:m0d3l")
      val OpExecWithCode(code, language) = op.executableOpExecInitInfo: @unchecked
      language shouldBe "java"
      val cls = JavaRuntimeCompilation.compileCode(code)
      val instance = cls.getDeclaredConstructor().newInstance()
      cls.getField("data").get(instance) shouldBe Paths
        .get("/mnt/texera-mounts/dataset-1/d4t4")
        .toString
      cls.getField("model").get(instance) shouldBe Paths
        .get("/mnt/texera-mounts/model-1/m0d3l")
        .toString
    }
  }

}
