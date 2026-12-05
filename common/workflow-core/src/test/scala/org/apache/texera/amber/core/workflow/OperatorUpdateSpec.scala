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

package org.apache.texera.amber.core.workflow

import org.apache.texera.amber.core.executor.{OpExecInitInfo, OpExecWithClassName, OpExecWithCode}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class OperatorUpdateSpec extends AnyFlatSpec with Matchers {

  private val opId = PhysicalOpIdentity(OperatorIdentity("udf"), "main")

  private val update = OperatorUpdate(
    ExecutionIdentity(42),
    opId,
    OpExecWithCode("print('héllo')", "python"),
    Some(RepositoryMounts(Set("dataset-7:abc", "dataset-12:def")))
  )

  private def refusalOf(text: String): String =
    intercept[IllegalArgumentException](OperatorUpdate.fromJson(text)).getMessage

  "OperatorUpdate" should "be written in the format of the plan" in {
    update.toJson shouldBe
      """{"formatVersion":1,"executionId":{"id":"42"},""" +
        """"opId":{"logicalOpId":{"id":"udf"},"layerName":"main"},""" +
        """"opExecInitInfo":{"opExecWithCode":{"code":"print('héllo')","language":"python"}},""" +
        """"repositoryMounts":["dataset-12:def","dataset-7:abc"]}"""
  }

  it should "read back as it was" in {
    val noMounts = update.copy(
      opExecInitInfo = OpExecWithClassName("org.example.OpExec", "{}"),
      repositoryMounts = None
    )
    OperatorUpdate.fromJson(update.toJson) shouldBe update
    OperatorUpdate.fromJson(noMounts.toJson) shouldBe noMounts
  }

  it should "refuse what does not name the execution, the operator or the executor" in {
    refusalOf(update.toJson.replace(""""executionId":{"id":"42"},""", "")) should
      include("id of its execution")
    refusalOf(
      update.toJson.replace(""""opId":{"logicalOpId":{"id":"udf"},"layerName":"main"},""", "")
    ) should include("id of the operator")
    refusalOf(update.copy(opExecInitInfo = OpExecInitInfo.Empty).toJson) should
      include("no executor")
  }

  it should "refuse another version of the format, and what is not JSON" in {
    refusalOf(update.toJson.replace(""""formatVersion":1""", """"formatVersion":2""")) should
      include("format version 2")
    refusalOf("limit = 5") should include("is not JSON")
    refusalOf(update.toJson.dropRight(1) + ""","color":"blue"}""") should include("color")
  }

  it should "give an operator of the plan its new executor, and change nothing else of it" in {
    val op = PhysicalOp(
      opId,
      WorkflowIdentity(7),
      ExecutionIdentity(42),
      OpExecWithCode("print('hello')", "python")
    ).withSuggestedWorkerNum(3)

    update.applyTo(op) shouldBe op.copy(
      opExecInitInfo = update.opExecInitInfo,
      repositoryMounts = update.repositoryMounts
    )
  }
}
