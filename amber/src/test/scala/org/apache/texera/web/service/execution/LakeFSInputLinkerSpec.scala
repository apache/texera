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

package org.apache.texera.web.service.execution

import org.apache.texera.amber.core.executor.{
  FileListing,
  InputFile,
  LinksByName,
  OpExecWithClassName,
  OperatorInputs
}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{PhysicalOp, PhysicalPlan}
import org.apache.texera.auth.JwtAuth
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.service.util.ObjectStorePresigner
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.time.Duration

class LakeFSInputLinkerSpec extends AnyFlatSpec with Matchers {

  private val ada = {
    val user = new User
    user.setUid(1)
    user.setName("ada")
    user.setEmail("ada@texera.io")
    user.setRole(UserRoleEnum.REGULAR)
    user
  }

  private val linker = new LakeFSInputLinker(
    new ObjectStorePresigner(
      "http://texera-rustfs:9000",
      "us-west-2",
      "texera_rustfs",
      "password",
      Duration.ofHours(1)
    ),
    user => LinksByName("http://file-service:9092/api/input-link", s"token of ${user.getName}")
  )

  private def operator(id: String, inputs: OperatorInputs): PhysicalOp =
    PhysicalOp(
      PhysicalOpIdentity(OperatorIdentity(id), "main"),
      WorkflowIdentity(1),
      ExecutionIdentity(1),
      OpExecWithClassName("org.example.OpExec", "{}")
    ).withInputs(inputs)

  /** The inputs of `before` once its plan is linked for Ada. */
  private def linked(before: OperatorInputs): OperatorInputs = {
    val plan = PhysicalPlan(
      Set(operator("reads", before), operator("reads nothing", OperatorInputs())),
      Set.empty
    )
    val after = linker.link(plan, ada)
    after.operators.map(_.id) shouldBe plan.operators.map(_.id)
    after.getOperator(operator("reads nothing", before).id).inputs shouldBe OperatorInputs()
    after.getOperator(operator("reads", before).id).inputs
  }

  "LakeFSInputLinker" should "add a link to each file of a plan" in {
    val files = Seq("a.csv", "b.csv").map { name =>
      InputFile(s"dataset:///dataset-12/97fd/$name", address = s"s3://texera-dataset/data/$name")
    }

    val after = linked(OperatorInputs(files = files, csvParserMaxColumns = Some(512)))

    after.csvParserMaxColumns shouldBe Some(512)
    after.linksByName shouldBe None
    after.files.map(_.name) shouldBe files.map(_.name)
    after.files.map(file => new URI(file.url).getPath) shouldBe
      Seq("/texera-dataset/data/a.csv", "/texera-dataset/data/b.csv")
    after.files.foreach { file =>
      file.url should startWith("http://texera-rustfs:9000/")
      file.expiresAtMs should be > System.currentTimeMillis()
    }
  }

  it should "let an operator that needs it ask for links, with the access of the user" in {
    linked(OperatorInputs(linksByName = Some(LinksByName()))).linksByName shouldBe
      Some(LinksByName("http://file-service:9092/api/input-link", "token of ada"))
  }

  it should "leave a file list as it is" in {
    val listing = OperatorInputs(listing = Some(FileListing("/dataset/a/b/v1", Seq("x.txt"))))
    linked(listing) shouldBe listing
  }

  "The linker of the deployment" should "use the settings and a token of the user" in {
    val plan = PhysicalPlan(
      Set(operator("scan", OperatorInputs(linksByName = Some(LinksByName())))),
      Set.empty
    )

    val linksByName =
      LakeFSInputLinker.forDeployment.link(plan, ada).operators.head.inputs.linksByName.get

    linksByName.endpoint shouldBe StorageConfig.inputLinksByNameEndpoint
    JwtAuth.jwtConsumer.processToClaims(linksByName.token).getClaimValue("userId") shouldBe 1L
  }
}
