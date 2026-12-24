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

package org.apache.texera.dao

import org.apache.texera.dao.jooq.generated.enums.{UserRoleEnum, WorkflowComputingUnitTypeEnum}
import org.apache.texera.dao.jooq.generated.tables.pojos._

/**
  * Rows of the tables that tests seed most often, ready for the table's DAO to insert.
  *
  * A test names the columns it looks at; the others get a value that the table accepts. A primary
  * key that is left out is `null`, and the database sets it on insert. An owner that is left out has
  * to be set before the insert.
  */
object TestRows {

  /**
    * A user whose email is `<name>@test.com` unless `email` is given. For a user without an email,
    * call `setEmail(null)` on the result.
    */
  def newUser(
      name: String,
      uid: Integer = null,
      email: String = null,
      role: UserRoleEnum = UserRoleEnum.REGULAR,
      avatar: String = null
  ): User = {
    val user = new User
    user.setUid(uid)
    user.setName(name)
    user.setEmail(Option(email).getOrElse(s"$name@test.com"))
    user.setRole(role)
    user.setAvatar(avatar)
    user
  }

  /** A dataset, private and stored as repository `name` unless the arguments say otherwise. */
  def newDataset(
      name: String,
      ownerUid: Integer = null,
      did: Integer = null,
      repositoryName: String = null,
      isPublic: Boolean = false
  ): Dataset = {
    val dataset = new Dataset
    dataset.setDid(did)
    dataset.setOwnerUid(ownerUid)
    dataset.setName(name)
    dataset.setRepositoryName(Option(repositoryName).getOrElse(name))
    dataset.setIsPublic(isPublic)
    dataset.setDescription("")
    dataset
  }

  /** A version of `dataset` at commit `versionHash`, `v1` unless `name` is given, by its owner. */
  def newDatasetVersion(
      dataset: Dataset,
      versionHash: String,
      name: String = "v1",
      dvid: Integer = null
  ): DatasetVersion =
    new DatasetVersion(dvid, dataset.getDid, dataset.getOwnerUid, name, versionHash, null)

  /** A PyTorch model, private and stored as repository `name` unless the arguments say otherwise. */
  def newModel(
      name: String,
      ownerUid: Integer = null,
      mid: Integer = null,
      repositoryName: String = null,
      isPublic: Boolean = false
  ): Model = {
    val model = new Model
    model.setMid(mid)
    model.setOwnerUid(ownerUid)
    model.setName(name)
    model.setRepositoryName(Option(repositoryName).getOrElse(name))
    model.setIsPublic(isPublic)
    model.setDescription("")
    model.setFramework("pytorch")
    model
  }

  /** A version of `model` at commit `versionHash`, `v1` unless `name` is given, by its owner. */
  def newModelVersion(
      model: Model,
      versionHash: String,
      name: String = "v1",
      mvid: Integer = null
  ): ModelVersion =
    new ModelVersion(mvid, model.getMid, model.getOwnerUid, name, versionHash, null)

  /** A computing unit owned by `uid`, on Kubernetes unless `unitType` is given. */
  def newComputingUnit(
      name: String,
      uid: Integer = null,
      cuid: Integer = null,
      unitType: WorkflowComputingUnitTypeEnum = WorkflowComputingUnitTypeEnum.kubernetes,
      uri: String = null
  ): WorkflowComputingUnit = {
    val unit = new WorkflowComputingUnit
    unit.setCuid(cuid)
    unit.setUid(uid)
    unit.setName(name)
    unit.setType(unitType)
    unit.setUri(uri)
    unit
  }

  /** A workflow without operators. */
  def newWorkflow(name: String, wid: Integer = null): Workflow = {
    val workflow = new Workflow
    workflow.setWid(wid)
    workflow.setName(name)
    workflow.setDescription("")
    workflow.setContent("{}")
    workflow
  }

  /** A version of workflow `wid` that changes nothing. */
  def newWorkflowVersion(wid: Integer): WorkflowVersion = new WorkflowVersion(null, wid, "[]", null)
}
