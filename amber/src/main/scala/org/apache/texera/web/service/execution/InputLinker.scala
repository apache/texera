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

import org.apache.texera.amber.core.executor.{InputFile, LinksByName}
import org.apache.texera.amber.core.workflow.PhysicalPlan
import org.apache.texera.auth.JwtAuth.{jwtClaims, jwtToken}
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.service.util.ObjectStorePresigner

import java.time.Duration

/** Adds the links to a plan, which the computing unit reads the input files through. */
trait InputLinker {

  /**
    * @param plan a plan that was made for an execution of `user`
    * @return the plan, with a link to each file that it names
    */
  def link(plan: PhysicalPlan, user: User): PhysicalPlan
}

/**
  * Links the files of datasets and models, which LakeFS keeps in an S3-compatible store.
  *
  * The links are not those of LakeFS: they last longer, and they are for the address at which a
  * computing unit reaches the store.
  *
  * @param linksByName how the operators of a user get a link to a file that only they can name
  */
class LakeFSInputLinker(presigner: ObjectStorePresigner, linksByName: User => LinksByName)
    extends InputLinker {

  override def link(plan: PhysicalPlan, user: User): PhysicalPlan = {
    lazy val linksByNameOfUser = linksByName(user)
    plan.copy(operators = plan.operators.map { op =>
      op.withInputs(
        op.inputs.copy(
          files = op.inputs.files.map(link),
          linksByName = op.inputs.linksByName.map(_ => linksByNameOfUser)
        )
      )
    })
  }

  private def link(file: InputFile): InputFile = {
    val link = presigner.linkTo(file.address)
    file.copy(url = link.url, expiresAtMs = link.expiresAtMs)
  }
}

object LakeFSInputLinker {

  /** The linker of this deployment, see `storage.input-links`. */
  lazy val forDeployment: LakeFSInputLinker =
    new LakeFSInputLinker(
      ObjectStorePresigner.forInputLinks(
        Duration.ofSeconds(StorageConfig.inputLinksLifetimeSeconds)
      ),
      user => LinksByName(StorageConfig.inputLinksByNameEndpoint, jwtToken(jwtClaims(user)))
    )
}
