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

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.texera.amber.core.workflow.RepositoryMounts
import org.apache.texera.common.config.ApplicationConfig

import java.net.URI
import scala.concurrent.duration.{DurationInt, FiniteDuration}

object RepositoryMountClient {

  /** How long one mount may take: the Access Control Service waits 45s for the node of the unit. */
  val Timeout: FiniteDuration = 50.seconds
}

/**
  * Has the datasets and models mounted that the code of UDFs reads as directories. It is asked before
  * a computing unit gets the operators, and the unit only waits until the directories appear.
  */
trait RepositoryMountClient {

  /**
    * Returns once `repositories` are mounted on the node of computing unit `cuid`.
    *
    * @param authorization the `Authorization` header of the user who executes the operators
    * @throws ServiceClient.Refused    if something cannot be mounted, with why
    * @throws ServiceClient.Unanswered if the service cannot be reached, or takes too long
    */
  def mount(repositories: Iterable[RepositoryMounts], cuid: Integer, authorization: String): Unit
}

/** @param endpoint where the Access Control Service is, e.g. `http://localhost:9096` */
class HttpRepositoryMountClient(
    endpoint: URI = URI.create(ApplicationConfig.accessControlServiceEndpoint)
) extends RepositoryMountClient {

  private val mapper = new ObjectMapper()
  private val service = new ServiceClient("The Access Control Service")

  override def mount(
      repositories: Iterable[RepositoryMounts],
      cuid: Integer,
      authorization: String
  ): Unit =
    repositories.flatMap(_.locators).toSet.foreach { locator: String =>
      val (repository, commit) = RepositoryMounts.parseLocator(locator)
      service.post(
        endpoint.resolve(s"/api/mounts/$cuid"),
        mapper.createObjectNode().put("repositoryName", repository).put("commitHash", commit),
        Map("Authorization" -> authorization),
        RepositoryMountClient.Timeout
      )
    }
}
