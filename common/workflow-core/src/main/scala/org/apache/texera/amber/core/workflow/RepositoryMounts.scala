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

/**
  * The datasets and models that the code of a UDF reads. The computing unit mounts the repository
  * behind each of them before the operator runs.
  *
  * @param locators the repositories, at least one, each as a [[RepositoryMounts.locator]]
  */
final case class RepositoryMounts(locators: Set[String]) {
  require(locators.nonEmpty, "An operator that reads no dataset or model has no mounts.")
  locators.foreach(RepositoryMounts.parseLocator)
}

object RepositoryMounts {

  // The two parts of a locator name directories, so neither can be a path or "..".
  private val Part = "[A-Za-z0-9][A-Za-z0-9._-]*".r

  /** What names a repository at one commit. */
  def locator(repositoryName: String, commitHash: String): String = s"$repositoryName:$commitHash"

  /**
    * The repository name and the commit hash that `locator` names.
    *
    * @throws IllegalArgumentException if it is not a [[locator]]
    */
  def parseLocator(locator: String): (String, String) =
    Option(locator).getOrElse("").split(":", 2) match {
      case Array(repository, commit) if Part.matches(repository) && Part.matches(commit) =>
        (repository, commit)
      case _ =>
        throw new IllegalArgumentException(
          s"Invalid mount locator '$locator'; expected <repositoryName>:<commitHash>."
        )
    }

  /**
    * Where a computing unit mounts the repository of `locator`, below the directory that it mounts
    * every repository in. That directory differs between units, and this path does not.
    */
  def mountPath(locator: String): String = {
    val (repository, commit) = parseLocator(locator)
    s"$repository/$commit"
  }
}
