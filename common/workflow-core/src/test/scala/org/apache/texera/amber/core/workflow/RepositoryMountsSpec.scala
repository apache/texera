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

import org.scalatest.flatspec.AnyFlatSpec

class RepositoryMountsSpec extends AnyFlatSpec {

  "RepositoryMounts" should "take apart the locator that it makes" in {
    val locator = RepositoryMounts.locator("dataset-15", "adeq233td")
    assert(locator == "dataset-15:adeq233td")
    assert(RepositoryMounts.parseLocator(locator) == (("dataset-15", "adeq233td")))
    assert(RepositoryMounts.parseLocator("a.b_c-D:0.1") == (("a.b_c-D", "0.1")))
  }

  it should "place a repository by its name and commit, below what a computing unit mounts in" in {
    assert(RepositoryMounts.mountPath("dataset-15:adeq233td") == "dataset-15/adeq233td")
  }

  it should "reject a locator that does not name a repository and a commit" in {
    Seq(null, "", ":", "dataset-1", "dataset-1:", ":abc", "a:b:c", "a b:c", "a:b\n")
      .foreach(assertRejected)
  }

  it should "reject a locator that could leave the directory that it is mounted in" in {
    Seq("..:abc", "dataset-1:..", "../x:abc", "dataset-1:../../etc", "/etc:abc", "a/b:c", "-x:y")
      .foreach(assertRejected)
  }

  it should "reject to name no repository" in {
    assertThrows[IllegalArgumentException](RepositoryMounts(Set.empty))
  }

  private def assertRejected(locator: String): Unit =
    withClue(s"$locator: ") {
      assertThrows[IllegalArgumentException](RepositoryMounts.parseLocator(locator))
      assertThrows[IllegalArgumentException](RepositoryMounts.mountPath(locator))
      assertThrows[IllegalArgumentException](RepositoryMounts(Set("dataset-1:abc", locator)))
    }
}
