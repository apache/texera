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

package org.apache.texera.amber.storage

import org.apache.texera.amber.core.storage.{InPodMount, RepositoryMountManager}
import org.apache.texera.common.config.EnvironmentalVariable
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import scala.collection.mutable

class RepositoryMountManagerSpec extends AnyFlatSpec with Matchers {

  private val locator = "dataset-1:abc123"
  private val inPodPath = Paths.get("/mnt/texera-mounts/dataset-1/abc123")

  /** A pod in which a mount appears once it was looked for `appearsAfter` times. */
  private class Fixture(
      env: Map[String, String] = Map(
        EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT -> "/mnt/texera-mounts"
      ),
      appearsAfter: Int = 0,
      timeoutMs: Long = 400
  ) {
    val looks: mutable.Buffer[Path] = mutable.Buffer()

    val manager: RepositoryMountManager = new RepositoryMountManager(
      env.get,
      path => {
        looks += path
        looks.count(_ == path) > appearsAfter
      },
      timeoutMs
    )
  }

  "mountPointOf" should "place a locator under the pod's mount root" in {
    new Fixture().manager.mountPointOf(locator) shouldBe inPodPath
  }

  it should "reject a locator that is not <repositoryName>:<commitHash>" in {
    val manager = new Fixture().manager
    Seq("dataset-1", "", ":abc", "dataset-1:", null).foreach { bad =>
      an[IllegalArgumentException] should be thrownBy manager.mountPointOf(bad)
    }
  }

  it should "say which variable is missing rather than fail obscurely" in {
    Seq(Map.empty[String, String], Map(EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT -> " "))
      .foreach { env =>
        val failure =
          the[IllegalStateException] thrownBy new Fixture(env).manager.mountPointOf(locator)
        failure.getMessage should include(EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT)
      }
  }

  "awaitMounted" should "return once every repository is mounted" in {
    val fixture = new Fixture(appearsAfter = 1, timeoutMs = 10000)

    fixture.manager.awaitMounted(Set(locator, "model-2:def456"))

    fixture.looks.toList shouldBe
      List.fill(2)(inPodPath) ++ List.fill(2)(Paths.get("/mnt/texera-mounts/model-2/def456"))
  }

  it should "give up if a mount never propagates into the pod" in {
    val fixture = new Fixture(appearsAfter = Int.MaxValue)
    val failure = the[RuntimeException] thrownBy fixture.manager.awaitMounted(Set(locator))
    failure.getMessage shouldBe s"$locator did not appear as a mount at $inPodPath within 400ms. " +
      "Execute the workflow again to have it mounted again."
  }

  // A mount whose GeeseFS process died stays in /proc/mounts and can even stat, but cannot be
  // listed. Telling it apart is what makes awaitMounted wait for its replacement instead of handing
  // the operator an unreadable directory. A real dead FUSE mount cannot be made in a unit test, so
  // these pin the rule itself: whatever cannot be listed is not live.
  "InPodMount.responds" should "accept a directory that can be listed" in {
    val dir = Files.createTempDirectory("mount-live")
    try InPodMount.responds(dir) shouldBe true
    finally Files.delete(dir)
  }

  it should "reject a path that cannot be listed" in {
    val dir = Files.createTempDirectory("mount-dead")
    val file = Files.createFile(dir.resolve("not-a-directory"))
    try {
      InPodMount.responds(dir.resolve("missing")) shouldBe false
      InPodMount.responds(file) shouldBe false
    } finally {
      Files.delete(file)
      Files.delete(dir)
    }
  }

  "InPodMount.isFuseMounted" should "not count a plain directory as a mount" in {
    val dir = Files.createTempDirectory("mount-none")
    try InPodMount.isFuseMounted(dir) shouldBe false
    finally Files.delete(dir)
  }
}
