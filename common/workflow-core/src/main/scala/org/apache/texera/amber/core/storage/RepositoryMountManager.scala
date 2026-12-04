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

package org.apache.texera.amber.core.storage

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.workflow.RepositoryMounts
import org.apache.texera.common.config.EnvironmentalVariable

import java.nio.file.{Files, Path, Paths}
import scala.io.Source
import scala.util.{Try, Using}

/**
  * Finds the versioned LakeFS repositories that are mounted into this computing unit's pod.
  *
  * The mount is neither performed nor requested here — this pod runs user code and is
  * unprivileged. The Dashboard Service has it made before it sends an operator that names a
  * repository, and the mount reaches this pod through Kubernetes mount propagation.
  *
  * A repository is addressed by a locator "<repositoryName>:<commitHash>". A commit is
  * immutable, so one mount serves every worker and execution for the life of the pod.
  */
class RepositoryMountManager(
    env: String => Option[String],
    isMounted: Path => Boolean,
    mountTimeoutMs: Long
) extends LazyLogging {

  private def inPodMountRoot: Path =
    Paths.get(
      env(EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT)
        .map(_.trim)
        .filter(_.nonEmpty)
        .getOrElse(
          throw new IllegalStateException(
            s"${EnvironmentalVariable.ENV_MOUNT_IN_POD_ROOT} is not set in this computing unit."
          )
        )
    )

  /**
    * Where `locator` is, or will be, readable in this pod. Pure — it checks nothing, because an
    * operator is given this path while its execution is being set up, before the region is
    * launched and the mount is needed.
    */
  def mountPointOf(locator: String): Path = {
    val (repository, commit) = RepositoryMounts.parseLocator(locator)
    inPodMountRoot.resolve(repository).resolve(commit)
  }

  /**
    * Waits until every locator is readable, in one place rather than once per worker. A mount that
    * was made on this pod's node still has to propagate into the pod.
    *
    * Warning: a FUSE mount is visible only in the mount namespace of the process that receives
    * it, which is fine while a region's controller and workers share one pod. Were workers ever
    * to become separate pods, this step — and only this step — would have to be dispatched to
    * each of them.
    */
  def awaitMounted(locators: Set[String]): Unit = {
    val deadline = System.currentTimeMillis() + mountTimeoutMs
    locators.foreach { locator =>
      val mountPoint = mountPointOf(locator)
      while (!isMounted(mountPoint)) {
        if (System.currentTimeMillis() > deadline) {
          throw new RuntimeException(
            s"$locator did not appear as a mount at $mountPoint within ${mountTimeoutMs}ms. Execute " +
              "the workflow again to have it mounted again."
          )
        }
        Thread.sleep(200)
      }
      logger.info(s"$locator is mounted at $mountPoint")
    }
  }
}

object RepositoryMountManager
    extends RepositoryMountManager(
      name => sys.env.get(name),
      InPodMount.isFuseMounted,
      35000
    )

private[amber] object InPodMount {

  /**
    * True if a live FUSE mount is at `mountPoint`.
    *
    * Being listed is not enough. A mount whose GeeseFS process has died keeps its entry, and
    * the kernel can still answer stat() from attributes it cached, but every read fails with
    * "Transport endpoint is not connected". The mounter replaces such a mount when it is asked,
    * which it is for every execution, but the dead one can be seen here until then.
    */
  def isFuseMounted(mountPoint: Path): Boolean =
    isListedAsFuse(mountPoint) && responds(mountPoint)

  // /proc/mounts is the kernel's read-only view of this pod's mount table: the kernel adds the
  // entry when a propagated GeeseFS mount arrives and removes it on unmount, so nothing writes it.
  private def isListedAsFuse(mountPoint: Path): Boolean = {
    if (!Files.exists(mountPoint)) {
      return false
    }
    val target = mountPoint.toAbsolutePath.toString
    Using(Source.fromFile("/proc/mounts")) { source =>
      source.getLines().exists { line =>
        val fields = line.split(" ")
        fields.length > 2 && fields(1) == target && fields(2).startsWith("fuse")
      }
    }.getOrElse(false)
  }

  /** True if `directory` can be listed, which a dead FUSE mount cannot. */
  def responds(directory: Path): Boolean =
    Try(Using.resource(Files.newDirectoryStream(directory))(_.iterator().hasNext)).isSuccess
}
