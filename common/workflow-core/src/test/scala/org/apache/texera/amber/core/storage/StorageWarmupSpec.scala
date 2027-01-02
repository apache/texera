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

import org.apache.texera.common.config.StorageConfig
import org.apache.texera.common.tags.NonParallelTest
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean

/**
  * Runs in its own JVM: the warmup writes through the shared IcebergCatalogInstance,
  * which suites running in parallel replace with stub catalogs.
  */
@NonParallelTest
class StorageWarmupSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  override def beforeAll(): Unit = {
    super.beforeAll()
    LocalHadoopIcebergCatalog.ensure()
  }

  "StorageWarmup.warmupIceberg" should "drop the table it creates" in {
    val tableName = StorageWarmup.warmupIceberg()
    // Checked on disk: listing the namespace needs native Hadoop on Windows.
    val tableDir = LocalHadoopIcebergCatalog.warehouse
      .resolve(StorageConfig.icebergTableResultNamespace)
      .resolve(tableName)
    Files.exists(tableDir) shouldBe false
  }

  "StorageWarmup.warmupInBackground" should "keep going on a daemon thread when a step fails" in {
    val laterStepRan = new AtomicBoolean(false)
    val thread = StorageWarmup.warmupInBackground(
      Seq(
        "unreachable" -> (() => throw new RuntimeException("storage is unreachable")),
        "later" -> (() => laterStepRan.set(true))
      )
    )
    thread.join(10000)
    thread.isDaemon shouldBe true
    thread.isAlive shouldBe false
    laterStepRan.get shouldBe true
  }
}
