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

import org.apache.iceberg.util.ThreadPools
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.common.tags.NonParallelTest
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * A computing unit that is stopped records how its executions end while its process exits. Iceberg has
  * shut its threads down by then. They are shared by a whole process, so this suite has its own.
  */
@NonParallelTest
class ExecutionLogAtExitSpec extends AnyFlatSpec with Matchers {

  "An append to the log" should "not need the threads that a process shuts down when it exits" in {
    LocalHadoopIcebergCatalog.ensure()
    val log = VFSURIFactory.createExecutionLogURI(WorkflowIdentity(9832), ExecutionIdentity(1))
    ExecutionLogStore.create(log)
    val failed = ExecutionLogEntry(2000, "FAILED")

    ThreadPools.getWorkerPool.shutdown()
    ExecutionLogStore.append(log, Seq(failed), nowMs = 2001)

    ExecutionLogStore.head(log) shouldBe Some(ExecutionLogHead(Some(failed), 2001))
    DocumentFactory.loadTable(log).get.currentSnapshot().summary().get("total-records") shouldBe "1"
  }
}
