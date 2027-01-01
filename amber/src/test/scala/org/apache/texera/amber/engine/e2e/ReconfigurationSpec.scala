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

package org.apache.texera.amber.engine.e2e

import com.typesafe.scalalogging.Logger
import org.apache.texera.amber.engine.e2e.TestUtils.shouldReconfigure
import org.apache.texera.amber.engine.e2e.TestWorkflows.buildLinearWorkflow
import org.apache.texera.amber.operator.TestOperators

class ReconfigurationSpec extends RetryingDatabaseE2ESpec("ReconfigurationSpec", specId = 3) {

  val logger = Logger("ReconfigurationSpecLogger")
  val ctx = TestUtils.workflowContext(specId)

  "Engine" should "be able to modify a java operator in workflow" in {
    val sourceOpDesc = TestOperators.mediumCsvScanOpDesc()
    val keywordMatchNoneOpDesc = TestOperators.keywordSearchOpDesc("Region", "ShouldMatchNone")
    val keywordMatchManyOpDesc = TestOperators.keywordSearchOpDesc("Region", "Asia")
    val result = shouldReconfigure(
      system,
      buildLinearWorkflow(ctx, sourceOpDesc, keywordMatchNoneOpDesc),
      Seq(keywordMatchNoneOpDesc),
      keywordMatchManyOpDesc.getPhysicalOp(ctx.workflowId, ctx.executionId).opExecInitInfo
    )
    assert(result(keywordMatchNoneOpDesc.operatorIdentifier).nonEmpty)
  }

  "Engine" should "not be able to modify a source operator in workflow" in {
    val sourceOpDesc = TestOperators.mediumCsvScanOpDesc()
    val sourceOpDesc2 = TestOperators.mediumCsvScanOpDesc()
    val keywordMatchNoneOpDesc = TestOperators.keywordSearchOpDesc("Region", "ShouldMatchNone")
    val ex = intercept[Throwable] {
      shouldReconfigure(
        system,
        buildLinearWorkflow(ctx, sourceOpDesc, keywordMatchNoneOpDesc),
        Seq(sourceOpDesc),
        sourceOpDesc2.getPhysicalOp(ctx.workflowId, ctx.executionId).opExecInitInfo
      )
    }
    assert(
      ex.getMessage == "java.lang.IllegalStateException: Reconfiguration cannot be applied to source operators"
    )
  }

}
