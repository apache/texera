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

package org.apache.texera.amber.operator.source.dataset

import org.apache.texera.amber.core.executor.{
  ExecFactory,
  ExecutorInputs,
  FileListing,
  OpExecWithClassName,
  OperatorInputs,
  SourceOperatorExecutor
}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.scalatest.flatspec.AnyFlatSpec

class FileListerSourceOpExecSpec extends AnyFlatSpec {

  private def physicalOp(datasetVersionPath: String): PhysicalOp = {
    val desc = new FileListerSourceOpDesc
    desc.datasetVersionPath = datasetVersionPath
    desc.getPhysicalOp(WorkflowIdentity(1), ExecutionIdentity(1))
  }

  /** The file names that the executor of a File Lister outputs when its plan has `listing`. */
  private def output(listing: FileListing): Seq[Seq[Any]] = {
    val OpExecWithClassName(className, descString) =
      physicalOp(listing.versionPath).opExecInitInfo: @unchecked
    ExecFactory
      .newExecFromJavaClassName(
        className,
        descString,
        inputs = new ExecutorInputs(OperatorInputs(listing = Some(listing)))
      )
      .asInstanceOf[SourceOperatorExecutor]
      .produceTuple()
      .map(_.getFields.toSeq)
      .toSeq
  }

  "FileListerSourceOpDesc" should "say which dataset version it lists" in {
    assert(
      physicalOp("/dataset/ada@texera.io/letters/v1").inputs ==
        OperatorInputs(listing = Some(FileListing("/dataset/ada@texera.io/letters/v1")))
    )
    // Not selected yet, which is an error only when the workflow is executed.
    assert(physicalOp(null).inputs == OperatorInputs(listing = Some(FileListing(""))))
  }

  "FileListerSourceOpExec" should "output the files that the plan has, in their order" in {
    val listing = FileListing("/dataset/ada@texera.io/letters/v1", Seq("2024/b c.txt", "a.txt"))
    assert(
      output(listing) == Seq(
        Seq("/dataset/ada@texera.io/letters/v1/2024/b c.txt"),
        Seq("/dataset/ada@texera.io/letters/v1/a.txt")
      )
    )
  }

  it should "output nothing for a version without files" in {
    assert(output(FileListing("/dataset/ada@texera.io/empty/v1")).isEmpty)
  }
}
