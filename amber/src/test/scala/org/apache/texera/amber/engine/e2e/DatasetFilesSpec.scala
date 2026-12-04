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

import org.apache.texera.amber.core.executor.FileListing
import org.apache.texera.amber.core.storage.DatasetVersionLister
import org.apache.texera.amber.core.workflow.{ExecutionPlan, PhysicalPlanCodec, PortIdentity}
import org.apache.texera.amber.engine.architecture.coordinator.Workflow
import org.apache.texera.amber.engine.e2e.TestUtils.{
  buildWorkflow,
  runWorkflowAndReadTerminalResults,
  workflowContext
}
import org.apache.texera.amber.operator.TestOperators
import org.apache.texera.amber.operator.source.dataset.FileListerSourceOpDesc
import org.apache.texera.amber.operator.source.scan.FileAttributeType
import org.apache.texera.amber.operator.source.scan.csv.CSVScanSourceOpDesc
import org.apache.texera.amber.operator.source.scan.file.FileScanOpDesc
import org.apache.texera.common.compiler.model.LogicalLink

import java.nio.file.{Files, Path}
import java.time.Duration

/** The engine reads the files of datasets as its plan says, and asks nobody where they are. */
class DatasetFilesSpec
    extends RetryingDatabaseE2ESpec("DatasetFilesSpec", specId = 7)
    with DatasetFilesFixture {

  private val sales = "2024/country sales.csv"

  override protected def datasetFiles: Map[String, String] =
    Map(
      sales -> Files.readString(Path.of(TestOperators.CountrySalesSmallCsvPath)),
      "a.txt" -> "Dear Grace,\nhow are you?",
      "b.txt" -> "Dear Ada,\nfine."
    )

  /**
    * `workflow` as it is for a scan of a file in the dataset. Its compile read the file on this
    * machine, because the file of a dataset is compiled with LakeFS.
    */
  private def readingFromDataset(workflow: Workflow, path: String, file: String): Workflow = {
    val plan = PhysicalPlanCodec
      .toJson(PhysicalPlanCodec.encode(ExecutionPlan(workflow.context, workflow.physicalPlan)))
      .replace(TestOperators.localFileUri(path).toString, s"dataset:///dataset-1/c0mm1t/$file")
    val physicalPlan = PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(plan)).plan
    workflow.copy(physicalPlan = physicalPlan.copy(operators = physicalPlan.operators.map { op =>
      op.withInputs(
        op.inputs.copy(files = op.inputs.files.map(_.copy(address = addressOf(file))))
      )
    }))
  }

  private def scanOfDataset(scan: CSVScanSourceOpDesc): Workflow =
    readingFromDataset(
      buildWorkflow(List(scan), List(), workflowContext(specId)),
      TestOperators.CountrySalesSmallCsvPath,
      sales
    )

  "Engine" should "read a file of a dataset through the link in the plan" in {
    val scan = TestOperators.smallCsvScanOpDesc()
    val workflow = scanOfDataset(scan)

    val (results, requests) =
      recorded(runWorkflowAndReadTerminalResults(system, linked(workflow)))

    assert(results(scan.operatorIdentifier).size == 100)
    assert(requests.toSet == Set(s"read $sales"))
  }

  it should "say that the link has expired when an operator opens its file too late" in {
    val workflow = linked(scanOfDataset(TestOperators.smallCsvScanOpDesc()), Duration.ofSeconds(1))
    Thread.sleep(1500)

    // The engine passes the failure of a worker on as a plain Throwable with its message.
    val (failure, requests) =
      recorded(intercept[Throwable](runWorkflowAndReadTerminalResults(system, workflow)))

    assert(failure.getMessage.matches("(?s).*The link to .* expired at .* Execute the workflow .*"))
    assert(requests.isEmpty)
  }

  it should "read the files that a File Lister names" in {
    val files = new FileListerSourceOpDesc()
    files.datasetVersionPath = versionPath
    val scan = new FileScanOpDesc()
    scan.attributeType = FileAttributeType.STRING
    val lister: DatasetVersionLister = path => FileListing(path, Seq("a.txt", "b.txt"))
    val workflow = buildWorkflow(
      List(files, scan),
      List(
        LogicalLink(
          files.operatorIdentifier,
          PortIdentity(),
          scan.operatorIdentifier,
          PortIdentity()
        )
      ),
      workflowContext(specId),
      lister
    )

    val (results, requests) =
      recorded(runWorkflowAndReadTerminalResults(system, linked(workflow)))

    assert(
      results(scan.operatorIdentifier).map(_.getField[String]("line")).sorted ==
        List("Dear Ada,", "Dear Grace,", "fine.", "how are you?")
    )
    assert(requests.sorted == Seq("name a.txt", "name b.txt", "read a.txt", "read b.txt"))
  }
}
