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

import com.twitter.util.Duration
import com.typesafe.scalalogging.Logger
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType}
import org.apache.texera.amber.engine.e2e.TestUtils.{
  buildWorkflow,
  runWorkflowAndReadTerminalResults,
  workflowContext
}
import org.apache.texera.amber.operator.udf.python.source.PythonUDFSourceOpDescV2
import org.apache.texera.amber.tags.IntegrationTest

/** The code of a Python UDF reads files of datasets by their names, with `DatasetFileDocument`. */
@IntegrationTest
class DatasetFilesIntegrationSpec
    extends RetryingDatabaseE2ESpec("DatasetFilesIntegrationSpec", specId = 8)
    with DatasetFilesFixture {

  private val logger = Logger("DatasetFilesIntegrationSpecLogger")

  override protected def datasetFiles: Map[String, String] =
    Map("2024/a letter.txt" -> "Dear Grace,\nhow are you?")

  override def beforeAll(): Unit = {
    super.beforeAll()
    warmUpPythonWorker(logger)
  }

  "A Python UDF" should "read a file of a dataset by its name, and tell one that is not there" in {
    val udf = new PythonUDFSourceOpDescV2()
    udf.workers = 1
    udf.columns = List(new Attribute("content", AttributeType.STRING))
    udf.code = s"""
      |from pytexera import *
      |
      |class ProduceOperator(UDFSourceOperator):
      |    @overrides
      |    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
      |        file = DatasetFileDocument("$versionPath/2024/a letter.txt")
      |        yield {"content": file.read_file().read().decode()}
      |        try:
      |            DatasetFileDocument("$versionPath/b.txt").read_file()
      |        except FileNotFoundError as e:
      |            yield {"content": str(e)}
      |""".stripMargin
    val workflow = buildWorkflow(List(udf), List(), workflowContext(specId))

    val (results, requests) = recorded(
      runWorkflowAndReadTerminalResults(system, linked(workflow), Duration.fromMinutes(2))
    )

    assert(
      results(udf.operatorIdentifier).map(_.getField[String]("content")) ==
        List("Dear Grace,\nhow are you?", s"$versionPath/b.txt was not found.")
    )
    assert(requests == Seq("name 2024/a letter.txt", "read 2024/a letter.txt", "name b.txt"))
  }
}
