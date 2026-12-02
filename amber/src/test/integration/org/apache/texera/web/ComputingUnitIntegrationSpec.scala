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

package org.apache.texera.web

import org.apache.texera.amber.core.storage.VFSResourceType.{
  CONSOLE_MESSAGES,
  RESULT,
  RUNTIME_STATISTICS
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode.SET_SNAPSHOT
import org.apache.texera.amber.operator.udf.python.PythonUDFOpDescV2
import org.apache.texera.amber.tags.IntegrationTest
import org.scalatest.flatspec.AnyFlatSpec

/**
  * What the Dashboard Service finds of an execution with a Python worker, which writes its results with
  * another Iceberg library. The catalog is the one of a deployment: Lakekeeper, with an object store.
  */
@IntegrationTest
class ComputingUnitIntegrationSpec extends AnyFlatSpec with ComputingUnitFixture {

  "A computing unit" should "record an execution and how much its tables hold" in
    inWorkspace(983261) { workspace =>
      val udf = new PythonUDFOpDescV2()
      udf.setOperatorId("udf")
      udf.workers = 1
      udf.retainInputColumns = true
      udf.code = """
        |from pytexera import *
        |
        |class ProcessTupleOperator(UDFOperatorV2):
        |    @overrides
        |    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        |        print("seen " + tuple_["line"])
        |        yield tuple_
        |""".stripMargin
      val execution = workspace.execute(9832611, List(linesSource(7), udf), linkTo(udf))

      execution.awaitAsAgent().path("state").asText() shouldBe "Completed"
      execution.loggedStatuses shouldBe List("READY", "RUNNING", "COMPLETED")
      execution.lastStatus shouldBe Some("COMPLETED")

      val tables = execution.tables.map(table => table.kind -> table).toMap
      tables.keySet shouldBe Set(RESULT, CONSOLE_MESSAGES, RUNTIME_STATISTICS)
      tables(RESULT).rowCount shouldBe 7
      tables(RESULT).outputMode shouldBe Some(SET_SNAPSHOT)
      tables(CONSOLE_MESSAGES).rowCount shouldBe 7
      tables.values.foreach(_.bytes should be > 0L)
    }
}
