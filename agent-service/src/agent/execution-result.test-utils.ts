/**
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

import {
  OperatorState,
  WorkflowFatalErrorType,
  type IndexedTuple,
  type OperatorExecutionSummary,
  type Tuple,
  type WebOutputMode,
  type WorkflowFatalError,
} from "../types/execution";

/** An execution failure as the engine reports it; the operator id is empty unless one is given. */
export function executionError(message: string, operatorId = ""): WorkflowFatalError {
  return {
    type: { name: WorkflowFatalErrorType.EXECUTION_FAILURE },
    timestamp: { seconds: 0, nanos: 0 },
    message,
    details: "",
    operatorId,
    workerId: "",
  };
}

/** An engine-style tuple of the record's values, with the all-string schema the legacy adapter produces. */
export function recordToTuple(record: Record<string, unknown>): Tuple {
  return {
    schema: { attributes: Object.keys(record).map(name => ({ attributeName: name, attributeType: "string" })) },
    fields: Object.values(record),
  };
}

/** Sample tuples for the rows, numbered from 0 in order. */
export function sampleRows(rows: ReadonlyArray<Record<string, unknown>>): IndexedTuple[] {
  return rows.map((row, index) => [index, recordToTuple(row)]);
}

/** A completed operator holding the samples; the total defaults to their number and the mode to a table. */
export function completedResult(
  sampleTuples: ReadonlyArray<IndexedTuple>,
  totalTuplesCount = sampleTuples.length,
  resultMode: WebOutputMode = { type: "PaginationMode" }
): OperatorExecutionSummary {
  return {
    state: OperatorState.COMPLETED,
    errorMessages: [],
    resultSummary: { resultMode, sampleTuples, totalTuplesCount },
  };
}
