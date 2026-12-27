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

import { TestBed } from "@angular/core/testing";
import { HttpClientTestingModule, HttpTestingController } from "@angular/common/http/testing";
import { RESULT_API_BASE_URL, StoredResult, StoredResultPage, StoredResultService } from "./stored-result.service";

describe("StoredResultService", () => {
  let service: StoredResultService;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({ imports: [HttpClientTestingModule] });
    service = TestBed.inject(StoredResultService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => http.verify());

  it("reads the id of the caller's latest finished execution of a workflow", () => {
    let eid: number | undefined;
    service.getLatestExecutionId(42).subscribe(id => (eid = id));

    http.expectOne(`${RESULT_API_BASE_URL}/workflows/42/latest-execution`).flush({ eid: 41 });

    expect(eid).toBe(41);
  });

  it("lists the results an execution stored", () => {
    const stored: StoredResult[] = [{ operatorId: "op", portIndex: 0, outputMode: "SET_SNAPSHOT", rowCount: 3 }];
    let results: ReadonlyArray<StoredResult> | undefined;
    service.getResults(41).subscribe(r => (results = r));

    http.expectOne(`${RESULT_API_BASE_URL}/executions/41`).flush(stored);

    expect(results).toEqual(stored);
  });

  // result-service reads each of these query parameters by name, so a misspelt one is ignored there
  // and quietly falls back to its default rather than failing.
  it("asks for a page of an operator port by the query parameters result-service reads", () => {
    const page: StoredResultPage = {
      table: [{ a: 1 }],
      schema: [{ attributeName: "a", attributeType: "integer" }],
      rowCount: 9,
    };
    let read: StoredResultPage | undefined;
    service
      .getPage(41, "op 1", 2, { pageIndex: 3, pageSize: 10, columnOffset: 5, columnLimit: 20, columnSearch: "ci" })
      .subscribe(p => (read = p));

    const request = http.expectOne(req => req.url === `${RESULT_API_BASE_URL}/executions/41/operators/op%201/pages`);
    expect(request.request.params.keys().sort()).toEqual(
      ["columnLimit", "columnOffset", "columnSearch", "pageIndex", "pageSize", "port"].sort()
    );
    expect(request.request.params.get("port")).toBe("2");
    expect(request.request.params.get("pageIndex")).toBe("3");
    expect(request.request.params.get("pageSize")).toBe("10");
    expect(request.request.params.get("columnOffset")).toBe("5");
    expect(request.request.params.get("columnLimit")).toBe("20");
    expect(request.request.params.get("columnSearch")).toBe("ci");
    request.flush(page);

    expect(read).toEqual(page);
  });

  // Row Details asks for the one row it shows with its media whole. Every other read leaves the
  // parameter out, as above, and result-service then cuts media to a preview like any long value.
  it("asks for a row with its media whole when told to", () => {
    service
      .getPage(41, "op", 0, {
        pageIndex: 3,
        pageSize: 1,
        columnOffset: 0,
        columnLimit: 20,
        columnSearch: "",
        wholeMedia: true,
      })
      .subscribe();

    const request = http.expectOne(req => req.url === `${RESULT_API_BASE_URL}/executions/41/operators/op/pages`);
    expect(request.request.params.get("wholeMedia")).toBe("true");
    request.flush({ table: [], schema: [], rowCount: 0 });
  });

  it("asks for the column statistics of an operator port", () => {
    const stats = { a: { min: 1, max: 9 } };
    let read: Record<string, Record<string, number>> | undefined;
    service.getStatistics(41, "op", 1).subscribe(s => (read = s));

    const request = http.expectOne(req => req.url === `${RESULT_API_BASE_URL}/executions/41/operators/op/statistics`);
    expect(request.request.params.get("port")).toBe("1");
    request.flush(stats);

    expect(read).toEqual(stats);
  });
});
