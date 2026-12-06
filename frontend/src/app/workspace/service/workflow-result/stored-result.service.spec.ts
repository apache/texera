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
import { RESULT_API_BASE_URL, StoredResultPage, StoredResultService } from "./stored-result.service";

describe("StoredResultService", () => {
  let service: StoredResultService;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({ imports: [HttpClientTestingModule] });
    service = TestBed.inject(StoredResultService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => http.verify());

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
});
