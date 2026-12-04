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

import { Injectable } from "@angular/core";
import { HttpClient, HttpParams } from "@angular/common/http";
import { Observable } from "rxjs";
import { AppSettings } from "../../../common/app-setting";
import { IndexableObject } from "../../types/result-table.interface";
import { SchemaAttribute } from "../../types/workflow-compiling.interface";

export const RESULT_API_BASE_URL = `${AppSettings.getApiEndpoint()}/results`;

/** Which page of a result to read, and which of its columns. */
export interface StoredResultPageRequest {
  readonly pageIndex: number;
  readonly pageSize: number;
  readonly columnOffset: number;
  readonly columnLimit: number;
  readonly columnSearch: string;
}

export interface StoredResultPage {
  readonly table: ReadonlyArray<IndexableObject>;
  readonly schema: ReadonlyArray<SchemaAttribute>;
  // the whole result's row count, not the page's
  readonly rowCount: number;
}

/**
 * Reads the results that executions store, from result-service, by execution id. An execution's
 * pages are read there while it runs and after it has finished.
 */
@Injectable({
  providedIn: "root",
})
export class StoredResultService {
  constructor(private http: HttpClient) {}

  /** One page of an operator port's result. `pageIndex` starts from 1. */
  public getPage(
    eid: number,
    operatorId: string,
    portIndex: number,
    request: StoredResultPageRequest
  ): Observable<StoredResultPage> {
    const params = new HttpParams()
      .set("port", portIndex)
      .set("pageIndex", request.pageIndex)
      .set("pageSize", request.pageSize)
      .set("columnOffset", request.columnOffset)
      .set("columnLimit", request.columnLimit)
      .set("columnSearch", request.columnSearch);
    return this.http.get<StoredResultPage>(`${this.operatorUrl(eid, operatorId)}/pages`, { params });
  }

  private operatorUrl(eid: number, operatorId: string): string {
    return `${RESULT_API_BASE_URL}/executions/${eid}/operators/${encodeURIComponent(operatorId)}`;
  }
}
