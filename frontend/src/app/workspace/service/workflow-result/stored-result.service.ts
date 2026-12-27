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
import { map, Observable } from "rxjs";
import { AppSettings } from "../../../common/app-setting";
import { IndexableObject } from "../../types/result-table.interface";
import { SchemaAttribute } from "../../types/workflow-compiling.interface";

export const RESULT_API_BASE_URL = `${AppSettings.getApiEndpoint()}/results`;

/** One result an execution stored, as result-service lists it. */
export interface StoredResult {
  readonly operatorId: string;
  readonly portIndex: number;
  // the port's output mode, such as "SET_SNAPSHOT"; null where the execution did not record it
  readonly outputMode: string | null;
  readonly rowCount: number | null;
}

/** Which page of a result to read, and which of its columns. */
export interface StoredResultPageRequest {
  readonly pageIndex: number;
  readonly pageSize: number;
  readonly columnOffset: number;
  readonly columnLimit: number;
  readonly columnSearch: string;
  // whether to send the page's image, audio and video data URLs whole, as Row Details asks for the
  // one row it shows; left out, they are cut to a preview like any long value. Only a page of one
  // row can ask.
  readonly wholeMedia?: boolean;
}

export interface StoredResultPage {
  readonly table: ReadonlyArray<IndexableObject>;
  readonly schema: ReadonlyArray<SchemaAttribute>;
  // the whole result's row count, not the page's
  readonly rowCount: number;
}

/**
 * Reads the results that executions store, from result-service, by execution id. An execution's
 * pages are read there while it runs and after it has finished, so they show without the
 * computing unit that ran it.
 */
@Injectable({
  providedIn: "root",
})
export class StoredResultService {
  constructor(private http: HttpClient) {}

  /** The caller's own latest finished execution of the workflow. Fails when there is none. */
  public getLatestExecutionId(wid: number): Observable<number> {
    return this.http
      .get<{ eid: number }>(`${RESULT_API_BASE_URL}/workflows/${wid}/latest-execution`)
      .pipe(map(latest => latest.eid));
  }

  public getResults(eid: number): Observable<ReadonlyArray<StoredResult>> {
    return this.http.get<ReadonlyArray<StoredResult>>(`${RESULT_API_BASE_URL}/executions/${eid}`);
  }

  /** One page of an operator port's result. `pageIndex` starts from 1. */
  public getPage(
    eid: number,
    operatorId: string,
    portIndex: number,
    request: StoredResultPageRequest
  ): Observable<StoredResultPage> {
    let params = new HttpParams()
      .set("port", portIndex)
      .set("pageIndex", request.pageIndex)
      .set("pageSize", request.pageSize)
      .set("columnOffset", request.columnOffset)
      .set("columnLimit", request.columnLimit)
      .set("columnSearch", request.columnSearch);
    if (request.wholeMedia) {
      params = params.set("wholeMedia", true);
    }
    return this.http.get<StoredResultPage>(`${this.operatorUrl(eid, operatorId)}/pages`, { params });
  }

  /** Per-column statistics of an operator port's result, keyed by column, then by statistic. */
  public getStatistics(
    eid: number,
    operatorId: string,
    portIndex: number
  ): Observable<Record<string, Record<string, number>>> {
    return this.http.get<Record<string, Record<string, number>>>(`${this.operatorUrl(eid, operatorId)}/statistics`, {
      params: new HttpParams().set("port", portIndex),
    });
  }

  private operatorUrl(eid: number, operatorId: string): string {
    return `${RESULT_API_BASE_URL}/executions/${eid}/operators/${encodeURIComponent(operatorId)}`;
  }
}
