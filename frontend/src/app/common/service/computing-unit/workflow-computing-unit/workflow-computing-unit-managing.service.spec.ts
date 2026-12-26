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

import { HttpTestingController } from "@angular/common/http/testing";
import { HttpErrorResponse } from "@angular/common/http";
import { flushHttpRequest, setupHttpServiceTest } from "../../../testing/http-service-test-utils";
import { AppSettings } from "../../../app-setting";
import {
  WorkflowComputingUnitManagingService,
  COMPUTING_UNIT_ADMIN_LIST_URL,
  COMPUTING_UNIT_BASE_URL,
  COMPUTING_UNIT_CREATE_URL,
  COMPUTING_UNIT_LIST_URL,
  COMPUTING_UNIT_TYPES_URL,
} from "./workflow-computing-unit-managing.service";
import { ClusterCapacity } from "../../../type/workflow-computing-unit";

describe("WorkflowComputingUnitManagingService", () => {
  let service: WorkflowComputingUnitManagingService;
  let httpMock: HttpTestingController;

  const api = AppSettings.getApiEndpoint();
  const unitWithResource = (resource: any) => ({ computingUnit: { cuid: 1, name: "u", resource } }) as any;

  beforeEach(() => {
    ({ service, httpMock } = setupHttpServiceTest(WorkflowComputingUnitManagingService));
  });

  afterEach(() => {
    httpMock.verify();
  });

  it("should be created", () => {
    expect(service).toBeTruthy();
  });

  describe("createKubernetesBasedComputingUnit", () => {
    it("POSTs a kubernetes body with an empty uri and parses the resource JSON string", () => {
      let result: any;
      service.createKubernetesBasedComputingUnit("k8s", "2", "4G", "1", "1G", "64M").subscribe(r => (result = r));

      flushHttpRequest(
        httpMock,
        `${api}/${COMPUTING_UNIT_CREATE_URL}`,
        "POST",
        unitWithResource('{"cpuLimit":"2","memoryLimit":"4G"}'),
        {
          body: {
            name: "k8s",
            cpuLimit: "2",
            memoryLimit: "4G",
            gpuLimit: "1",
            jvmMemorySize: "1G",
            shmSize: "64M",
            uri: "",
            unitType: "kubernetes",
          },
        }
      );
      expect(result.computingUnit.resource).toEqual({ cpuLimit: "2", memoryLimit: "4G" });
    });
  });

  describe("createLocalComputingUnit", () => {
    it("POSTs a local body with NaN resource placeholders and the given uri", () => {
      service.createLocalComputingUnit("local", "http://localhost:8080").subscribe();

      const req = httpMock.expectOne(`${api}/${COMPUTING_UNIT_CREATE_URL}`);
      expect(req.request.body).toEqual({
        name: "local",
        cpuLimit: "NaN",
        memoryLimit: "NaN",
        gpuLimit: "NaN",
        jvmMemorySize: "NaN",
        shmSize: "NaN",
        uri: "http://localhost:8080",
        unitType: "local",
      });
      req.flush(unitWithResource({ cpuLimit: "NaN" }));
    });
  });

  describe("resource parsing", () => {
    // A malformed, `NULL` or `"null"` resource gets the placeholder instead of crashing the readers of the unit.
    it.each([
      ["malformed JSON", "not-json"],
      ["null", null],
      ['the string "null"', "null"],
    ])("falls back to a NaN-filled resource object when the resource is %s", (_shape, resource) => {
      let result: any;
      service.getComputingUnit(5).subscribe(r => (result = r));

      httpMock.expectOne(`${api}/${COMPUTING_UNIT_BASE_URL}/5`).flush(unitWithResource(resource));

      expect(result.computingUnit.resource).toEqual({
        cpuLimit: "NaN",
        memoryLimit: "NaN",
        gpuLimit: "NaN",
        jvmMemorySize: "NaN",
        shmSize: "NaN",
        nodeAddresses: [],
      });
    });

    it("leaves an already-parsed resource object untouched", () => {
      let result: any;
      service.getComputingUnit(6).subscribe(r => (result = r));

      const resource = { cpuLimit: "1", nodeAddresses: ["a"] };
      httpMock.expectOne(`${api}/${COMPUTING_UNIT_BASE_URL}/6`).flush(unitWithResource(resource));

      expect(result.computingUnit.resource).toEqual(resource);
    });
  });

  it("terminateComputingUnit() DELETEs the terminate endpoint", () => {
    service.terminateComputingUnit(9).subscribe();
    flushHttpRequest(httpMock, `${api}/${COMPUTING_UNIT_BASE_URL}/9/terminate`, "DELETE", {});
  });

  it("stopComputingUnit() and startComputingUnit() PUT to their endpoints", () => {
    service.stopComputingUnit(9).subscribe();
    flushHttpRequest(httpMock, `${api}/${COMPUTING_UNIT_BASE_URL}/9/stop`, "PUT", {});
    service.startComputingUnit(9).subscribe();
    flushHttpRequest(httpMock, `${api}/${COMPUTING_UNIT_BASE_URL}/9/start`, "PUT", {});
  });

  it("getComputingUnitLimitOptions() GETs the limits endpoint", () => {
    service.getComputingUnitLimitOptions().subscribe();
    flushHttpRequest(httpMock, `${api}/${COMPUTING_UNIT_BASE_URL}/limits`, "GET", {
      cpuLimitOptions: [],
      memoryLimitOptions: [],
      gpuLimitOptions: [],
    });
  });

  it("getComputingUnitTypes() GETs the types endpoint", () => {
    service.getComputingUnitTypes().subscribe();
    flushHttpRequest(httpMock, `${api}/${COMPUTING_UNIT_TYPES_URL}`, "GET", { typeOptions: [] });
  });

  it("listComputingUnits() GETs the list endpoint and parses every unit's resource", () => {
    let result: any[] = [];
    service.listComputingUnits().subscribe(r => (result = r));

    flushHttpRequest(httpMock, `${api}/${COMPUTING_UNIT_LIST_URL}`, "GET", [
      unitWithResource('{"cpuLimit":"1"}'),
      unitWithResource('{"cpuLimit":"2"}'),
    ]);

    expect(result.map(u => u.computingUnit.resource)).toEqual([{ cpuLimit: "1" }, { cpuLimit: "2" }]);
  });

  it("listAllComputingUnits() GETs the admin list endpoint and parses every unit's resource", () => {
    let result: any[] = [];
    service.listAllComputingUnits().subscribe(r => (result = r));

    flushHttpRequest(httpMock, `${api}/${COMPUTING_UNIT_ADMIN_LIST_URL}`, "GET", [
      unitWithResource('{"cpuLimit":"1"}'),
      unitWithResource('{"cpuLimit":"2"}'),
    ]);

    expect(result.map(u => u.computingUnit.resource)).toEqual([{ cpuLimit: "1" }, { cpuLimit: "2" }]);
  });

  it("listAllComputingUnits() surfaces an HTTP error, e.g. a non-admin's 403, to the caller", () => {
    let status: number | undefined;
    service.listAllComputingUnits().subscribe({ error: (e: unknown) => (status = (e as HttpErrorResponse).status) });

    httpMock
      .expectOne(`${api}/${COMPUTING_UNIT_ADMIN_LIST_URL}`)
      .flush("forbidden", { status: 403, statusText: "Forbidden" });

    expect(status).toBe(403);
  });

  // Spelled out, so a typo in the constant cannot pass by matching itself.
  it("getClusterCapacity() GETs the admin cluster capacity endpoint and returns the body as is", () => {
    const capacity: ClusterCapacity = {
      cpu: { total: 16000, allocated: 12500, available: 3500 },
      memory: { total: 68719476736, allocated: 17179869184, available: 51539607552 },
      gpu: { total: 0, allocated: 0, available: 0 },
    };
    let result: ClusterCapacity | undefined;
    service.getClusterCapacity().subscribe(r => (result = r));

    flushHttpRequest(httpMock, `${api}/computing-unit/admin/cluster-capacity`, "GET", capacity);

    expect(result).toEqual(capacity);
  });

  it("getClusterCapacity() surfaces the 404 a deployment without Kubernetes answers", () => {
    let status: number | undefined;
    service.getClusterCapacity().subscribe({ error: (e: unknown) => (status = (e as HttpErrorResponse).status) });

    httpMock
      .expectOne(`${api}/computing-unit/admin/cluster-capacity`)
      .flush({ message: "not on Kubernetes" }, { status: 404, statusText: "Not Found" });

    expect(status).toBe(404);
  });

  it("renameComputingUnit() PUTs to a URI-encoded rename endpoint", () => {
    service.renameComputingUnit(3, "my unit/name").subscribe();

    flushHttpRequest(
      httpMock,
      `${api}/${COMPUTING_UNIT_BASE_URL}/3/rename/${encodeURIComponent("my unit/name")}`,
      "PUT",
      {}
    );
  });
});
