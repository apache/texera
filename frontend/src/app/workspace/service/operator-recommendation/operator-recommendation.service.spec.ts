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
import { OperatorRecommendation, OperatorRecommendationService } from "./operator-recommendation.service";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { WorkflowUtilService } from "../workflow-graph/util/workflow-util.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { MockGuiConfigService } from "../../../common/service/gui-config.service.mock";
import { OperatorLink, OperatorPredicate, Point } from "../../types/workflow-common.interface";

const URL = "/api/operator-recommendations";

function recommendation(operatorType: string, targetPortID = "input-0"): OperatorRecommendation {
  return { operatorType, targetPortID, score: 0.9, reason: "A common next step" };
}

function makeOperator(overrides: Partial<OperatorPredicate> = {}): OperatorPredicate {
  return {
    operatorID: "op-source",
    operatorType: "CSVFileScan",
    operatorVersion: "1",
    operatorProperties: {},
    inputPorts: [],
    outputPorts: [{ portID: "output-0" }],
    showAdvanced: false,
    ...overrides,
  } as OperatorPredicate;
}

describe("OperatorRecommendationService", () => {
  let service: OperatorRecommendationService;
  let httpTestingController: HttpTestingController;
  let config: MockGuiConfigService;
  let addOperatorsAndLinksSpy: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    addOperatorsAndLinksSpy = vi.fn();

    const jointGraphWrapperStub = {
      getElementPosition: (_id: string): Point => ({ x: 100, y: 200 }),
    };
    const workflowActionServiceStub = {
      getJointGraphWrapper: () => jointGraphWrapperStub,
      addOperatorsAndLinks: addOperatorsAndLinksSpy,
    };

    let linkCounter = 0;
    const workflowUtilServiceStub = {
      getNewOperatorPredicate: (operatorType: string): OperatorPredicate =>
        makeOperator({
          operatorID: `op-${operatorType}`,
          operatorType,
          inputPorts: [{ portID: "input-0" }],
          outputPorts: [{ portID: "output-0" }],
        }),
      getLinkRandomUUID: () => `link-${++linkCounter}`,
    };

    TestBed.configureTestingModule({
      imports: [HttpClientTestingModule],
      providers: [
        OperatorRecommendationService,
        { provide: GuiConfigService, useClass: MockGuiConfigService },
        { provide: WorkflowActionService, useValue: workflowActionServiceStub },
        { provide: WorkflowUtilService, useValue: workflowUtilServiceStub },
      ],
    });

    service = TestBed.inject(OperatorRecommendationService);
    httpTestingController = TestBed.inject(HttpTestingController);
    config = TestBed.inject(GuiConfigService) as unknown as MockGuiConfigService;
    // Default the opt-in flag on for the majority of tests.
    (config.env as any).operatorRecommendationEnabled = true;
  });

  afterEach(() => {
    httpTestingController.verify();
  });

  it("reports enabled state from the GUI config flag", () => {
    (config.env as any).operatorRecommendationEnabled = false;
    expect(service.isEnabled()).toBe(false);
    (config.env as any).operatorRecommendationEnabled = true;
    expect(service.isEnabled()).toBe(true);
  });

  it("returns no recommendations and makes no request when disabled", () => {
    (config.env as any).operatorRecommendationEnabled = false;
    let result: unknown;
    service.getRecommendations(makeOperator()).subscribe(r => (result = r));
    expect(result).toEqual([]);
    httpTestingController.expectNone(URL);
  });

  it("returns no recommendations and makes no request for an operator with no output port", () => {
    let result: unknown;
    service.getRecommendations(makeOperator({ outputPorts: [] })).subscribe(r => (result = r));
    expect(result).toEqual([]);
    httpTestingController.expectNone(URL);
  });

  it("posts the operator type and its first output port, and returns the ranked recommendations", () => {
    const recommendations = [recommendation("Filter")];
    let result: unknown;
    service.getRecommendations(makeOperator()).subscribe(r => (result = r));

    const req = httpTestingController.expectOne(URL);
    expect(req.request.method).toBe("POST");
    expect(req.request.body).toEqual({ operatorType: "CSVFileScan", sourcePortID: "output-0" });
    req.flush({ recommendations, strategy: "hardcoded" });

    expect(result).toEqual(recommendations);
  });

  it("asks about the output port it is given", () => {
    const split = makeOperator({
      operatorType: "Split",
      outputPorts: [{ portID: "output-0" }, { portID: "output-1" }],
    });
    service.getRecommendations(split, "output-1").subscribe();

    const req = httpTestingController.expectOne(URL);
    expect(req.request.body).toEqual({ operatorType: "Split", sourcePortID: "output-1" });
    req.flush({ recommendations: [], strategy: "hardcoded" });
  });

  it("swallows backend errors and yields an empty list", () => {
    let result: unknown = "unset";
    service.getRecommendations(makeOperator()).subscribe(r => (result = r));
    httpTestingController.expectOne(URL).flush("boom", { status: 500, statusText: "Server Error" });
    expect(result).toEqual([]);
  });

  it("materializes a suggestion to the right of the source, linked port-to-port", () => {
    const source = makeOperator();
    const newId = service.materialize(source, "output-0", recommendation("Filter"));

    expect(newId).toBe("op-Filter");
    expect(addOperatorsAndLinksSpy).toHaveBeenCalledTimes(1);

    const [operatorsAndPositions, links] = addOperatorsAndLinksSpy.mock.lastCall as [
      { op: OperatorPredicate; pos: Point }[],
      OperatorLink[],
    ];
    // New operator placed to the right of the source at (100, 200).
    expect(operatorsAndPositions[0].pos.x).toBeGreaterThan(100);
    expect(operatorsAndPositions[0].pos.y).toBe(200);
    // Link wires the clicked output port to the input port the backend named.
    expect(links.length).toBe(1);
    expect(links[0].source).toEqual({ operatorID: "op-source", portID: "output-0" });
    expect(links[0].target).toEqual({ operatorID: "op-Filter", portID: "input-0" });
  });

  it("wires to the input port the recommendation names, such as a model port", () => {
    vi.spyOn(TestBed.inject(WorkflowUtilService), "getNewOperatorPredicate").mockReturnValue(
      makeOperator({
        operatorID: "op-prediction",
        operatorType: "SklearnPrediction",
        inputPorts: [{ portID: "input-0" }, { portID: "input-1" }],
      })
    );
    service.materialize(makeOperator(), "output-0", recommendation("SklearnPrediction", "input-1"));

    const [, links] = addOperatorsAndLinksSpy.mock.lastCall as [unknown, OperatorLink[]];
    expect(links[0].target).toEqual({ operatorID: "op-prediction", portID: "input-1" });
  });

  it("falls back to the first input port when the named port does not exist here", () => {
    service.materialize(makeOperator(), "output-0", recommendation("Filter", "input-3"));

    const [, links] = addOperatorsAndLinksSpy.mock.lastCall as [unknown, OperatorLink[]];
    expect(links[0].target).toEqual({ operatorID: "op-Filter", portID: "input-0" });
  });

  it("materializes without a link when the new operator has no input port", () => {
    vi.spyOn(TestBed.inject(WorkflowUtilService), "getNewOperatorPredicate").mockReturnValue(
      makeOperator({ operatorID: "op-sink", operatorType: "BarChart", inputPorts: [], outputPorts: [] })
    );
    service.materialize(makeOperator(), "output-0", recommendation("BarChart"));

    const [, links] = addOperatorsAndLinksSpy.mock.lastCall as [unknown, OperatorLink[]];
    expect(links.length).toBe(0);
  });

  it("returns undefined and leaves the canvas untouched when the operator type is unknown", () => {
    // The frontend's operator catalog can disagree with the backend's (for
    // example during a rolling deploy), so an unknown type can reach materialize
    // and make getNewOperatorPredicate throw. Materializing must fail soft.
    vi.spyOn(TestBed.inject(WorkflowUtilService), "getNewOperatorPredicate").mockImplementation(() => {
      throw new Error("Unknown operator type: NotARealOperator");
    });
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});

    const newId = service.materialize(makeOperator(), "output-0", recommendation("NotARealOperator"));

    expect(newId).toBeUndefined();
    expect(addOperatorsAndLinksSpy).not.toHaveBeenCalled();
    expect(warnSpy).toHaveBeenCalled();

    warnSpy.mockRestore();
  });
});
