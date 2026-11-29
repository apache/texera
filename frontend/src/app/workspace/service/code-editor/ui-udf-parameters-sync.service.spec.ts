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

import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { PYTHON_UDF_V2_OP_TYPE } from "../workflow-graph/model/workflow-graph";
import {
  UiUdfParametersEditError,
  UiUdfParametersParseError,
  UiUdfParametersParserService,
} from "./ui-udf-parameters-parser.service";
import type { UiUdfParameter } from "./ui-udf-parameters-parser.service";
import { UiUdfParametersSyncService } from "./ui-udf-parameters-sync.service";
import type { Mock } from "vitest";
import { vi as vitest } from "vitest";
import * as Yjs from "yjs";

describe("UiUdfParametersSyncService", () => {
  const operatorId = "operator-1";
  const code = "self.UiParameter(...)";

  let service: UiUdfParametersSyncService;
  let parserServiceMock: { parse: Mock; computeParameterInsertion: Mock };
  let graphMock: { getOperator: Mock; getSharedOperatorType: Mock };
  let operator: { operatorType: string; operatorProperties: { uiParameters: UiUdfParameter[] } };

  beforeEach(() => {
    operator = { operatorType: PYTHON_UDF_V2_OP_TYPE, operatorProperties: { uiParameters: [] } };
    graphMock = {
      getOperator: vitest
        .fn()
        .mockImplementation((requestedOperatorId: string) =>
          requestedOperatorId === operatorId ? operator : undefined
        ),
      getSharedOperatorType: vitest.fn(),
    };
    parserServiceMock = { parse: vitest.fn(), computeParameterInsertion: vitest.fn() };
    service = new UiUdfParametersSyncService(
      { getTexeraGraph: vitest.fn().mockReturnValue(graphMock) } as unknown as WorkflowActionService,
      parserServiceMock as unknown as UiUdfParametersParserService
    );
  });

  [
    {
      description: "preserve values from current parameter names",
      existingParameters: [parameter("count", "integer", "42")],
      parsedParameters: [parameter("count", "integer"), parameter("name", "string")],
      expectedParameters: [parameter("count", "integer", "42"), parameter("name", "string", "")],
    },
    {
      description: "remove stale parameters while preserving retained values",
      existingParameters: [parameter("count", "integer", "42"), parameter("removed", "string", "stale")],
      parsedParameters: [parameter("count", "integer"), parameter("name", "string")],
      expectedParameters: [parameter("count", "integer", "42"), parameter("name", "string", "")],
    },
  ].forEach(({ description, existingParameters, parsedParameters, expectedParameters }) => {
    it(`should ${description}`, () => {
      operator.operatorProperties.uiParameters = existingParameters;
      parserServiceMock.parse.mockReturnValue(parsedParameters);

      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).toHaveBeenCalledWith({ operatorId, parameters: expectedParameters });
      expect(parametersChangedObserver).toHaveBeenCalledOnce();
    });
  });

  it("should not emit when the merged parameters are unchanged", () => {
    operator.operatorProperties.uiParameters = [parameter("count", "integer", "42")];
    parserServiceMock.parse.mockReturnValue([parameter("count", "integer")]);

    const parametersChangedObserver = observeParameterChanges();

    service.syncStructureFromCode(operatorId, code);

    expect(parametersChangedObserver).not.toHaveBeenCalled();
  });

  describe("rows that offer a fixed set of values", () => {
    const row = (choices: ReadonlyArray<string> | undefined, value = ""): UiUdfParameter => ({
      attribute: { attributeName: "METHOD", attributeType: "string" },
      value,
      ...(choices ? { choices } : {}),
    });

    it("should keep a chosen value that the declaration still offers", () => {
      operator.operatorProperties.uiParameters = [row(["soupx", "decontx"], "decontx")];
      parserServiceMock.parse.mockReturnValue([row(["soupx", "decontx"])]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).not.toHaveBeenCalled();
    });

    // Otherwise the dropdown would hold a value the reader cannot pick again.
    it("should drop a chosen value the declaration no longer offers", () => {
      operator.operatorProperties.uiParameters = [row(["soupx", "decontx"], "decontx")];
      parserServiceMock.parse.mockReturnValue([row(["soupx", "none"])]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).toHaveBeenCalledWith({
        operatorId,
        parameters: [row(["soupx", "none"], "")],
      });
    });

    // The author adding a sixth option must not clear what every saved workflow had chosen.
    it("should keep the chosen value when an option is added to the list", () => {
      operator.operatorProperties.uiParameters = [row(["soupx", "decontx"], "soupx")];
      parserServiceMock.parse.mockReturnValue([row(["soupx", "decontx", "none"])]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).toHaveBeenCalledWith({
        operatorId,
        parameters: [row(["soupx", "decontx", "none"], "soupx")],
      });
    });

    // A list mid-edit parses as no choices at all; the value must survive that keystroke.
    it("should keep the chosen value while the list is unreadable", () => {
      operator.operatorProperties.uiParameters = [row(["soupx", "decontx"], "decontx")];
      parserServiceMock.parse.mockReturnValue([row(undefined)]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).toHaveBeenCalledWith({
        operatorId,
        parameters: [row(undefined, "decontx")],
      });
    });

    // A stored row carries choices: [] and inputType: "" from the backend while a parsed one
    // omits both keys.
    it("should not rewrite the workflow when the only difference is an empty list", () => {
      operator.operatorProperties.uiParameters = [
        { attribute: { attributeName: "METHOD", attributeType: "string" }, value: "x", choices: [], inputType: "" },
      ];
      parserServiceMock.parse.mockReturnValue([row(undefined, "")]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).not.toHaveBeenCalled();
    });
  });

  describe("resource rows", () => {
    const row = (inputType: string | undefined, value = ""): UiUdfParameter => ({
      attribute: { attributeName: "SOURCE", attributeType: "string" },
      value,
      ...(inputType ? { inputType } : {}),
    });

    it("should drop the value when the row starts naming a different kind of resource", () => {
      operator.operatorProperties.uiParameters = [row("model", "/model/owner/iris/v1")];
      parserServiceMock.parse.mockReturnValue([row("dataset")]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).toHaveBeenCalledWith({ operatorId, parameters: [row("dataset", "")] });
    });

    it("should keep the chosen version while the row still names the same resource", () => {
      operator.operatorProperties.uiParameters = [row("model", "/model/owner/iris/v1")];
      parserServiceMock.parse.mockReturnValue([row("model")]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).not.toHaveBeenCalled();
    });

    it("should drop a literal value when the row starts naming a dataset", () => {
      operator.operatorProperties.uiParameters = [{ ...row(undefined, "soupx"), choices: ["soupx", "decontx"] }];
      parserServiceMock.parse.mockReturnValue([row("dataset")]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).toHaveBeenCalledWith({ operatorId, parameters: [row("dataset", "")] });
    });

    // A dataset row's value is a version's own path, and a dataset-file row's is a file
    // inside one; neither is rebuilt from the code.
    it("should keep the chosen path while the row still names the same dataset resource", () => {
      operator.operatorProperties.uiParameters = [row("dataset", "/dataset/owner/reads/v1")];
      parserServiceMock.parse.mockReturnValue([row("dataset")]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).not.toHaveBeenCalled();

      operator.operatorProperties.uiParameters = [row("dataset_file", "/dataset/owner/reads/v1/query.h5ad")];
      parserServiceMock.parse.mockReturnValue([row("dataset_file")]);

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).not.toHaveBeenCalled();
    });

    // A version is not a file: the path a version picker left behind would answer a file
    // parameter with a directory, so switching between the two kinds clears it.
    it("should drop the version when a dataset row starts naming a file inside one", () => {
      operator.operatorProperties.uiParameters = [row("dataset", "/dataset/owner/reads/v1")];
      parserServiceMock.parse.mockReturnValue([row("dataset_file")]);
      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      expect(parametersChangedObserver).toHaveBeenCalledWith({ operatorId, parameters: [row("dataset_file", "")] });
    });
  });

  it("should not replay a previous parameter change to a late subscriber", () => {
    parserServiceMock.parse.mockReturnValue([parameter("count", "integer")]);

    service.syncStructureFromCode(operatorId, code);

    const lateObserver = observeParameterChanges();
    expect(lateObserver).not.toHaveBeenCalled();
  });

  it("should emit parser errors without replacing the current parameters", () => {
    operator.operatorProperties.uiParameters = [parameter("count", "integer", "42")];
    parserServiceMock.parse.mockImplementation(() => {
      throw new UiUdfParametersParseError("Only one Python UDF class can declare UiParameter values.");
    });

    const parametersChangedObserver = observeParameterChanges();
    const parseErrorObserver = vitest.fn();
    service.uiParametersParseError$.subscribe(parseErrorObserver);

    service.syncStructureFromCode(operatorId, code);

    expect(parametersChangedObserver).not.toHaveBeenCalled();
    expect(parseErrorObserver).toHaveBeenCalledWith({
      operatorId,
      message: "Only one Python UDF class can declare UiParameter values.",
    });
  });

  it("should rethrow a non-parse error without emitting a parse-error event", () => {
    const unexpectedError = new TypeError("cannot read properties of undefined");
    operator.operatorProperties.uiParameters = [parameter("count", "integer", "42")];
    parserServiceMock.parse.mockImplementation(() => {
      throw unexpectedError;
    });

    const parametersChangedObserver = observeParameterChanges();
    const parseErrorObserver = vitest.fn();
    service.uiParametersParseError$.subscribe(parseErrorObserver);

    // Only UiUdfParametersParseError is a user-facing parse problem; anything else is a defect
    // and must surface instead of being reported to the user as an editor parse error.
    expect(() => service.syncStructureFromCode(operatorId, code)).toThrow(unexpectedError);

    expect(parseErrorObserver).not.toHaveBeenCalled();
    expect(parametersChangedObserver).not.toHaveBeenCalled();
  });

  // Both nullish guards on the existing-parameter read are covered: the missing-key row exercises
  // the `?? []` right operand, the missing-object row the `?.` short-circuit in front of it.
  // operatorProperties is typed non-optional on OperatorPredicate, so the second row can only arise
  // from a malformed or legacy persisted operator record, never from a statically-typed caller.
  [
    { shape: "no uiParameters key", properties: {} as { uiParameters: UiUdfParameter[] } },
    { shape: "no operatorProperties at all", properties: undefined as unknown as { uiParameters: UiUdfParameter[] } },
  ].forEach(({ shape, properties }) => {
    it(`should treat a Python UDF with ${shape} as having no existing parameters`, () => {
      // Workflows saved before uiParameters existed (and freshly added UDFs) carry no such key.
      operator.operatorProperties = properties;
      parserServiceMock.parse.mockReturnValue([parameter("count", "integer"), parameter("name", "string")]);

      const parametersChangedObserver = observeParameterChanges();

      service.syncStructureFromCode(operatorId, code);

      // No existing values to preserve, so every parsed parameter starts blank.
      expect(parametersChangedObserver).toHaveBeenCalledWith({
        operatorId,
        parameters: [parameter("count", "integer", ""), parameter("name", "string", "")],
      });
      expect(parametersChangedObserver).toHaveBeenCalledOnce();
    });
  });

  it("should clear a previous parse error once the code parses again", () => {
    const parseErrorObserver = vitest.fn();
    service.uiParametersParseError$.subscribe(parseErrorObserver);

    parserServiceMock.parse.mockImplementationOnce(() => {
      throw new UiUdfParametersParseError("invalid parameters");
    });
    service.syncStructureFromCode(operatorId, code);

    parserServiceMock.parse.mockReturnValue([parameter("count", "integer")]);
    service.syncStructureFromCode(operatorId, code);

    // uiParametersParseError$ documents that an event WITHOUT a message clears the operator's
    // current parse error, so a successful re-parse must emit exactly {operatorId} and must never
    // report a message of its own.
    expect(parseErrorObserver.mock.calls).toEqual([[{ operatorId, message: "invalid parameters" }], [{ operatorId }]]);
  });

  it("should not replay a previous parser error to a late subscriber", () => {
    parserServiceMock.parse.mockImplementation(() => {
      throw new UiUdfParametersParseError("invalid parameters");
    });

    service.syncStructureFromCode(operatorId, code);

    const lateObserver = vitest.fn();
    service.uiParametersParseError$.subscribe(lateObserver);
    expect(lateObserver).not.toHaveBeenCalled();
  });

  it("should not parse code for non-Python UDF operators", () => {
    operator.operatorType = "Projection";

    const parametersChangedObserver = observeParameterChanges();

    service.syncStructureFromCode(operatorId, code);

    expect(parserServiceMock.parse).not.toHaveBeenCalled();
    expect(parametersChangedObserver).not.toHaveBeenCalled();
  });

  it("should read code from the shared operator property when editor code is omitted", () => {
    const sharedCode = 'self.UiParameter("count", AttributeType.INT)';
    graphMock.getSharedOperatorType.mockReturnValue(sharedOperatorType(sharedCode));
    parserServiceMock.parse.mockReturnValue([parameter("count", "integer")]);

    const parametersChangedObserver = observeParameterChanges();

    service.syncStructureFromCode(operatorId);

    expect(parserServiceMock.parse).toHaveBeenCalledWith(sharedCode, "python");
    expect(parametersChangedObserver).toHaveBeenCalledWith({
      operatorId,
      parameters: [parameter("count", "integer")],
    });
  });

  it("should warn and skip sync when shared code cannot be read", () => {
    const sharedCodeError = new Error("missing shared operator");
    const consoleWarnSpy = vitest.spyOn(console, "warn").mockImplementation(() => undefined);
    graphMock.getSharedOperatorType.mockImplementation(() => {
      throw sharedCodeError;
    });

    try {
      service.syncStructureFromCode(operatorId);

      expect(parserServiceMock.parse).not.toHaveBeenCalled();
      expect(consoleWarnSpy).toHaveBeenCalledWith(
        "Unable to read UDF code from shared operator properties.",
        sharedCodeError
      );
    } finally {
      consoleWarnSpy.mockRestore();
    }
  });

  it("should debounce YText changes and clean up the observer", () => {
    vitest.useFakeTimers();
    try {
      const sharedCodeText = sharedText('self.UiParameter("count", AttributeType.INT)');
      parserServiceMock.parse.mockReturnValue([parameter("count", "integer")]);

      const parametersChangedObserver = observeParameterChanges();
      const cleanup = service.attachToYCode(operatorId, sharedCodeText);

      expect(parserServiceMock.parse).toHaveBeenCalledOnce();
      expect(parametersChangedObserver).toHaveBeenCalledOnce();

      sharedCodeText.insert(sharedCodeText.length, "\n# changed");
      vitest.advanceTimersByTime(199);
      expect(parserServiceMock.parse).toHaveBeenCalledOnce();

      vitest.advanceTimersByTime(1);
      expect(parserServiceMock.parse).toHaveBeenCalledTimes(2);
      expect(parametersChangedObserver).toHaveBeenCalledTimes(2);

      cleanup();
      sharedCodeText.insert(sharedCodeText.length, "\n# after cleanup");
      vitest.advanceTimersByTime(200);
      expect(parserServiceMock.parse).toHaveBeenCalledTimes(2);
      expect(parametersChangedObserver).toHaveBeenCalledTimes(2);
    } finally {
      vitest.useRealTimers();
    }
  });

  it("should insert the computed parameter edit into shared code and re-sync the structure", () => {
    const sharedCode = "class ProcessTupleOperator(UDFOperatorV2):\n    pass\n";
    const sharedOperator = sharedOperatorType(sharedCode);
    graphMock.getSharedOperatorType.mockReturnValue(sharedOperator);
    parserServiceMock.computeParameterInsertion.mockReturnValue({ offset: 0, text: "# inserted\n" });
    parserServiceMock.parse.mockReturnValue([parameter("count", "integer")]);

    const parametersChangedObserver = observeParameterChanges();

    service.addParameter(operatorId, "count", "integer");

    expect(parserServiceMock.computeParameterInsertion).toHaveBeenCalledWith(sharedCode, "count", "integer", "python");
    const yCode = (sharedOperator.get("operatorProperties") as Yjs.Map<unknown>).get("code") as Yjs.Text;
    expect(yCode.toString()).toBe(`# inserted\n${sharedCode}`);
    expect(parserServiceMock.parse).toHaveBeenCalledWith(`# inserted\n${sharedCode}`, "python");
    expect(parametersChangedObserver).toHaveBeenCalledWith({
      operatorId,
      parameters: [parameter("count", "integer")],
    });
  });

  it("should throw without editing when shared code is unavailable", () => {
    const consoleWarnSpy = vitest.spyOn(console, "warn").mockImplementation(() => undefined);
    graphMock.getSharedOperatorType.mockImplementation(() => {
      throw new Error("missing shared operator");
    });

    try {
      expect(() => service.addParameter(operatorId, "count", "integer")).toThrow(UiUdfParametersEditError);
      expect(parserServiceMock.computeParameterInsertion).not.toHaveBeenCalled();
    } finally {
      consoleWarnSpy.mockRestore();
    }
  });

  function observeParameterChanges(): Mock {
    const parametersChangedObserver = vitest.fn();
    service.uiParametersChanged$.subscribe(parametersChangedObserver);
    return parametersChangedObserver;
  }

  it.each(["RUDF", "RUDFSource"])("syncs R declarations and preserves values for %s", operatorType => {
    operator.operatorType = operatorType;
    operator.operatorProperties.uiParameters = [parameter("count", "integer", "42")];
    parserServiceMock.parse.mockReturnValue([parameter("count", "integer"), parameter("label", "string")]);
    const observer = observeParameterChanges();

    service.syncStructureFromCode(operatorId, 'UiParameter("count", AttributeType$INT)');

    expect(parserServiceMock.parse).toHaveBeenCalledWith('UiParameter("count", AttributeType$INT)', "r");
    expect(observer).toHaveBeenCalledWith({
      operatorId,
      parameters: [parameter("count", "integer", "42"), parameter("label", "string")],
    });
  });

  it("adds an R declaration through the shared code buffer", () => {
    operator.operatorType = "RUDF";
    const sharedOperator = sharedOperatorType("function(table, port) table");
    graphMock.getSharedOperatorType.mockReturnValue(sharedOperator);
    parserServiceMock.computeParameterInsertion.mockReturnValue({
      offset: 0,
      text: "count <- UiParameter(...)$value\n",
    });
    parserServiceMock.parse.mockReturnValue([parameter("count", "integer")]);

    service.addParameter(operatorId, "count", "integer");

    expect(parserServiceMock.computeParameterInsertion).toHaveBeenCalledWith(
      "function(table, port) table",
      "count",
      "integer",
      "r"
    );
    expect(parserServiceMock.parse).toHaveBeenCalledWith(
      "count <- UiParameter(...)$value\nfunction(table, port) table",
      "r"
    );
  });
});

describe("R parameter synchronization with the real parser", () => {
  it.each(["RUDF", "RUDFSource"])("round-trips declarations through Yjs for %s", operatorType => {
    const operator = { operatorType, operatorProperties: { uiParameters: [parameter("count", "integer", "42")] } };
    const sharedOperator = sharedOperatorType('count <- UiParameter("count", AttributeType$INT)$value\nfunction() {}');
    const graph = { getOperator: () => operator, getSharedOperatorType: () => sharedOperator };
    const realService = new UiUdfParametersSyncService(
      { getTexeraGraph: () => graph } as unknown as WorkflowActionService,
      new UiUdfParametersParserService()
    );
    realService.uiParametersChanged$.subscribe(
      change => (operator.operatorProperties.uiParameters = change.parameters)
    );

    realService.addParameter("r-operator", "label", "string");
    expect(operator.operatorProperties.uiParameters).toEqual([
      parameter("label", "string"),
      parameter("count", "integer", "42"),
    ]);
    const yCode = (sharedOperator.get("operatorProperties") as Yjs.Map<unknown>).get("code") as Yjs.Text;
    const before = yCode.toString();
    expect(() => realService.addParameter("r-operator", "label", "string")).toThrow("declared already");
    expect(yCode.toString()).toBe(before);
  });
});

describe("Java parameter synchronization with the real parser", () => {
  it("adds declarations through Yjs and preserves saved values", () => {
    const operator = {
      operatorType: "JavaUDF",
      operatorProperties: { uiParameters: [parameter("count", "integer", "42")] },
    };
    const sharedOperator = sharedOperatorType('class JavaUDFOpExec { @UiParameter("count") int count; }');
    const graph = { getOperator: () => operator, getSharedOperatorType: () => sharedOperator };
    const service = new UiUdfParametersSyncService(
      { getTexeraGraph: () => graph } as unknown as WorkflowActionService,
      new UiUdfParametersParserService()
    );
    service.uiParametersChanged$.subscribe(change => (operator.operatorProperties.uiParameters = change.parameters));
    service.addParameter("java-operator", "label", "string");
    expect(operator.operatorProperties.uiParameters).toEqual([
      parameter("label", "string"),
      parameter("count", "integer", "42"),
    ]);
    expect(() => service.addParameter("java-operator", "label", "string")).toThrow("declared already");
  });
});

function parameter(
  attributeName: string,
  attributeType: UiUdfParameter["attribute"]["attributeType"],
  value = ""
): UiUdfParameter {
  return { attribute: { attributeName, attributeType }, value };
}

function sharedOperatorType(code: string): Yjs.Map<unknown> {
  const yjsDocument = new Yjs.Doc();
  const sharedOperator = yjsDocument.getMap<unknown>("operator");
  const operatorProperties = new Yjs.Map<unknown>();

  operatorProperties.set("code", new Yjs.Text(code));
  sharedOperator.set("operatorProperties", operatorProperties);
  return sharedOperator;
}

function sharedText(text: string): Yjs.Text {
  const yjsDocument = new Yjs.Doc();
  const sharedRootMap = yjsDocument.getMap<unknown>("root");
  const codeText = new Yjs.Text();

  sharedRootMap.set("code", codeText);
  codeText.insert(0, text);
  return codeText;
}
