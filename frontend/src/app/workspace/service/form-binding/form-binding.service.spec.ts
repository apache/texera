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
import { testPort, testMacro, setMacroGraph } from "../../../common/testing/macro-graph";
import { testBinding } from "../../../common/testing/workflow-graph";

import { TestBed } from "@angular/core/testing";
import { FormBindingService } from "./form-binding.service";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { WorkflowUtilService } from "../workflow-graph/util/workflow-util.service";
import { JointUIService } from "../joint-ui/joint-ui.service";
import { UndoRedoService } from "../undo-redo/undo-redo.service";
import { OperatorMetadataService } from "../operator-metadata/operator-metadata.service";
import { StubOperatorMetadataService } from "../operator-metadata/stub-operator-metadata.service";
import { commonTestProviders } from "../../../common/testing/test-utils";
import { mockPoint, mockScanPredicate, mockSentimentPredicate } from "../workflow-graph/model/mock-workflow-data";
import { MacroDefinition, macroInstance } from "../../../common/util/workflow-macro";
import { exportedWorkflow } from "../../../common/type/workflow";

describe("FormBindingService", () => {
  let service: FormBindingService;
  let workflowActionService: WorkflowActionService;

  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [
        FormBindingService,
        WorkflowActionService,
        WorkflowUtilService,
        JointUIService,
        UndoRedoService,
        { provide: OperatorMetadataService, useClass: StubOperatorMetadataService },
        ...commonTestProviders,
      ],
    });
    service = TestBed.inject(FormBindingService);
    workflowActionService = TestBed.inject(WorkflowActionService);
    workflowActionService.addOperator(mockScanPredicate, mockPoint);
  });

  const scanId = mockScanPredicate.operatorID;

  it("undoes macro parameter exposure, renaming and removal through the existing form bindings", () => {
    setMacroGraph(workflowActionService, { id: "macro", inputs: [], outputs: [] });
    const undo = TestBed.inject(UndoRedoService);
    workflowActionService.bundleMacroActions(() => service.addBinding(scanId, "tableName"));
    const original = service.getConfig().fields[0];
    workflowActionService.bundleMacroActions(() => service.updateBinding(original.id, { displayName: "名前 café" }));
    workflowActionService.bundleMacroActions(() => service.removeBinding(original.id));
    expect(service.getConfig().fields).toEqual([]);
    undo.undoAction();
    expect(service.getConfig().fields[0].displayName).toBe("名前 café");
    undo.undoAction();
    expect(service.getConfig().fields).toEqual([original]);
    undo.undoAction();
    expect(service.getConfig().fields).toEqual([]);
    undo.redoAction();
    expect(service.getConfig().fields).toEqual([original]);
  });

  it("resolves and edits three nested macro levels without changing another instance or the pinned definitions", () => {
    const definitions: MacroDefinition[] = [];
    let inner = { ...mockScanPredicate, operatorID: "leaf", operatorProperties: { tableName: "initial" } };
    for (let level = 0; level < 3; level++) {
      const id = `form-level-${level}`;
      const definition = testMacro(id, [inner], {
        ...workflowActionService.getWorkflowContent(),
        links: [],
        name: `Level ${level}`,
        outputs: [testPort("output-0", inner.operatorID)],
        formBinding: testBinding(inner.operatorID, level ? "exposed" : "tableName", "exposed", "Table"),
      });
      definitions.push(definition);
      inner = macroInstance(definition, `nested-${level}`) as typeof inner;
    }
    workflowActionService.setMacroDependencies(definitions);
    for (const id of ["first", "second"]) {
      workflowActionService.addOperator(
        { ...inner, operatorID: id, operatorProperties: { exposed: "initial" } },
        mockPoint
      );
      service.addBinding(id, "exposed");
    }
    const before = JSON.stringify(definitions);
    const [first, second] = service.resolveFields();
    expect(first.schema?.title).toBe("Table");
    expect(first.brokenReason).toBeUndefined();
    const portable = JSON.parse(
      JSON.stringify(exportedWorkflow(workflowActionService.getWorkflowContent(), undefined))
    );
    workflowActionService.reloadWorkflow({ ...workflowActionService.getWorkflow(), content: portable }, false);
    const undo = TestBed.inject(UndoRedoService);
    for (const value of ["東京 café", ""]) {
      const beforeEdit = workflowActionService.getWorkflowContent();
      workflowActionService.bundleMacroActions(() => service.writeValue(first.binding, value));
      const afterEdit = workflowActionService.getWorkflowContent();
      undo.undoAction();
      expect(workflowActionService.getWorkflowContent()).toEqual(beforeEdit);
      undo.redoAction();
      expect(workflowActionService.getWorkflowContent()).toEqual(afterEdit);
      expect(service.resolveFields().map(f => f.value)).toEqual([value, "initial"]);
    }
    expect(JSON.stringify(definitions)).toBe(before);
    service.updateBinding(first.binding.id, { propertyKey: "missing" });
    expect(service.resolveFields()[0].brokenReason).toContain("not a setting");
    expect(service.readValue(second.binding.operatorID, second.binding.propertyKey)).toBe("initial");
  });

  it("starts with nothing exposed and no result list, so the final steps show", () => {
    expect(service.getConfig().fields).toEqual([]);
    expect(service.getConfig().shownResultIds).toBeUndefined();
  });

  describe("exposing a property", () => {
    it("shows the inherited M-node default in Form View without storing it as an override", () => {
      const child = testMacro("child", [{ ...mockScanPredicate, operatorProperties: { tableName: "source" } }], {
        formBinding: testBinding(scanId, "tableName", "table"),
      });
      workflowActionService.setMacroDependencies([child]);
      workflowActionService.addOperator(macroInstance(child, "call"), mockPoint);
      service.addBinding("call", "table");
      const [field] = service.resolveFields();
      expect(field.value).toBe("source");
      expect(service.readValue("call", "table")).toBe("source");
      expect(workflowActionService.getTexeraGraph().getOperator("call").operatorProperties).toEqual({});
      service.writeValue(field.binding, "");
      expect(service.readValue("call", "table")).toBe("");
    });

    it("keeps caller permissions on the surviving predicate and drops deleted grants", () => {
      const first = { attribute: "price", condition: "<", value: "5" };
      const second = { attribute: "cost", condition: ">", value: "15" };
      workflowActionService.setOperatorProperty(scanId, { predicates: [first, second] });
      service.addBinding(scanId, "predicates");
      const [binding] = service.getConfig().fields;
      service.updateBinding(binding.id, {
        permissions: { editable: ["/0/attribute", "/1/value"], add: [], remove: [""] },
      });
      service.writeValue(binding, [second]);
      expect(service.getConfig().fields[0].permissions).toEqual({ editable: ["/0/value"], add: [], remove: [""] });
      service.writeValue(binding, []);
      expect(service.getConfig().fields[0].permissions?.editable).toEqual([]);
    });

    it("starts a structured binding locked and round-trips explicit unit and list permissions", () => {
      const predicates = [{ attribute: "price", condition: "<", value: "5" }];
      workflowActionService.setOperatorProperty(scanId, { predicates });
      service.addBinding(scanId, "predicates");
      const [binding] = service.getConfig().fields;
      expect(binding.permissions).toEqual({ editable: [], add: [], remove: [] });
      const permissions = { editable: ["/0/value"], add: [""], remove: [] };
      service.updateBinding(binding.id, { permissions });
      expect(workflowActionService.getWorkflowContent().formBinding?.fields[0].permissions).toEqual(permissions);
      expect(service.readValue(scanId, "predicates")).toEqual(predicates);
    });

    it("seeds the input from the operator's schema and current value", () => {
      workflowActionService.setOperatorProperty(scanId, { tableName: "twitter" });

      service.addBinding(scanId, "tableName");

      const [binding] = service.getConfig().fields;
      expect(binding.operatorID).toBe(scanId);
      expect(binding.propertyKey).toBe("tableName");
      // taken from the schema, so the author starts from a readable label
      expect(binding.displayName).toBe("table name");
      // Not seeded from the schema: that description is written for whoever wired the
      // operator up, and shown to a reader it reads as advice the author never gave.
      expect(binding.helpText).toBeUndefined();
    });

    it("does not expose the same property twice", () => {
      service.addBinding(scanId, "tableName");
      service.addBinding(scanId, "tableName");

      expect(service.getConfig().fields.length).toBe(1);
    });
  });

  // Filling in an input is the same edit as changing the property on the regular
  // canvas. That equivalence is what lets both views run the very same workflow.
  describe("filling in a value", () => {
    it("writes through to the operator's property", () => {
      service.addBinding(scanId, "tableName");
      const [binding] = service.getConfig().fields;

      service.writeValue(binding, "reddit");

      expect(workflowActionService.getTexeraGraph().getOperator(scanId).operatorProperties["tableName"]).toBe("reddit");
    });

    it("leaves the operator's other properties alone", () => {
      workflowActionService.setOperatorProperty(scanId, { tableName: "twitter", keep: "me" });
      service.addBinding(scanId, "tableName");
      const [binding] = service.getConfig().fields;

      service.writeValue(binding, "reddit");

      expect(workflowActionService.getTexeraGraph().getOperator(scanId).operatorProperties["keep"]).toBe("me");
    });
  });

  describe("resolving against the live graph", () => {
    it("pairs a healthy binding with its value and schema", () => {
      workflowActionService.setOperatorProperty(scanId, { tableName: "twitter" });
      service.addBinding(scanId, "tableName");

      const [resolved] = service.resolveFields();

      expect(resolved.value).toBe("twitter");
      expect(resolved.schema?.title).toBe("table name");
      expect(resolved.operatorLabel).toBe("Source: Scan");
      expect(resolved.brokenReason).toBeUndefined();
    });

    // Deleting the operator on the regular canvas must not leave the form offering an
    // input that can no longer do anything.
    it("flags a binding whose operator is gone", () => {
      service.addBinding(scanId, "tableName");
      workflowActionService.deleteOperator(scanId);

      const [resolved] = service.resolveFields();

      expect(resolved.brokenReason).toContain("removed from the workflow");
    });

    it("flags a raw key that is not a property of its operator", () => {
      service.addBinding(scanId, "tableName");
      const [binding] = service.getConfig().fields;

      service.updateBinding(binding.id, { propertyKey: "nonsense" });

      expect(service.resolveFields()[0].brokenReason).toContain("not a setting of");
    });
  });

  describe("arranging the form", () => {
    beforeEach(() => {
      workflowActionService.addOperator(mockSentimentPredicate, mockPoint);
      service.addBinding(scanId, "tableName");
      service.addBinding(mockSentimentPredicate.operatorID, "attribute");
    });

    it("reorders by moving an input to a new position", () => {
      service.reorder(1, 0);

      expect(service.getConfig().fields.map(p => p.propertyKey)).toEqual(["attribute", "tableName"]);
    });

    it("ignores a move that goes nowhere or out of range", () => {
      service.reorder(0, 0);
      service.reorder(0, 5);
      service.reorder(-1, 0);

      expect(service.getConfig().fields.map(p => p.propertyKey)).toEqual(["tableName", "attribute"]);
    });

    // The id is what reordering and removal key on, so renaming must not disturb them.
    it("keeps identity when the display name or raw key changes", () => {
      const [first] = service.getConfig().fields;

      service.updateBinding(first.id, { displayName: "Input table", propertyKey: "tableName" });

      expect(service.getConfig().fields[0].id).toBe(first.id);
      expect(service.getConfig().fields[0].displayName).toBe("Input table");
    });

    it("removes an input", () => {
      const [first] = service.getConfig().fields;

      service.removeBinding(first.id);

      expect(service.getConfig().fields.map(p => p.propertyKey)).toEqual(["attribute"]);
    });
  });

  // The tick box in the property editor drives these two, so they have to be exact
  // inverses of each other for a double-click to be a no-op.
  describe("the property editor's expose tick box", () => {
    it("reports whether a property is already on the form", () => {
      expect(service.isExposed(scanId, "tableName")).toBe(false);

      service.addBinding(scanId, "tableName");

      expect(service.isExposed(scanId, "tableName")).toBe(true);
      expect(service.isExposed(scanId, "somethingElse")).toBe(false);
    });

    it("adds the property when ticked and removes it when unticked", () => {
      service.setExposed(scanId, "tableName", true);
      expect(service.getConfig().fields.map(p => p.propertyKey)).toEqual(["tableName"]);

      service.setExposed(scanId, "tableName", false);
      expect(service.getConfig().fields).toEqual([]);
    });

    it("is idempotent in both directions", () => {
      service.setExposed(scanId, "tableName", true);
      service.setExposed(scanId, "tableName", true);
      expect(service.getConfig().fields.length).toBe(1);

      service.setExposed(scanId, "tableName", false);
      service.setExposed(scanId, "tableName", false);
      expect(service.getConfig().fields.length).toBe(0);
    });
  });

  // Choosing what a form offers means visiting several operators, so the mode has to
  // survive each tick rather than closing itself.
  describe("the choose-fields mode", () => {
    it("starts off", () => {
      expect(service.isChoosing()).toBe(false);
    });

    it("stays on across ticking properties", () => {
      service.setChoosing(true);

      service.setExposed(scanId, "tableName", true);
      service.setExposed(scanId, "tableName", false);

      expect(service.isChoosing()).toBe(true);
    });

    it("only ends when it is switched off", () => {
      service.setChoosing(true);
      service.setChoosing(false);

      expect(service.isChoosing()).toBe(false);
    });

    it("announces changes, and only real ones", () => {
      const seen: boolean[] = [];
      const sub = service.choosing$.subscribe(v => seen.push(v));

      service.setChoosing(true);
      service.setChoosing(true);
      service.setChoosing(false);

      expect(seen).toEqual([false, true, false]);
      sub.unsubscribe();
    });
  });

  // A property is rarely one box. The author names what the reader sees and hides what
  // is none of their business; the schema's own labels are only the default.
  describe("naming and hiding the fields inside an input", () => {
    let bindingId: string;

    beforeEach(() => {
      service.addBinding(scanId, "tableName");
      bindingId = service.getConfig().fields[0].id;
    });

    it("says nothing until the author decides something", () => {
      expect(service.getConfig().fields[0].overrides).toBeUndefined();
      expect(service.getConfig().fields[0].overrides?.["alias"]).toBeUndefined();
    });

    it("renames one field without touching the others", () => {
      service.setFieldOverride(bindingId, "alias", { displayName: "Rename to" });

      const b = service.getConfig().fields[0];
      expect(b.overrides?.["alias"]?.displayName).toBe("Rename to");
      expect(b.overrides?.["attribute"]).toBeUndefined();
    });

    it("hides a field and can bring it back", () => {
      service.setFieldOverride(bindingId, "alias", { hidden: true });
      expect(service.getConfig().fields[0].overrides?.["alias"]?.hidden).toBe(true);

      service.setFieldOverride(bindingId, "alias", { hidden: false });
      expect(service.getConfig().fields[0].overrides?.["alias"]?.hidden).toBeUndefined();
    });

    // Otherwise the definition slowly fills up with every field the author looked at.
    it("keeps no entry for a field back at its defaults", () => {
      service.setFieldOverride(bindingId, "alias", { displayName: "x" });
      service.setFieldOverride(bindingId, "alias", { displayName: "" });

      expect(service.getConfig().fields[0].overrides).toBeUndefined();
    });

    // An explicit `undefined` in the patch clears the value, exactly like an empty one; it
    // must not leave a hollow override that would serialize to `{}`.
    it("keeps no entry when a patch value is explicitly undefined", () => {
      service.setFieldOverride(bindingId, "alias", { displayName: undefined });
      expect(service.getConfig().fields[0].overrides).toBeUndefined();

      service.setFieldOverride(bindingId, "alias", { displayName: "Renamed" });
      service.setFieldOverride(bindingId, "alias", { displayName: undefined });
      expect(service.getConfig().fields[0].overrides).toBeUndefined();
    });

    it("leaves a field alone when the binding does not exist", () => {
      service.setFieldOverride("no-such-binding", "alias", { hidden: true });

      expect(service.getConfig().fields[0].overrides).toBeUndefined();
    });
  });

  describe("choosing which results to show", () => {
    // The form records only its own selection. It never writes the canvas's view-result flags:
    // the picker offers exactly the operators the workflow already views or ends with, so those
    // results are already materialised, and a canvas user's own view-result choices are left untouched.
    it("starts the saved list from the default handed in on the first choice, without touching the canvas", () => {
      // Until the author chooses, the list is absent (the final steps show). The first toggle
      // materialises that default and flips the one step, so nothing the author saw disappears.
      const setView = vi.spyOn(workflowActionService, "setViewOperatorResults");
      expect(service.getConfig().shownResultIds).toBeUndefined();

      service.toggleShownResult(scanId, ["final-1", "final-2"]);
      expect(service.getConfig().shownResultIds).toEqual(["final-1", "final-2", scanId]);

      service.toggleShownResult("final-1", ["final-1", "final-2"]);
      expect(service.getConfig().shownResultIds).toEqual(["final-2", scanId]);

      expect(setView).not.toHaveBeenCalled();
    });

    it("flips within the saved list once there is one, ignoring the default", () => {
      // After the first choice the list is exhaustive: a step that became final later is not in it and
      // does not sneak in through the default argument.
      service.updateConfig({ shownResultIds: [scanId] });

      service.toggleShownResult("new-final", ["new-final", scanId]);
      expect(service.getConfig().shownResultIds).toEqual([scanId, "new-final"]);

      service.toggleShownResult(scanId, ["new-final", scanId]);
      expect(service.getConfig().shownResultIds).toEqual(["new-final"]);
    });

    it("can store 'no results': turning off the only shown step leaves an empty list, not an absent one", () => {
      // [] is a real authoring choice (no results section); absent would fall back to the final steps.
      service.toggleShownResult(scanId, [scanId]);
      expect(service.getConfig().shownResultIds).toEqual([]);
    });
  });

  describe("reading, labeling and schema lookup", () => {
    it("resolves the schema once per operator and refreshes it on the next pass", () => {
      service.addBinding(scanId, "tableName");
      service.addBinding(scanId, "secondField");
      const schema = vi.spyOn((service as any).dynamicSchemaService, "getDynamicSchema");
      const fields = service.resolveFields();
      expect(fields).toHaveLength(2);
      expect(fields[0].schema).toBeDefined();
      expect(schema).toHaveBeenCalledTimes(1);
      schema.mockReturnValue({ jsonSchema: { properties: { secondField: { type: "string" } } } });
      expect(service.resolveFields()[1].schema).toEqual({ type: "string" });
      expect(schema).toHaveBeenCalledTimes(2);
    });

    it("reads a value off the operator, undefined once the operator is gone", () => {
      workflowActionService.setOperatorProperty(scanId, { tableName: "twitter" });
      expect(service.readValue(scanId, "tableName")).toBe("twitter");
      expect(service.readValue("missing", "tableName")).toBeUndefined();
    });

    it("writing to a missing operator is a no-op", () => {
      expect(() =>
        service.writeValue({ id: "b", operatorID: "gone", propertyKey: "x", displayName: "" }, 1)
      ).not.toThrow();
    });

    it("labels by custom name (trimmed), else falls back to the operator type", () => {
      expect(service.operatorLabel({ customDisplayName: "  My Step  ", operatorType: "X" } as any)).toBe("My Step");
      expect(service.operatorLabel({ operatorType: "UnknownType" } as any)).toBe("UnknownType");
    });

    it("returns empty properties for a missing operator", () => {
      expect((service as any).operatorSchemaProperties("gone")).toEqual({});
    });

    it("falls back to the static schema when there is no dynamic one", () => {
      vi.spyOn((service as any).dynamicSchemaService, "getDynamicSchema").mockImplementation(() => {
        throw new Error("none");
      });
      expect((service as any).operatorSchemaProperties(scanId)).toBeDefined();
    });

    it("returns empty properties when neither dynamic nor static resolves", () => {
      vi.spyOn((service as any).dynamicSchemaService, "getDynamicSchema").mockImplementation(() => {
        throw new Error("none");
      });
      vi.spyOn((service as any).operatorMetadataService, "getOperatorSchema").mockImplementation(() => {
        throw new Error("none");
      });
      expect((service as any).operatorSchemaProperties(scanId)).toEqual({});
    });

    it("treats a dynamic schema that carries no properties as empty", () => {
      vi.spyOn((service as any).dynamicSchemaService, "getDynamicSchema").mockReturnValue({ jsonSchema: {} } as any);
      expect((service as any).operatorSchemaProperties(scanId)).toEqual({});
    });

    it("treats a static schema that carries no properties as empty", () => {
      vi.spyOn((service as any).dynamicSchemaService, "getDynamicSchema").mockImplementation(() => {
        throw new Error("none");
      });
      vi.spyOn((service as any).operatorMetadataService, "getOperatorSchema").mockReturnValue({
        jsonSchema: {},
      } as any);
      expect((service as any).operatorSchemaProperties(scanId)).toEqual({});
    });

    it("labels an exposed property by its raw key when the schema has no title", () => {
      service.addBinding(scanId, "no-such-setting");
      const [binding] = service.getConfig().fields;
      expect(binding.displayName).toBe("no-such-setting");
    });
  });

  // The definition is presentation only; a run reads operator properties and the
  // graph. This is what guarantees a workflow still runs when its form is broken.
  it("keeps the definition out of the executable graph", () => {
    service.addBinding(scanId, "tableName");

    const content = workflowActionService.getWorkflowContent();

    expect(content.formBinding?.fields.length).toBe(1);
    expect(Object.keys(content.operators[0])).not.toContain("formBinding");
    expect(Object.keys(content.operators[0].operatorProperties)).not.toContain("displayName");
  });
});
