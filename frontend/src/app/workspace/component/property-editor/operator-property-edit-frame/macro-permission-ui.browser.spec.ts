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
import { testMacro } from "../../../../common/testing/macro-graph";
import { OperatorPropertyEditFrameComponent } from "./operator-property-edit-frame.component";
import { configurePropertyEditorTestBed } from "./property-editor.spec-harness";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { FORM_DEBOUNCE_TIME_MS } from "../../../service/execute-workflow/execute-workflow.service";
import { OperatorSchema } from "../../../types/operator-schema.interface";
import { mockPoint, mockScanPredicate } from "../../../service/workflow-graph/model/mock-workflow-data";
import { mockScanSourceSchema } from "../../../service/operator-metadata/mock-operator-metadata.data";
import { DynamicSchemaService } from "../../../service/dynamic-schema/dynamic-schema.service";
import { WorkflowCompilingService } from "../../../service/compile-workflow/workflow-compiling.service";
import { page, userEvent } from "vitest/browser";
import { provideRouter } from "@angular/router";
import { MacroService } from "../../../service/macro/macro.service";
import { DEFAULT_WORKFLOW } from "../../../service/workflow-graph/model/workflow-action.service";
import { MacroDefinition, macroInstance, macroSchema } from "../../../../common/util/workflow-macro";

describe("Macro permissions in the property editor", () => {
  const predicates = [{ attribute: "price", condition: "<", value: "5" }];
  const filter = {
    ...mockScanSourceSchema,
    operatorType: "Filter",
    operatorVersion: "1",
    additionalMetadata: {
      ...mockScanSourceSchema.additionalMetadata,
      userFriendlyName: "Filter",
      operatorDescription: "",
    },
    jsonSchema: {
      type: "object",
      required: ["predicates"],
      properties: {
        predicates: {
          type: "array",
          title: "Predicates",
          description: "multiple predicates in OR",
          items: { $ref: "#/definitions/FilterPredicate" },
        },
      },
      definitions: {
        FilterPredicate: {
          type: "object",
          required: ["attribute", "condition"],
          properties: {
            attribute: { title: "Attribute", type: "string", enum: ["price", "cost"] },
            condition: { title: "Condition", type: "string", enum: ["<", ">", "=", "is null"] },
            value: {
              title: "Value",
              type: "string",
              hideTarget: "condition",
              hideType: "regex",
              hideExpectedValue: "is null|is not null",
            },
          },
        },
      },
    },
  } as OperatorSchema;
  const key = "price-filter";
  const childOp = {
    ...mockScanPredicate,
    operatorVersion: "1",
    operatorProperties: { predicates },
    customDisplayName: "Filter",
  };
  const configuredChild = testMacro("child", [childOp], {
    name: "Price filter",
    version: 1,
    wid: 12,
    formBinding: {
      fields: [
        {
          operatorID: childOp.operatorID,
          propertyKey: "predicates",
          displayName: "Predicates",
          id: key,
          permissions: { editable: ["/0/value"], add: [], remove: [] },
        },
      ],
    },
  });
  async function open(parent: boolean, choose: boolean, child: MacroDefinition = configuredChild, operator = childOp) {
    await page.viewport(540, 720);
    await configurePropertyEditorTestBed()
      .configureTestingModule({
        providers: [
          provideRouter([]),
          { provide: WorkflowCompilingService, useValue: { getOperatorInputSchemaMap: () => undefined } },
        ],
      })
      .compileComponents();
    const fixture = TestBed.createComponent(OperatorPropertyEditFrameComponent);
    const frame = fixture.componentInstance;
    const view = fixture.nativeElement as HTMLElement;
    const actions = TestBed.inject(WorkflowActionService);
    vi.spyOn(TestBed.inject(MacroService), "sourceFor").mockResolvedValue({
      metadata: { ...DEFAULT_WORKFLOW, name: "Price filter", wid: 12 },
      revisions: [1],
    });
    if (parent) actions.setMacroDependencies([child]);
    const op = parent ? macroInstance(child, "call") : operator;
    actions.addOperator(op, mockPoint);
    vi.spyOn(TestBed.inject(DynamicSchemaService), "getDynamicSchema").mockReturnValue(
      parent ? macroSchema(child, () => filter) : filter
    );
    view.style.cssText = "display:block;width:230px";
    fixture.componentRef.setInput("exposeChoosing", choose);
    fixture.componentRef.setInput("currentOperatorId", op.operatorID);
    const render = async (ms = 80) => {
      fixture.detectChanges();
      await new Promise(r => setTimeout(r, ms));
      fixture.detectChanges();
    };
    await render(FORM_DEBOUNCE_TIME_MS + 100);
    expect(view.scrollWidth).toBeLessThanOrEqual(view.clientWidth + 1);
    const buttons = () => Array.from(view.querySelectorAll<HTMLButtonElement>("button.state"));
    const read = () => actions.getTexeraGraph().getOperator(op.operatorID).operatorProperties;
    return { frame, view, read, render, buttons, actions };
  }
  it("distinguishes the occurrence value from the child's saved default without mutating either", async () => {
    const { frame, actions, view, read, render } = await open(false, false);
    const before = read();
    actions.runtimeProperties = () => ({
      predicates: [
        { ...predicates[0], value: "7" },
        { ...predicates[0], value: "11", privateKey: "not exposed" },
      ],
    });
    frame.rerenderEditorForm();
    await render();
    const value = view.querySelector<HTMLInputElement>(".property-editor-form input.ant-input")!;
    expect(value.value).toBe("5");
    expect(value.closest("nz-form-item")?.textContent).toMatch(/this run used\s*7/i);
    const text = view.textContent;
    expect(text).not.toMatch(/default\s*5/i);
    expect(text).toMatch(/this run used\s*11/i);
    expect(text).not.toContain("Unset");
    expect(text).not.toContain("not exposed");
    expect(text).not.toContain("{");
    expect(read()).toEqual(before);
    actions.runtimeProperties = () => undefined;
    frame.rerenderEditorForm();
    await render();
    expect(view.querySelector(".run-overrides")).toBeNull();
    expect(view.textContent).not.toMatch(/this run/i);
  });

  it("does not show a deleted row as a change to the remaining price", async () => {
    const second = { ...predicates[0], value: "10" };
    const { frame, actions, view, render } = await open(false, false, configuredChild, {
      ...childOp,
      operatorProperties: { predicates: [...predicates, second] },
    });
    actions.runtimeProperties = () => ({ predicates: [second] });
    frame.rerenderEditorForm();
    await render();
    expect(view.textContent).not.toMatch(/this run (?:used )?\s*10/i);
    expect(view.textContent).toContain("1 item");
    expect(view.textContent).toContain("2 items");
  });

  it("attributes a changed survivor to its editable default after a deletion", async () => {
    const { frame, actions, view, render } = await open(false, false, configuredChild, {
      ...childOp,
      operatorProperties: { predicates: [...predicates, { ...predicates[0], value: "10" }] },
    });
    actions.setFormBinding({
      fields: [
        {
          ...configuredChild.content.formBinding.fields[0],
          permissions: { editable: ["/1/value"], add: [], remove: [""] },
        },
      ],
    });
    actions.runtimeProperties = () => ({ predicates: [{ ...predicates[0], value: "7" }] });
    frame.rerenderEditorForm();
    await render();
    const inputs = view.querySelectorAll(".property-editor-form input.ant-input");
    expect(inputs[0].closest("nz-form-item")?.textContent).not.toMatch(/this run used\s*7/i);
    expect(inputs[1].closest("nz-form-item")?.textContent).toMatch(/this run used\s*7/i);
  });

  it("lets the child unlock only the number", async () => {
    const { view, render, buttons, actions } = await open(false, true);
    const checkbox = view.querySelector<HTMLInputElement>(".expose-box input")!;
    await userEvent.click(checkbox);
    await render();
    expect(buttons()).toHaveLength(3);
    expect(buttons().every(b => b.offsetWidth <= 28 && b.getAttribute("aria-label"))).toBe(true);
    expect(view.textContent).toContain("Parent can");
    expect(view.querySelector("button.add .anticon-plus")).not.toBeNull();
    expect(view.querySelector("button.remove .anticon-delete")).not.toBeNull();
    await userEvent.click(buttons()[2]);
    await render();
    expect(buttons().map(b => b.getAttribute("aria-pressed"))).toEqual(["false", "false", "true"]);
    const rights = () => actions.getFormBinding().fields[0].permissions;
    expect(rights()).toEqual({ editable: ["/0/value"], add: [], remove: [] });
    const list = view.querySelectorAll<HTMLInputElement>(".actions input");
    await userEvent.click(list[0]);
    await render();
    expect(rights()?.add).toEqual([""]);
    expect(rights()?.remove).toEqual([]);
    await userEvent.click(list[1]);
    await render();
    expect(view.innerText).toContain("replace");
  });
  it("keeps locked units disabled and resets the parent's value", async () => {
    const { view, frame, render, read } = await open(true, false);
    expect(read()).toEqual({});
    const disabled = () => Object.keys(predicates[0]).map(k => frame.formlyFormGroup!.get([key, "0", k])!.disabled);
    expect(disabled()).toEqual([true, true, false]);
    expect(view.querySelector(".state")).toBeNull();
    expect(view.querySelector(".add, .remove")).toBeNull();
    frame.setInteractivity(false);
    await render();
    frame.setInteractivity(true);
    await render();
    expect(disabled()).toEqual([true, true, false]);
    const input = view.querySelector<HTMLInputElement>(".property-editor-form input.ant-input")!;
    await userEvent.fill(input, "7");
    await render(FORM_DEBOUNCE_TIME_MS + 150);
    expect(read()).toEqual({ [key]: [{ ...predicates[0], value: "7" }] });
    expect(predicates[0].value).toBe("5");
    await userEvent.click(view.querySelector(".reset-macro-defaults")!);
    await render(FORM_DEBOUNCE_TIME_MS + 150);
    expect(read()).toEqual({});
    expect(frame.formlyFormGroup!.get([key, "0", "value"])!.value).toBe("5");
    expect(disabled()).toEqual([true, true, false]);
  });
  it("keeps the second price locked when the caller deletes the first predicate and reopens the editor", async () => {
    const second = { ...predicates[0], value: "10" };
    const child = testMacro("child", [{ ...childOp, operatorProperties: { predicates: [...predicates, second] } }], {
      wid: 12,
      formBinding: {
        fields: [
          {
            ...configuredChild.content.formBinding.fields[0],
            permissions: { editable: ["/0/value"], remove: [""], add: [] },
          },
        ],
      },
    });
    const { view, frame, render, read, actions } = await open(true, false, child);
    const values = () =>
      Array.from(view.querySelectorAll<HTMLInputElement>(".property-editor-form input.ant-input")).map(e => [
        e.value,
        e.disabled,
      ]);
    expect(values()).toEqual([
      ["5", false],
      ["10", true],
    ]);
    expect(view.querySelector("button.add")).toBeNull();
    const remove = () => view.querySelector<HTMLButtonElement>("button.remove")!;
    frame.setInteractivity(false);
    await render();
    expect(remove().matches(":disabled")).toBe(true);
    frame.setInteractivity(true);
    await render();
    expect(remove().matches(":disabled")).toBe(false);
    await userEvent.click(view.querySelector("button.remove")!);
    await render(FORM_DEBOUNCE_TIME_MS + 150);
    expect(read()).toEqual({ [key]: [second] });
    expect(values()).toEqual([["10", true]]);
    frame.rerenderEditorForm();
    await render();
    expect(values()).toEqual([["10", true]]);
    expect(view.querySelector(".inherited-default")).toBeNull();
    await userEvent.click(view.querySelector(".reset-macro-defaults")!);
    await render(FORM_DEBOUNCE_TIME_MS + 150);
    expect(values()).toEqual([
      ["5", false],
      ["10", true],
    ]);
    actions.setOperatorProperty("call", { [key]: [second] });
    await render();
    expect(values()).toEqual([["10", true]]);
    actions.setOperatorProperty("call", { [key]: predicates });
    await render();
    expect(values()).toEqual([["5", false]]);
    await userEvent.fill(view.querySelector(".property-editor-form input.ant-input")!, "8");
    await render(FORM_DEBOUNCE_TIME_MS + 150);
    expect(read()).toEqual({ [key]: [{ ...predicates[0], value: "8" }] });
    expect(predicates[0].value).toBe("5");
  });

  it("does not allow the caller to forward inherited locks", async () => {
    const { view, render, buttons } = await open(true, true);
    await userEvent.click(view.querySelector(".expose-box input")!);
    await render();
    expect(buttons().map(b => b.disabled)).toEqual([true, true, false]);
    expect(Array.from(view.querySelectorAll<HTMLInputElement>(".actions input")).map(b => b.disabled)).toEqual([
      true,
      true,
    ]);
  });
});
