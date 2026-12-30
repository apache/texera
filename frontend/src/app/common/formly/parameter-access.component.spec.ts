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
import { UntypedFormGroup } from "@angular/forms";
import { FormlyFieldConfig, FormlyForm, FormlyModule } from "@ngx-formly/core";
import { FormlyNgZorroAntdModule } from "@ngx-formly/ng-zorro-antd";
import { FormlyJsonschema } from "@ngx-formly/core/json-schema";
import { DeleteOutline, PlusOutline } from "@ant-design/icons-angular/icons";
import { NZ_ICONS } from "ng-zorro-antd/icon";
import { ExposePropertyWrapperComponent } from "./expose-property-wrapper/expose-property-wrapper.component";
import { TEXERA_FORMLY_CONFIG } from "./formly-config";
import { parameterRowSources } from "../util/parameter-permissions";
import { ArrayTypeComponent } from "./array.type";
import { ParameterAccessComponent, restrictParameter } from "./parameter-access.component";

describe("Parameter API", () => {
  const predicates = [{ column: "price", comparison: "<", value: 5, "a/b~": false }];
  it("exposes the actual field and keeps inherited locks when forwarding", async () => {
    const fixture = TestBed.createComponent(ParameterAccessComponent);
    const write = vi.fn();
    const root: FormlyFieldConfig = {
      key: "predicates",
      props: {
        parameterEditor: {
          read: () => ({ permissions: { editable: [], add: [], remove: [] } }),
          write,
        },
      },
    };
    const parent = { key: "0", parent: root };
    fixture.componentInstance.field = { key: "a/b~", parent, props: { label: "Value" } };
    fixture.detectChanges();
    await fixture.whenStable();
    const toggle = () => fixture.nativeElement.querySelector("button") as HTMLButtonElement;
    expect(toggle().querySelector("svg")).toBeTruthy();
    expect(toggle().getAttribute("aria-pressed")).toBe("false");
    expect(toggle().getAttribute("aria-label")).toBe("Parent can edit predicates item 1 Value");
    toggle().click();
    expect(write).toHaveBeenCalledWith({ editable: ["/0/a~1b~0"], add: [], remove: [] });
    fixture.componentInstance.field.props!["parameterLocked"] = true;
    fixture.detectChanges();
    expect(toggle().disabled).toBe(true);
    expect(toggle().textContent).toContain("Locked");
    toggle().click();
    expect(write).toHaveBeenCalledTimes(1);
  });

  it("exposes separate row locks on a multi-select nested inside an author property", () => {
    TestBed.configureTestingModule({
      imports: [FormlyModule.forRoot(TEXERA_FORMLY_CONFIG), FormlyNgZorroAntdModule],
      providers: [{ provide: NZ_ICONS, useValue: [DeleteOutline, PlusOutline] }],
    });
    const field = TestBed.inject(FormlyJsonschema).toFieldConfig({
      type: "object",
      properties: { keys: { type: "array", uniqueItems: true, items: { type: "string", enum: ["x", "y"] } } },
    });
    field.key = "group";
    field.props = { parameterEditor: { read: () => ({}), write: vi.fn() } };
    const fixture = TestBed.createComponent(FormlyForm);
    fixture.componentRef.setInput("model", { group: { keys: ["x", "y"] } });
    fixture.componentRef.setInput("fields", [field]);
    fixture.detectChanges();
    expect(fixture.nativeElement.querySelectorAll("button.state")).toHaveLength(2);
    expect(
      fixture.nativeElement.querySelectorAll('[role="group"][aria-label="Parent can edit keys"] input')
    ).toHaveLength(2);
  });

  it("uses list actions and individual locks for connected multi-select attributes", () => {
    TestBed.configureTestingModule({ imports: [FormlyModule.forRoot(TEXERA_FORMLY_CONFIG), FormlyNgZorroAntdModule] });
    const attributes = () =>
      TestBed.inject(FormlyJsonschema).toFieldConfig({
        type: "array",
        title: "Group By Keys",
        uniqueItems: true,
        items: { type: "string", enum: ["price", "cost"] },
      });
    const author = attributes();
    ExposePropertyWrapperComponent.decorate(author, () => true, vi.fn());
    expect(author.type).toBe("parameter-list");
    expect(author.props).toMatchObject({ canAdd: true, canRemove: true });
    const caller = attributes();
    restrictParameter(caller, { editable: ["/1"], add: [""], remove: [] }, ["price", "cost"]);
    expect(caller.props).toMatchObject({ canAdd: true, canRemove: false });
    const makeRow = caller.fieldArray as (field: FormlyFieldConfig) => FormlyFieldConfig;
    const first = makeRow(caller);
    expect(first.props?.disabled).toBe(true);
    const next = makeRow({ ...caller, fieldGroup: [first] });
    expect(next.type).toBe("enum");
    expect(next.props?.["multiple"]).toBeFalsy();
    expect(next.props?.["parameterLocked"]).toBe(false);
    expect(next.props?.["options"]).toHaveLength(2);
    const fixture = TestBed.createComponent(FormlyForm);
    caller.key = "keys";
    const model = { keys: ["price", "cost"] };
    const form = new UntypedFormGroup({});
    fixture.componentRef.setInput("form", form);
    fixture.componentRef.setInput("model", model);
    fixture.componentRef.setInput("fields", [caller]);
    fixture.detectChanges();
    expect(form.get(["keys", 0])?.disabled).toBe(true);
    expect(form.get(["keys", 1])?.enabled).toBe(true);
    expect(fixture.nativeElement.querySelectorAll("button.add")).toHaveLength(1);
    expect(fixture.nativeElement.querySelector("button.remove")).toBeNull();
    expect(model.keys).toEqual(["price", "cost"]);
  });

  it("keeps add and remove independent and explains full replacement", () => {
    const fixture = TestBed.createComponent(ParameterAccessComponent);
    let permissions = { editable: [] as string[], add: [] as string[], remove: [] as string[] };
    fixture.componentInstance.field = {
      key: "predicates",
      fieldArray: {},
      props: {
        parameterEditor: {
          read: () => ({ permissions }),
          write: (next: typeof permissions) => (permissions = next),
        },
      },
    };
    fixture.detectChanges();
    const controls = fixture.nativeElement.querySelectorAll("input");
    controls[0].click();
    expect(permissions).toEqual({ editable: [], add: [""], remove: [] });
    controls[1].click();
    fixture.detectChanges();
    expect(permissions.remove).toEqual([""]);
    expect(fixture.nativeElement.innerText ?? fixture.nativeElement.textContent).toContain("replace");
  });

  it("keeps locked fields visible and editable units independent on repeated rows", () => {
    const list: FormlyFieldConfig = {
      type: "array",
      fieldGroup: [],
      fieldArray: () => ({
        fieldGroup: [{ key: "column" }, { key: "comparison" }, { key: "value" }],
      }),
    };
    restrictParameter(list, { editable: ["/0/value"], add: [""], remove: [] }, predicates);
    expect(list.type).toBe("parameter-list");
    expect(list.props).toMatchObject({ canAdd: true, canRemove: false });
    const makeRow = list.fieldArray as (field: FormlyFieldConfig) => FormlyFieldConfig;
    const row = makeRow(list);
    expect(row.fieldGroup!.map(f => !!f.props?.disabled)).toEqual([true, true, false]);
    list.fieldGroup!.push(row);
    expect(makeRow(list).fieldGroup!.some(f => f.props?.disabled)).toBe(false);
    expect(predicates[0].value).toBe(5);
  });

  it("lets the parent fill a new row after removing all defaults when both list actions are granted", () => {
    const list: FormlyFieldConfig = {
      fieldGroup: [],
      fieldArray: () => ({ fieldGroup: [{ key: "column" }] }),
    };
    restrictParameter(list, { editable: [], add: [""], remove: [""] }, predicates);
    const makeRow = list.fieldArray as (field: FormlyFieldConfig) => FormlyFieldConfig;
    expect(makeRow({ ...list, model: predicates }).fieldGroup![0].props?.disabled).toBe(true);
    expect(makeRow({ ...list, model: [undefined] }).fieldGroup![0].props?.disabled).toBeFalsy();
  });

  it("keeps the surviving predicate's grants when reopening after a removal", () => {
    const second = { ...predicates[0], column: "cost" };
    const list: FormlyFieldConfig = {
      fieldArray: () => ({ fieldGroup: [{ key: "column" }, { key: "value" }] }),
    };
    restrictParameter(list, { editable: ["/1/value"], add: [], remove: [""] }, [...predicates, second]);
    const row = (list.fieldArray as (field: FormlyFieldConfig) => FormlyFieldConfig)({
      model: [{ ...second, value: 0 }],
    });
    expect(row.fieldGroup!.map(f => !!f.props?.disabled)).toEqual([true, false]);
    expect(row.fieldGroup!.map(f => f.props?.["parameterLocked"])).toEqual([true, false]);
  });

  it("recognizes an edited optional field while identifying retained list rows", () => {
    const list: FormlyFieldConfig = { fieldArray: () => ({ fieldGroup: [{ key: "value" }] }) };
    restrictParameter(list, { editable: ["/0/value"], add: [], remove: [""] }, [{ column: "price" }]);
    const row = list.fieldArray as (field: FormlyFieldConfig) => FormlyFieldConfig;
    const locked = (column: string) =>
      row({ model: [{ column, value: "7" }] }).fieldGroup![0].props?.["parameterLocked"];
    expect(locked("price")).toBe(false);
    expect(locked("cost")).toBe(true);
  });

  it("matches optional nested lists only with the corresponding action, even across a decimal edit", () => {
    const rules = { editable: ["/0/start"], add: ["/0/keys"], remove: [""] };
    const before = [{ start: 5 }];
    const after = [{ start: 5.5, keys: ["price"] }];
    expect(parameterRowSources(before, after, rules, "")).toEqual([0]);
    expect(parameterRowSources(after, before, rules, "")).toEqual([undefined]);
    expect(parameterRowSources(after, before, { ...rules, remove: ["", "/0/keys"] }, "")).toEqual([0]);
  });

  it("shows the inherited default directly alongside a caller's override without exposing secrets", () => {
    const fixture = TestBed.createComponent(ParameterAccessComponent);
    const props = { parameterLocked: false, parameterDefault: 5, type: "number" };
    fixture.componentInstance.field = { props };
    fixture.detectChanges();
    expect(fixture.nativeElement.querySelector(".unit .inherited-default")?.textContent).toContain("5");
    props.type = "password";
    fixture.detectChanges();
    expect(fixture.nativeElement.querySelector(".inherited-default")).toBeNull();
  });

  it("keeps replacement rows editable after reopen but preserves locks on retained defaults", () => {
    const list: FormlyFieldConfig = {
      fieldArray: () => ({ fieldGroup: [{ key: "column" }, { key: "value" }] }),
    };
    restrictParameter(list, { editable: [], add: [""], remove: [""] }, predicates);
    const makeRow = list.fieldArray as (field: FormlyFieldConfig) => FormlyFieldConfig;
    const model = [{ column: "cost", value: 1 }, ...predicates];
    const added = makeRow({ model });
    expect(added.fieldGroup!.map(f => f.props?.["parameterLocked"])).toEqual([false, false]);
    const original = makeRow({ model, fieldGroup: [added] });
    expect(original.fieldGroup!.map(f => f.props?.["parameterLocked"])).toEqual([true, true]);
  });

  it("preserves the locked value when Formly hides it for an is null comparison", () => {
    TestBed.configureTestingModule({ imports: [FormlyModule.forRoot(), FormlyNgZorroAntdModule] });
    const fixture = TestBed.createComponent(FormlyForm);
    const model = { condition: "<", value: "5" };
    const field: FormlyFieldConfig = {
      fieldGroup: [
        { key: "condition", type: "input" },
        { key: "value", type: "input", expressions: { hide: f => f.model.condition === "is null" } },
      ],
    };
    restrictParameter(field, { editable: ["/condition"], add: [], remove: [] }, model);
    const form = new UntypedFormGroup({});
    fixture.componentRef.setInput("form", form);
    fixture.componentRef.setInput("model", model);
    fixture.componentRef.setInput("fields", [field]);
    fixture.detectChanges();
    expect(form.get("value")?.disabled).toBe(true);
    form.get("condition")!.setValue("is null");
    fixture.detectChanges();
    expect(field.fieldGroup![1].hide).toBe(true);
    expect(model).toEqual({ condition: "is null", value: "5" });
    form.get("condition")!.setValue("<");
    fixture.detectChanges();
    expect(form.get("value")?.value).toBe("5");
  });

  it("names the list action and disables it while the editor is read-only", () => {
    const fixture = TestBed.createComponent(ArrayTypeComponent);
    fixture.componentRef.setInput("field", {
      props: { label: "Predicates", canAdd: true, disabled: true },
      fieldGroup: [],
    });
    fixture.detectChanges();
    const add = fixture.nativeElement.querySelector("button[aria-label='Add item to Predicates']");
    expect(add.disabled).toBe(true);
    fixture.componentRef.setInput("field", { props: { label: "Predicates", canAdd: false }, fieldGroup: [] });
    fixture.detectChanges();
    expect(fixture.nativeElement.querySelector("button")).toBeNull();
  });
});
