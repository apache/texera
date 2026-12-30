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
import { Component } from "@angular/core";
import { FieldWrapper, FormlyFieldConfig } from "@ngx-formly/core";
import { LockOutline, UnlockOutline } from "@ant-design/icons-angular/icons";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzIconDirective, provideNzIconsPatch } from "ng-zorro-antd/icon";
import { cloneDeep } from "lodash-es";
import type { FormFieldBinding, ParameterPermissions } from "../type/workflow";
import { allPermissions, parameterPath as pointer, parameterRowSources } from "../util/parameter-permissions";

interface PermissionEditor {
  read: () => FormFieldBinding | undefined;
  write: (permissions: ParameterPermissions) => void;
}

/** Find the exposed property above a unit, including through lazy Formly array rows. */
function editorRoot(field: FormlyFieldConfig): FormlyFieldConfig | undefined {
  for (let current: FormlyFieldConfig | undefined = field; current; current = current.parent) {
    if (current.props?.["parameterEditor"]) return current;
  }
  return undefined;
}

// Run after Formly has resolved the widget, so native labels, validators and custom controls survive.
export const parameterUnitExtension = {
  prePopulate(field: FormlyFieldConfig): void {
    // Nested multi-selects are only available once Formly has built their parent.
    if (field.type === "enum" && editorRoot(field)) expandParameterList(field);
  },
  onPopulate(field: FormlyFieldConfig): void {
    if (field.key === undefined || (field.fieldGroup && !field.fieldArray)) return;
    if (!editorRoot(field) && field.props?.["parameterLocked"] === undefined) return;
    if (!field.wrappers?.includes("parameter-unit")) {
      const wrappers = field.wrappers ?? [];
      field.wrappers = field.fieldArray ? [...wrappers, "parameter-unit"] : ["parameter-unit", ...wrappers];
    }
  },
};

/** Formly folds unique enum arrays into one multi-select. Each choice needs its own lock. */
export function expandParameterList(field: FormlyFieldConfig): void {
  if (field.type === "enum" && field.props?.["multiple"] && !field.fieldArray) {
    field.type = "array";
    field.fieldArray = { type: "enum", props: { options: field.props.options, label: field.props.label } };
  }
}

@Component({
  selector: "texera-parameter-access",
  imports: [NzButtonComponent, NzIconDirective],
  providers: [provideNzIconsPatch([LockOutline, UnlockOutline])],
  templateUrl: "./parameter-access.component.html",
  styleUrls: ["./parameter-access.component.scss"],
})
export class ParameterAccessComponent extends FieldWrapper {
  readonly actions = ["add", "remove"] as const;
  get editor(): PermissionEditor | undefined {
    return editorRoot(this.field)?.props?.["parameterEditor"];
  }

  get binding(): FormFieldBinding | undefined {
    return this.editor?.read();
  }

  /** Read the live row keys: Formly renumbers surviving fields on remove. */
  private get keys(): string[] {
    const keys: string[] = [];
    for (let f: FormlyFieldConfig | undefined = this.field; f && !f.props?.["parameterEditor"]; f = f.parent) {
      if (f.key !== undefined) keys.unshift(String(f.key));
    }
    return keys;
  }

  get path(): string {
    return this.keys.reduce(pointer, "");
  }

  get editable(): boolean {
    return this.binding ? this.allowed("editable") : this.props["parameterLocked"] === false;
  }

  get list(): boolean {
    return !!this.field.fieldArray;
  }

  inherited(action: keyof ParameterPermissions): boolean {
    if (action === "editable") return this.props["parameterLocked"] === true;
    return this.props[action === "add" ? "canAdd" : "canRemove"] === false;
  }

  allowed(action: keyof ParameterPermissions): boolean {
    return !this.inherited(action) && (this.binding?.permissions?.[action].includes(this.path) ?? true);
  }

  get label(): string {
    const root = editorRoot(this.field);
    const rows = this.keys.filter(key => /^\d+$/.test(key)).map(key => "item " + (Number(key) + 1));
    const group = root?.props?.label || root?.props?.["authorName"] || root?.key;
    const name = this.props.label || this.field.key || "value";
    return ["Parent can edit", rows.length && group !== name ? group : undefined, ...rows, name]
      .filter(Boolean)
      .join(" ");
  }

  toggle(action: keyof ParameterPermissions): void {
    const binding = this.binding;
    if (!binding || this.inherited(action)) return;
    const root = editorRoot(this.field)!;
    const current = binding.permissions ?? allPermissions(root.formControl?.getRawValue() ?? root.defaultValue);
    const paths = new Set(current[action]);
    if (!paths.delete(this.path)) paths.add(this.path);
    this.editor!.write({ ...current, [action]: Array.from(paths) });
  }
}

/** Reuse the operator's native widgets and schema validators for permitted fields. */
export function restrictParameter(
  field: FormlyFieldConfig,
  rules: ParameterPermissions,
  value: unknown,
  path = "",
  added = false
): void {
  // A hidden field still belongs to the child's rule (e.g. Filter's value for "is null").
  field.resetOnHide = false;
  expandParameterList(field);
  if (field.fieldArray) {
    const template = field.fieldArray;
    const canAdd = added || rules.add.includes(path);
    const defaults = Array.isArray(value) ? value : [];
    let sources: (number | undefined)[] = [];
    field.type = "parameter-list";
    field.props = { ...field.props, canAdd, canRemove: added || rules.remove.includes(path) };
    field.fieldArray = parent => {
      const row = typeof template === "function" ? template(parent) : cloneDeep(template);
      const index = parent.fieldGroup?.length ?? 0;
      const rows = Array.isArray(parent.model) ? parent.model : defaults;
      // Formly builds rows in order, keeps the existing fields on removal, and
      // inserts an undefined entry before building the controls for a new row.
      if (index === 0) sources = parameterRowSources(defaults, rows, rules, path);
      const original = rows[index] === undefined ? undefined : sources[index];
      restrictParameter(
        row,
        rules,
        original === undefined ? undefined : defaults[original],
        pointer(path, String(original)),
        added || (canAdd && original === undefined)
      );
      return row;
    };
  } else if (field.fieldGroup) {
    for (const child of field.fieldGroup) {
      if (child.key === undefined) restrictParameter(child, rules, value, path, added);
      else {
        const key = String(child.key);
        restrictParameter(
          child,
          rules,
          (value as Record<string, unknown> | undefined)?.[key],
          pointer(path, key),
          added
        );
      }
    }
  } else {
    const parameterLocked = !added && !rules.editable.includes(path);
    field.props = { ...field.props, parameterLocked, parameterDefault: value };
    if (parameterLocked) {
      field.props = { ...field.props, disabled: true, readonly: true };
      field.expressions = { ...field.expressions, "props.disabled": () => true };
    }
  }
}
