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

import { CommonModule } from "@angular/common";
import { Component } from "@angular/core";
import { ReactiveFormsModule } from "@angular/forms";
import { FieldType, FieldTypeConfig, FormlyModule } from "@ngx-formly/core";
import { FormlyFieldSelectProps, FormlySelectModule } from "@ngx-formly/core/select";
import { NzSelectModule, NzSelectOptionInterface } from "ng-zorro-antd/select";

interface SearchableSelectProps extends FormlyFieldSelectProps {
  multiple?: boolean;
}

// One formly select option; a group option carries its children in `group`.
interface FormlySelectOption {
  label: string;
  value?: unknown;
  disabled?: boolean;
  group?: FormlySelectOption[];
}

@Component({
  template: `
    <nz-select
      [class.ng-dirty]="showError"
      [nzPlaceHolder]="props.placeholder ?? null"
      [formControl]="formControl"
      [formlyAttributes]="field"
      [nzMode]="props.multiple ? 'multiple' : 'default'"
      [nzOptions]="nzOptionsFor(props.options | formlySelectOptions: field | async)"
      (nzOpenChange)="onOpenChange($event)"
      nzShowSearch
      (ngModelChange)="props.change && props.change(field, $event)">
    </nz-select>
  `,
  imports: [CommonModule, ReactiveFormsModule, FormlyModule, FormlySelectModule, NzSelectModule],
})
export class SearchableSelectTypeComponent extends FieldType<FieldTypeConfig<SearchableSelectProps>> {
  // Whether the dropdown panel is open.
  isOpen = false;

  private lastOptions: FormlySelectOption[] | null = null;
  private optionsVersion = 0;
  private allNzOptions: NzSelectOptionInterface[] = [];
  private memoKey = "";
  private visibleNzOptions: NzSelectOptionInterface[] = [];

  onOpenChange(open: boolean): void {
    this.isOpen = open;
  }

  nzOptionsFor(options: FormlySelectOption[] | null): NzSelectOptionInterface[] {
    // Rebuild the flattened list when the option list changes.
    if (options !== this.lastOptions) {
      this.lastOptions = options;
      this.optionsVersion += 1;
      this.allNzOptions = (options ?? []).flatMap(option =>
        option.group
          ? option.group.map(child => ({
              label: child.label,
              value: child.value,
              disabled: child.disabled ?? false,
              groupLabel: option.label,
            }))
          : [{ label: option.label, value: option.value, disabled: option.disabled ?? false }]
      );
    }
    // Open: the whole list; closed: only the selected option(s). Memoized by open state, list and value.
    const value = this.formControl.value;
    const selectedKey = Array.isArray(value) ? value.join("\u0000") : String(value);
    const key = `${this.isOpen}|${this.optionsVersion}|${selectedKey}`;
    if (key === this.memoKey) {
      return this.visibleNzOptions;
    }
    this.memoKey = key;
    if (this.isOpen) {
      this.visibleNzOptions = this.allNzOptions;
    } else {
      const selected = new Set(Array.isArray(value) ? value : value == null ? [] : [value]);
      this.visibleNzOptions = this.allNzOptions.filter(option => selected.has(option.value));
    }
    return this.visibleNzOptions;
  }
}
