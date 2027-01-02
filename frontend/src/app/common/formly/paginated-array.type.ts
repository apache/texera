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

import { Component, OnInit } from "@angular/core";
import { FormGroup } from "@angular/forms";
import { FieldType, FieldTypeConfig, FormlyFieldConfig, FormlyModule } from "@ngx-formly/core";
import { cloneDeep, isEqual } from "lodash-es";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";

// Array entries rendered per page.
const PAGE_SIZE = 20;

/** Edits a large array property one page of rows at a time, holding the whole array on one control. */
@Component({
  template: `
    <hr />
    <div class="paginated-array-header">
      <h4 style="display:inline-block;margin:0;">{{ props.label }}</h4>
      <span style="float:right;color:#888;">{{ totalRows }} entries</span>
    </div>

    <formly-form
      [form]="pageForm"
      [fields]="pageFields"
      [model]="pageModel"
      (modelChange)="onPageModelChange($event)"></formly-form>

    <div
      class="paginated-array-nav"
      style="display:flex;align-items:center;justify-content:space-between;gap:8px;">
      <button
        nz-button
        nzSize="small"
        type="button"
        [disabled]="pageIndex === 0"
        (click)="prevPage()">
        Prev
      </button>
      <span style="color:#888;">{{ rangeStart }}-{{ rangeEnd }} of {{ totalRows }}</span>
      <button
        nz-button
        nzSize="small"
        nzType="primary"
        type="button"
        [disabled]="pageIndex >= pageCount - 1"
        (click)="nextPage()">
        Next
      </button>
    </div>
  `,
  imports: [FormlyModule, NzButtonComponent, NzWaveDirective, ɵNzTransitionPatchDirective],
})
export class PaginatedArrayComponent extends FieldType<FieldTypeConfig> implements OnInit {
  readonly pageSize = PAGE_SIZE;
  pageIndex = 0;
  pageForm = new FormGroup({});
  pageFields: FormlyFieldConfig[] = [];
  pageModel: { items: unknown[] } = { items: [] };

  // Row count of the page currently shown.
  private currentPageLen = 0;

  private get allItems(): unknown[] {
    return Array.isArray(this.formControl.value) ? (this.formControl.value as unknown[]) : [];
  }

  get totalRows(): number {
    return this.allItems.length;
  }

  get pageCount(): number {
    return Math.max(1, Math.ceil(this.totalRows / this.pageSize));
  }

  get pageStart(): number {
    return this.pageIndex * this.pageSize;
  }

  get rangeStart(): number {
    return this.totalRows === 0 ? 0 : this.pageStart + 1;
  }

  get rangeEnd(): number {
    return Math.min(this.totalRows, this.pageStart + this.pageSize);
  }

  ngOnInit(): void {
    this.buildPage();
  }

  // Build a nested form holding the current page's rows.
  private buildPage(): void {
    const slice = cloneDeep(this.allItems.slice(this.pageStart, this.pageStart + this.pageSize));
    this.currentPageLen = slice.length;
    this.pageForm = new FormGroup({});
    this.pageModel = { items: slice };
    this.pageFields = [
      {
        key: "items",
        type: "array",
        fieldArray: this.props["itemFieldArray"] as FormlyFieldConfig | ((f: FormlyFieldConfig) => FormlyFieldConfig),
        props: { label: "" },
      },
    ];
  }

  // Write the edited page back into the full array on this field's control.
  onPageModelChange(model: { items?: unknown[] }): void {
    const slice = model.items ?? [];
    const before = this.allItems.slice(0, this.pageStart);
    const after = this.allItems.slice(this.pageStart + this.currentPageLen);
    const merged = [...before, ...slice, ...after];
    this.currentPageLen = slice.length;
    // Skip the no-op emission fired right after a page is built.
    if (!isEqual(merged, this.allItems)) {
      this.formControl.setValue(merged);
    }
  }

  prevPage(): void {
    if (this.pageIndex > 0) {
      this.pageIndex--;
      this.buildPage();
    }
  }

  nextPage(): void {
    if (this.pageIndex < this.pageCount - 1) {
      this.pageIndex++;
      this.buildPage();
    }
  }
}
