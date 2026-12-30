/**
 * Copyright 2018 Google Inc. All Rights Reserved.
 * Use of this source code is governed by an MIT-style license that
 * can be found in the LICENSE file at http://angular.io/license
 *
 * This file is derived from Angular examples.
 * Source: https://angular.io
 */

import { Component } from "@angular/core";
import { FieldArrayType, FormlyModule } from "@ngx-formly/core";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective, provideNzIconsPatch } from "ng-zorro-antd/icon";
import { DeleteOutline, PlusOutline } from "@ant-design/icons-angular/icons";

@Component({
  providers: [provideNzIconsPatch([DeleteOutline, PlusOutline])],
  template: `
    @if (field.type !== "parameter-list") {
      <hr />
    }
    @if (field.type === "parameter-list" && !props["parameterEditor"]) {
      <h4>{{ props.label }}</h4>
    }
    @for (row of field.fieldGroup; track row; let i = $index) {
      <div
        class="array-row"
        [class.parameter-row]="field.type === 'parameter-list'">
        <formly-field
          [field]="row"
          class="dynamic-fields"></formly-field>
        @if (props["canRemove"] !== false) {
          <button
            nz-button
            class="remove"
            [attr.aria-label]="'Remove item ' + (i + 1) + ' from ' + (props.label || 'list')"
            [disabled]="props.disabled"
            [nzSize]="'small'"
            [nzShape]="'circle'"
            nzDanger
            type="button"
            (click)="formState?.beforeListChange?.(field); remove(i)">
            <span
              nz-icon
              nzType="delete"></span>
          </button>
        }
      </div>
      <hr />
    }
    @if (field.type !== "parameter-list") {
      <h4 style="display:inline-block;">{{ props.label }}</h4>
    }
    @if (props["canAdd"] !== false) {
      <button
        nz-button
        class="add"
        [attr.aria-label]="'Add item to ' + (props.label || 'list')"
        [disabled]="props.disabled"
        [nzSize]="'small'"
        [nzType]="'primary'"
        [nzShape]="'circle'"
        type="button"
        (click)="formState?.beforeListChange?.(field); add()"
        style="display:inline-block;vertical-align: baseline;float: right;">
        <span
          nz-icon
          nzType="plus"></span>
      </button>
    }
  `,
  styles: [
    `
      .array-row {
        display: flex;
        align-items: center;
      }
      .dynamic-fields {
        flex: 1;
        min-width: 0;
      }
      .parameter-row {
        gap: 8px;
      }
    `,
  ],
  imports: [
    FormlyModule,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    NzWaveDirective,
    ɵNzTransitionPatchDirective,
    NzIconDirective,
  ],
})
export class ArrayTypeComponent extends FieldArrayType {}
