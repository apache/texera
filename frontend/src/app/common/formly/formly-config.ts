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

import { NullTypeComponent } from "./null.type";
import { ArrayTypeComponent } from "./array.type";
import { ParameterAccessComponent, parameterUnitExtension } from "./parameter-access.component";
import { ObjectTypeComponent } from "./object.type";
import { MultiSchemaTypeComponent } from "./multischema.type";
import { FormlyFieldConfig } from "@ngx-formly/core";
import { SearchableSelectTypeComponent } from "./searchable-select.type";
import { AbstractControl } from "@angular/forms";
import { DelimiterTypeComponent } from "./delimiter/delimiter.type";
import { DelimiterMode, delimiterError } from "./delimiter/delimiter-presets";
import { CodeareaCustomTemplateComponent } from "../../workspace/component/codearea-custom-template/codearea-custom-template.component";
import { PresetWrapperComponent } from "./preset-wrapper/preset-wrapper.component";
import { DatasetFileSelectorComponent } from "../../workspace/component/dataset-file-selector/dataset-file-selector.component";
import { CollabWrapperComponent } from "./collab-wrapper/collab-wrapper/collab-wrapper.component";
import { ExposePropertyWrapperComponent } from "./expose-property-wrapper/expose-property-wrapper.component";
import { EditableLabelWrapperComponent } from "./editable-label-wrapper/editable-label-wrapper.component";
import { FormlyRepeatDndComponent } from "./repeat-dnd/repeat-dnd.component";
import { UiUdfParametersComponent } from "../../workspace/component/ui-udf-parameters/ui-udf-parameters.component";
import { ConstrainedValueComponent } from "../../workspace/component/constrained-value/constrained-value.component";
import { DatasetVersionSelectorComponent } from "../../workspace/component/dataset-version-selector/dataset-version-selector.component";
import { ResourceValueSelectorComponent } from "../../workspace/component/resource-value-selector/resource-value-selector.component";
import { HuggingFaceImageUploadComponent } from "../../workspace/component/hugging-face-image-upload/hugging-face-image-upload.component";
import { HuggingFaceComponent } from "../../workspace/component/hugging-face/hugging-face.component";
import { HuggingFaceAudioUploadComponent } from "../../workspace/component/hugging-face-audio-upload/hugging-face-audio-upload.component";
import { LoopVariableInputComponent } from "../../workspace/component/loop-variable-input/loop-variable-input.component";
import { LOOP_VARIABLE_INPUT_TYPE } from "../../workspace/util/loop-variable-field.util";

/**
 * Configuration for using Json Schema with Formly.
 * This config is copy-pasted from official documentation,
 * see https://formly.dev/examples/advanced/json-schema
 */
export const TEXERA_FORMLY_CONFIG = {
  validationMessages: [
    { name: "required", message: "This field is required" },
    { name: "null", message: "should be null" },
    { name: "minLength", message: minlengthValidationMessage },
    { name: "maxLength", message: maxlengthValidationMessage },
    { name: "min", message: minValidationMessage },
    { name: "max", message: maxValidationMessage },
    { name: "multipleOf", message: multipleOfValidationMessage },
    { name: "exclusiveMinimum", message: exclusiveMinimumValidationMessage },
    { name: "exclusiveMaximum", message: exclusiveMaximumValidationMessage },
    { name: "minItems", message: minItemsValidationMessage },
    { name: "maxItems", message: maxItemsValidationMessage },
    { name: "uniqueItems", message: "should NOT have duplicate items" },
    { name: "const", message: constValidationMessage },
  ],
  types: [
    { name: "string", extends: "input", defaultOptions: { defaultValue: "" } },
    {
      name: "number",
      extends: "input",
      defaultOptions: {
        templateOptions: {
          type: "number",
        },
      },
    },
    {
      name: "integer",
      extends: "input",
      defaultOptions: {
        templateOptions: {
          type: "number",
        },
      },
    },
    { name: "boolean", extends: "checkbox" },
    { name: "enum", extends: "select", component: SearchableSelectTypeComponent },
    { name: "null", component: NullTypeComponent, wrappers: ["form-field"] },
    { name: "array", component: ArrayTypeComponent },
    { name: "parameter-list", component: ArrayTypeComponent },
    { name: "object", component: ObjectTypeComponent },
    { name: "multischema", component: MultiSchemaTypeComponent },
    { name: "codearea", component: CodeareaCustomTemplateComponent },
    { name: "inputautocomplete", component: DatasetFileSelectorComponent, wrappers: ["form-field"] },
    { name: LOOP_VARIABLE_INPUT_TYPE, component: LoopVariableInputComponent, wrappers: ["form-field"] },
    { name: "datasetversionselector", component: DatasetVersionSelectorComponent, wrappers: ["form-field"] },
    { name: "huggingface", component: HuggingFaceComponent, wrappers: ["form-field"] },
    { name: "huggingface-audio-upload", component: HuggingFaceAudioUploadComponent, wrappers: ["form-field"] },
    { name: "huggingface-image-upload", component: HuggingFaceImageUploadComponent, wrappers: ["form-field"] },
    { name: "repeat-section-dnd", component: FormlyRepeatDndComponent },
    { name: "ui-udf-parameters", component: UiUdfParametersComponent, wrappers: ["form-field"] },
    { name: "constrainedvalue", component: ConstrainedValueComponent, wrappers: ["form-field"] },
    { name: "resourcevalue", component: ResourceValueSelectorComponent },
    {
      name: "delimiter",
      component: DelimiterTypeComponent,
      wrappers: ["form-field"],
      defaultOptions: {
        // Shown without waiting for a touch: a delimiter loaded from a saved workflow can already be
        // invalid (an old multi-character one), and nobody touches a field they do not know is wrong.
        validation: { show: true },
        validators: {
          delimiter: {
            expression: (control: AbstractControl, field: FormlyFieldConfig) =>
              delimiterError(control.value, delimiterModeOf(field)) === undefined,
            message: delimiterValidationMessage,
          },
        },
      },
    },
  ],
  extensions: [{ name: "parameter-unit", extension: parameterUnitExtension }],
  wrappers: [
    { name: "parameter-unit", component: ParameterAccessComponent },
    { name: "preset-wrapper", component: PresetWrapperComponent },
    { name: "collab-wrapper", component: CollabWrapperComponent },
    { name: "expose-property-wrapper", component: ExposePropertyWrapperComponent },
    { name: "editable-label-wrapper", component: EditableLabelWrapperComponent },
  ],
};

export function minItemsValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should NOT have fewer than ${field.props?.minItems} items`;
}

export function maxItemsValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should NOT have more than ${field.props?.maxItems} items`;
}

export function minlengthValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should NOT be shorter than ${field.props?.minLength} characters`;
}

export function maxlengthValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should NOT be longer than ${field.props?.maxLength} characters`;
}

export function minValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should be >= ${field.props?.min}`;
}

export function maxValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should be <= ${field.props?.max}`;
}

export function multipleOfValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should be multiple of ${field.props?.step}`;
}

export function exclusiveMinimumValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should be > ${field.props?.exclusiveMinimum}`;
}

export function exclusiveMaximumValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should be < ${field.props?.exclusiveMaximum}`;
}

function delimiterModeOf(field: FormlyFieldConfig): DelimiterMode {
  return field.props?.["delimiterMode"] === "regex" ? "regex" : "char";
}

export function delimiterValidationMessage(err: any, field: FormlyFieldConfig) {
  return delimiterError(field.formControl?.value, delimiterModeOf(field)) ?? "";
}

export function constValidationMessage(err: any, field: FormlyFieldConfig) {
  return `should be equal to constant "${field.props?.const}"`;
}
