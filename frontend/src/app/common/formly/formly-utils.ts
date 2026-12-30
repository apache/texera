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

import { FormlyFieldConfig } from "@ngx-formly/core";
import { restrictParameter } from "./parameter-access.component";
import { isDefined } from "../util/predicate";

import { Observable, EMPTY, merge, timer } from "rxjs";
import { FORM_DEBOUNCE_TIME_MS } from "../../workspace/service/execute-workflow/execute-workflow.service";
import { debounce, distinctUntilChanged, filter, share, tap } from "rxjs/operators";
import {
  CustomJSONSchema7,
  HideType,
  PropertyContext,
  ValueRuleSet,
} from "../../workspace/types/custom-json-schema.interface";
import { PortSchema } from "../../workspace/types/workflow-compiling.interface";
import { AbstractControl } from "@angular/forms";
import { propertyModel, ConditionalRequiredRule } from "../../workspace/util/custom-formly-type";
import { applyHuggingFaceFieldBindings } from "../../workspace/util/hugging-face-field-bindings";

export function getFieldByName(fieldName: string, fields: FormlyFieldConfig[]): FormlyFieldConfig | undefined {
  return fields.filter((field, _, __) => field.key === fieldName)[0];
}

export function setHideExpression(toggleHidden: string[], fields: FormlyFieldConfig[], hiddenBy: string): void {
  const context = getFieldByName(hiddenBy, fields)?.props?.["propertyContext"] as PropertyContext | undefined;
  toggleHidden.forEach(hiddenFieldName => {
    const fieldToBeHidden = getFieldByName(context?.bindings[hiddenFieldName] ?? hiddenFieldName, fields);
    if (isDefined(fieldToBeHidden)) {
      fieldToBeHidden.expressions = {
        ...fieldToBeHidden.expressions,
        hide: context
          ? (field: FormlyFieldConfig) => !propertyModel(field)?.[context.propertyKey]
          : "!field.parent.model." + hiddenBy,
      };
    }
  });
}

export function setFieldDependencies(
  schema: CustomJSONSchema7,
  fields: FormlyFieldConfig[],
  attributes?: Readonly<Record<string, PortSchema | undefined>>
): void {
  Object.entries(schema.properties ?? {}).forEach(([key, property]) => {
    if (typeof property === "boolean") return;
    if (property.toggleHidden) setHideExpression(property.toggleHidden, fields, key);
    if (property.dependOn) setChildTypeDependency(attributes, property.dependOn, fields, key);
  });
}

/** Apply the same schema-driven behaviour in the property panel and Form View. */
export function setFieldBehavior(
  field: FormlyFieldConfig,
  schema: CustomJSONSchema7,
  required?: ConditionalRequiredRule
): void {
  const context = field.props?.["propertyContext"] as PropertyContext | undefined;
  if (context?.operatorType === "HuggingFace") applyHuggingFaceFieldBindings(field);
  if (schema.hideExpectedValue !== undefined && schema.hideTarget && schema.hideType) {
    field.expressions = {
      ...field.expressions,
      hide: createShouldHideFieldFunc(schema.hideTarget, schema.hideType, schema.hideExpectedValue, schema.hideOnNull),
    };
  }
  if (context?.hiddenBy)
    field.expressions = { ...field.expressions, hide: f => !propertyModel(f)?.[context.hiddenBy!] };
  if (schema.valueRules) setValueRules(field, schema.valueRules);
  const permissions = field.props?.["parameterPermissions"];
  if (permissions) restrictParameter(field, permissions, schema.default);
  else if (context && !field.fieldGroup && !field.fieldArray)
    field.props = { ...field.props, parameterLocked: false, parameterDefault: schema.default };
  const rule = context?.required ?? required;
  if (rule)
    field.expressions = {
      ...field.expressions,
      "props.required": f => (propertyModel(f)?.[rule.sibling] === rule.value) === rule.requiredOnMatch,
    };
}

type ValueRule = ValueRuleSet["allOf"][number]["then"];

/**
 * The one branch of `valueRules` that the row's current contents select, or undefined where
 * none does. A branch names its sibling fields and the values of theirs it applies to, so the
 * row model is what decides; `field.parent.model` is that row for an array item and the
 * operator itself for a top-level field.
 */
export function matchingValueRule(rules: ValueRuleSet | undefined, rowModel: any): ValueRule | undefined {
  if (!isDefined(rules) || !isDefined(rowModel)) {
    return undefined;
  }
  return rules.allOf.find(branch =>
    Object.entries(branch.if).every(([sibling, condition]) => (condition.valEnum ?? []).includes(rowModel[sibling]))
  )?.then;
}

/**
 * Validator holding a field to whichever branch of `valueRules` currently applies.
 *
 * An empty value passes: whether emptiness is allowed is `required`'s business, and a field
 * that answers twice would report the wrong thing once. The numeric branches accept what
 * JavaScript reads as a number, which is slightly narrower than the Python converters on the
 * other end (they take `1_000` and `inf`); erring narrow here would be wrong for a field whose
 * accepted set is open, but these two are bounded and the values it turns away are ones no one
 * types into a hyperparameter.
 */
export function createValueRulesValidator(rules: ValueRuleSet) {
  return (control: AbstractControl, field: FormlyFieldConfig): boolean => {
    const rule = matchingValueRule(rules, propertyModel(field));
    if (!isDefined(rule)) {
      return true;
    }
    const value = control.value;
    if (value === null || value === undefined || value === "") {
      return true;
    }
    const text = String(value).trim();
    if (isDefined(rule.enum)) {
      return rule.enum.includes(text);
    }
    if (isDefined(rule.pattern)) {
      // anchored the way the declaration writes it, so the same expression judges the value
      // here, in the operator's own tests and in the generated Python
      return new RegExp(rule.pattern).test(String(value));
    }
    if (rule.type === "integer" && !/^[-+]?\d+$/.test(text)) {
      return false;
    }
    if (rule.type === "number" && !(text.length > 0 && Number.isFinite(Number(text)))) {
      return false;
    }
    if (isDefined(rule.type)) {
      // the estimator's own bound, which it would otherwise raise on after the run started
      const value = Number(text);
      if (isDefined(rule.minimum) && value < rule.minimum) {
        return false;
      }
      if (isDefined(rule.exclusiveMinimum) && value <= rule.exclusiveMinimum) {
        return false;
      }
    }
    return true;
  };
}

/** Says what the field will take, naming the branch rather than the rule that rejected it. */
export function valueRulesValidationMessage(_err: unknown, field: FormlyFieldConfig): string {
  const rule = matchingValueRule(field?.props?.valueRules, propertyModel(field));
  if (isDefined(rule?.enum)) {
    return `must be one of ${rule.enum.join(", ")}`;
  }
  if (isDefined(rule?.pattern)) {
    // a pattern covers shapes no short phrase names, so point at a value that works instead
    const example = rule.examples?.[0];
    return isDefined(example)
      ? `is not a value this parameter takes, such as ${example}`
      : "is not a value this parameter takes";
  }
  const kind = rule?.type === "integer" ? "a whole number" : "a number";
  if (isDefined(rule?.minimum)) {
    return `must be ${kind} of at least ${rule.minimum}`;
  }
  if (isDefined(rule?.exclusiveMinimum)) {
    return `must be ${kind} greater than ${rule.exclusiveMinimum}`;
  }
  return `must be ${kind}`;
}

/**
 * Gives a field whose accepted values follow a sibling's both the control they call for and the
 * validator holding it to them.
 *
 * Angular re-runs a validator only when the control carrying it changes, so the field has to be
 * re-judged when the sibling deciding its rule changes. The hook reads formly's own event rather
 * than the sibling control's because formly writes the row model before emitting, and the row
 * model is what picks the branch.
 */
export function setValueRules(field: FormlyFieldConfig, rules: ValueRuleSet): void {
  const context = field.props?.["propertyContext"] as PropertyContext | undefined;
  const siblings = new Set(
    rules.allOf.flatMap(branch => Object.keys(branch.if)).map(key => context?.bindings[key] ?? key)
  );
  field.type = "constrainedvalue";
  // written into the existing object rather than over it: `props` and `templateOptions` are two
  // names for one object, and replacing it leaves them pointing at different ones
  field.props = field.props ?? {};
  (field.props as Record<string, unknown>).valueRules = rules;
  field.validators = {
    ...field.validators,
    valueRules: {
      expression: createValueRulesValidator(rules),
      message: valueRulesValidationMessage,
    },
  };
  field.hooks = {
    ...field.hooks,
    // returned rather than subscribed, so that formly ends it with the field
    onInit: valueField =>
      valueField.options?.fieldChanges?.pipe(
        filter(
          change =>
            change.type === "valueChanges" &&
            change.field.parent === valueField.parent &&
            siblings.has(String(change.field.key))
        ),
        tap(() => valueField.formControl?.updateValueAndValidity())
      ),
  };
}

/* Factory function to make functions that hide expressions for a particular field */
export function createShouldHideFieldFunc(
  hideTarget: string,
  hideType: HideType,
  hideExpectedValue: string,
  hideOnNull: boolean | undefined
) {
  let shared_regex: RegExp | null = null;

  const hideFunc = (field?: FormlyFieldConfig | undefined) => {
    const model = propertyModel(field);
    if (model === null || model === undefined) {
      console.debug("Formly main model not detected. Hiding will fail.");
      return false;
    }

    let targetFieldValue: any = model[hideTarget];
    if (targetFieldValue === null || targetFieldValue === undefined) {
      // console.debug("Formly model does not contain hide target. Formly does not know what to hide.");
      return hideOnNull === true;
    }

    switch (hideType) {
      case "regex":
        if (shared_regex === null) shared_regex = new RegExp(`^(${hideExpectedValue})$`);
        return shared_regex.test(targetFieldValue);
      case "equals":
        return targetFieldValue.toString() === hideExpectedValue;
    }
  };

  return hideFunc;
}

export function setChildTypeDependency(
  attributes: Readonly<Record<string, PortSchema | undefined>> | undefined,
  parentName: string,
  fields: FormlyFieldConfig[],
  childName: string
): void {
  const timestampFieldNames = Object.values(attributes || {})
    .flat()
    .filter(attribute => {
      return attribute?.attributeType === "timestamp";
    })
    .map(attribute => attribute?.attributeName);

  if (timestampFieldNames) {
    const childField = getFieldByName(childName, fields);
    if (isDefined(childField)) {
      childField.expressions = {
        ...childField.expressions,
        // 'type': 'string',
        // 'templateOptions.type': JSON.stringify(timestampFieldNames) + '.includes(model.' + parentName + ')? \'string\' : \'number\'',

        "templateOptions.description": childField.props?.["propertyContext"]
          ? (field: FormlyFieldConfig) =>
              timestampFieldNames.includes(propertyModel(field)?.[parentName])
                ? "Input a datetime string"
                : "Input a positive number"
          : JSON.stringify(timestampFieldNames) +
            ".includes(model." +
            parentName +
            ")? 'Input a datetime string' : 'Input a positive number'",
      };
    }
  }
}

/**
 * Handles the form change event stream observable,
 *  which corresponds to every event the json schema form library emits.
 *
 * Applies rules that transform the event stream to trigger reasonably and less frequently,
 *  such as debounce time and distinct condition.
 *
 * Then modifies the operator property to use the new form data.
 */
export function createOutputFormChangeEventStream(
  formChangeEvent: Observable<Record<string, unknown>>,
  modelCheck: (formData: Record<string, unknown>) => boolean,
  flush: Observable<unknown> = EMPTY
): Observable<Record<string, unknown>> {
  return (
    formChangeEvent
      // set a debounce time to avoid events triggering too often
      //  and to circumvent a bug of the library - each action triggers event twice
      .pipe(
        debounce(() => merge(timer(FORM_DEBOUNCE_TIME_MS), flush)),
        // .do(evt => console.log(evt))
        // don't emit the event until the data is changed
        distinctUntilChanged(),
        // .do(evt => console.log(evt))
        // don't emit the event if form data is same with current actual data
        // also check for other unlikely circumstances (see below)
        filter(formData => modelCheck(formData)),
        // share() because the original observable is a hot observable
        share()
      )
  );
}
