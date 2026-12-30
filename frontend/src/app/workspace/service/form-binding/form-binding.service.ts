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

import { Injectable } from "@angular/core";
import { memoize } from "lodash-es";
import { BehaviorSubject, Observable } from "rxjs";
import { v4 as uuid } from "uuid";
import { CustomJSONSchema7 } from "../../types/custom-json-schema.interface";
import { OperatorPredicate } from "../../types/workflow-common.interface";
import { FormFieldBinding, FormFieldOverride, FormBindingConfig } from "../../../common/type/workflow";
import { OperatorMetadataService } from "../operator-metadata/operator-metadata.service";
import { DynamicSchemaService } from "../dynamic-schema/dynamic-schema.service";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { isMacro } from "../../../common/util/workflow-macro";

/** A binding paired with the operator field that renders it. */
export interface ResolvedField {
  binding: FormFieldBinding;
  /** The operator's current value -- what the form shows and what a run uses. */
  value: unknown;
  /** Label for the operator this input belongs to, for the author's reference. */
  operatorLabel: string;
  schema?: CustomJSONSchema7;
  /**
   * Set when the binding no longer points at a real property, because the operator
   * was deleted on the regular canvas or the raw key was mistyped. Broken inputs are
   * shown to the author with the reason and hidden from everyone else, since filling
   * one in could not do anything.
   */
  brokenReason?: string;
}

/**
 * Reads and writes the Form View definition. The one rule it enforces: a definition never
 * affects a run -- filling an input is the same `setOperatorProperty` edit the canvas makes,
 * and everything else (names, help text, ordering, instruction) is presentation.
 */
@Injectable({ providedIn: "root" })
export class FormBindingService {
  /** Whether the author is choosing which properties the form offers. Sticky (choosing spans
   *  several operators), so it stays on until the author turns it off. */
  private choosingSubject = new BehaviorSubject<boolean>(false);
  public readonly choosing$: Observable<boolean> = this.choosingSubject.asObservable();

  constructor(
    private workflowActionService: WorkflowActionService,
    private operatorMetadataService: OperatorMetadataService,
    private dynamicSchemaService: DynamicSchemaService
  ) {}

  public isChoosing(): boolean {
    return this.choosingSubject.value;
  }

  public setChoosing(choosing: boolean): void {
    if (this.choosingSubject.value !== choosing) {
      this.choosingSubject.next(choosing);
    }
  }

  public getConfig(): FormBindingConfig {
    return this.workflowActionService.getFormBinding();
  }

  /** Apply a partial edit to the definition, announcing it so it gets saved. */
  public updateConfig(patch: Partial<FormBindingConfig>): void {
    this.workflowActionService.setFormBinding({ ...this.getConfig(), ...patch });
  }

  public setFields(fields: FormFieldBinding[]): void {
    this.updateConfig({ fields });
  }

  public updateBinding(id: string, patch: Partial<Omit<FormFieldBinding, "id">>): void {
    this.setFields(this.getConfig().fields.map(p => (p.id === id ? { ...p, ...patch } : p)));
  }

  public removeBinding(id: string): void {
    this.setFields(this.getConfig().fields.filter(p => p.id !== id));
  }

  /** The binding for one operator property, if it is currently exposed on the form. */
  public findBinding(operatorID: string, propertyKey: string): FormFieldBinding | undefined {
    return this.getConfig().fields.find(p => p.operatorID === operatorID && p.propertyKey === propertyKey);
  }

  /** A new binding starts with the schema label and the child's existing value. */
  public addBinding(operatorID: string, propertyKey: string): void {
    if (this.findBinding(operatorID, propertyKey)) return;
    const operator = this.getOperator(operatorID);
    const schema = this.operatorSchemaProperties(operatorID, operator)[propertyKey];
    const value = operator?.operatorProperties?.[propertyKey] ?? schema?.default;
    const structured =
      (value != null && typeof value === "object") || schema?.type === "object" || schema?.type === "array";
    this.setFields([
      ...this.getConfig().fields,
      {
        id: `field-${uuid()}`,
        operatorID,
        propertyKey,
        displayName: (schema?.title as string) || propertyKey,
        ...(structured ? { permissions: { editable: [], add: [], remove: [] } } : {}),
      },
    ]);
  }

  /** Clearing the last override restores inheritance for this field. */
  public setFieldOverride(bindingId: string, path: string, patch: Partial<FormFieldOverride>): void {
    const binding = this.getConfig().fields.find(p => p.id === bindingId);
    if (!binding) return;
    const merged: FormFieldOverride = { ...(binding.overrides?.[path] ?? {}), ...patch };
    if (!merged.displayName?.trim()) delete merged.displayName;
    if (merged.hidden !== true) delete merged.hidden;
    const overrides = { ...(binding.overrides ?? {}) };
    if (Object.keys(merged).length) overrides[path] = merged;
    else delete overrides[path];
    this.updateBinding(bindingId, { overrides: Object.keys(overrides).length ? overrides : undefined });
  }

  public isExposed(operatorID: string, propertyKey: string): boolean {
    return this.findBinding(operatorID, propertyKey) !== undefined;
  }

  /** Add or remove an input from the form, driven by the property editor's tick box. */
  public setExposed(operatorID: string, propertyKey: string, exposed: boolean): void {
    if (exposed) return this.addBinding(operatorID, propertyKey);
    const existing = this.findBinding(operatorID, propertyKey);
    if (existing) this.removeBinding(existing.id);
  }

  /** Move an input to a new position; array order is what the form renders. */
  public reorder(from: number, to: number): void {
    const fields = [...this.getConfig().fields];
    if (from === to || from < 0 || to < 0 || from >= fields.length || to >= fields.length) {
      return;
    }
    fields.splice(to, 0, fields.splice(from, 1)[0]);
    this.setFields(fields);
  }

  /** Omitted IDs mean the final steps. After the first toggle, even an empty selection is explicit. */
  public toggleShownResult(operatorID: string, defaultIds: readonly string[]): void {
    const shown = this.getConfig().shownResultIds ?? [...defaultIds];
    const next = shown.includes(operatorID) ? shown.filter(id => id !== operatorID) : [...shown, operatorID];
    this.updateConfig({ shownResultIds: next });
  }

  public readValue(operatorID: string, propertyKey: string): unknown {
    const operator = this.getOperator(operatorID);
    return operator && this.fieldValue(operator, propertyKey);
  }

  private fieldValue(operator: OperatorPredicate, key: string, schema?: CustomJSONSchema7): unknown {
    if (!isMacro(operator) || Object.hasOwn(operator.operatorProperties, key)) return operator.operatorProperties[key];
    return (schema ?? this.operatorSchemaProperties(operator.operatorID, operator)[key])?.default;
  }

  /**
   * Write a filled-in value back to its operator. This is the same edit as changing
   * the property on the regular canvas, which is why both views agree immediately and
   * why a run started from either one behaves identically.
   */
  public writeValue(binding: FormFieldBinding, value: unknown): void {
    const operator = this.getOperator(binding.operatorID);
    if (!operator) {
      return;
    }
    this.workflowActionService.setOperatorProperty(binding.operatorID, {
      ...operator.operatorProperties,
      [binding.propertyKey]: value,
    });
  }

  /** Bind all fields on a step to the same live schema. A later pass sees any upstream edits. */
  public resolveFields(): ResolvedField[] {
    const step = memoize((id: string) => {
      const operator = this.getOperator(id);
      const operatorLabel = operator ? this.operatorLabel(operator) : id;
      const properties = this.operatorSchemaProperties(id, operator);
      return { operator, operatorLabel, properties };
    });
    return this.getConfig().fields.map(binding => {
      const { operator, operatorLabel, properties } = step(binding.operatorID);
      const key = binding.propertyKey;
      const schema = properties[key];
      if (!operator || !schema) {
        const brokenReason = operator
          ? `"${key}" is not a setting of ${operatorLabel}`
          : "the step it belonged to was removed from the workflow";
        return { binding, operatorLabel, value: undefined, brokenReason };
      }
      return { binding, operatorLabel, schema, value: this.fieldValue(operator, key, schema) };
    });
  }

  public operatorLabel(operator: OperatorPredicate): string {
    if (operator.customDisplayName?.trim()) {
      return operator.customDisplayName.trim();
    }
    try {
      return this.operatorMetadataService.getOperatorSchema(operator.operatorType).additionalMetadata.userFriendlyName;
    } catch {
      return operator.operatorType;
    }
  }

  private getOperator(operatorID: string): OperatorPredicate | undefined {
    const graph = this.workflowActionService.getTexeraGraph();
    return graph.hasOperator(operatorID) ? graph.getOperator(operatorID) : undefined;
  }

  /** Prefer propagated attribute choices. Metadata is available before propagation completes. */
  private operatorSchemaProperties(
    operatorID: string,
    operator = this.getOperator(operatorID)
  ): Record<string, CustomJSONSchema7> {
    if (!operator) return {};
    try {
      const { jsonSchema } = this.dynamicSchemaService.getDynamicSchema(operatorID);
      return (jsonSchema.properties ?? {}) as Record<string, CustomJSONSchema7>;
    } catch {
      // The graph may still be waiting for its first schema.
    }
    try {
      const { jsonSchema } = this.operatorMetadataService.getOperatorSchema(operator.operatorType);
      return (jsonSchema.properties ?? {}) as Record<string, CustomJSONSchema7>;
    } catch {
      return {};
    }
  }
}
