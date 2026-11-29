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
import { isEqual } from "lodash-es";
import { Subject } from "rxjs";
import { debounceTime } from "rxjs/operators";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import {
  UiUdfParametersEditError,
  UiUdfParametersParseError,
  UiUdfParametersParserService,
} from "./ui-udf-parameters-parser.service";
import type { UiUdfLanguage, UiUdfParameter } from "./ui-udf-parameter";
import { isDefined } from "../../../common/util/predicate";
import { getUiUdfLanguage } from "../workflow-graph/model/workflow-graph";
import type { Text as YText } from "yjs";
import type { YType } from "../../types/shared-editing.interface";
import type { AttributeType } from "../../types/workflow-compiling.interface";

type SharedOperatorProperties = Readonly<{ code?: string; [key: string]: unknown }>;

/**
 * Waits briefly after shared-code edits so typing does not parse the full UDF body on every keystroke.
 */
const UI_PARAMETER_SYNC_DEBOUNCE_TIME_MS = 200;

/** Keeps UDF UI parameters in sync with the shared code and workflow graph. */
@Injectable({ providedIn: "root" })
export class UiUdfParametersSyncService {
  private readonly uiParametersChangedSubject = new Subject<{ operatorId: string; parameters: UiUdfParameter[] }>();
  private readonly uiParametersParseErrorSubject = new Subject<{ operatorId: string; message?: string }>();

  /** Emits when parsed UI parameter structure changes; consumers should write the parameters back to operatorProperties. */
  readonly uiParametersChanged$ = this.uiParametersChangedSubject.asObservable();

  /** Emits parser errors; an event without message clears the current parse error for that operator. */
  readonly uiParametersParseError$ = this.uiParametersParseErrorSubject.asObservable();

  constructor(
    private workflowActionService: WorkflowActionService,
    private uiUdfParametersParserService: UiUdfParametersParserService
  ) {}

  /**
   * Observes a shared YText code buffer and syncs the initial and debounced future contents.
   * Each call attaches an independent observer; call the returned cleanup function to detach it.
   */
  attachToYCode(operatorId: string, yCode: YText): () => void {
    const codeChanges = new Subject<string>();
    const subscription = codeChanges
      .pipe(debounceTime(UI_PARAMETER_SYNC_DEBOUNCE_TIME_MS))
      .subscribe(latestCode => this.syncStructureFromCode(operatorId, latestCode));
    const handler = () => codeChanges.next(yCode.toString());

    yCode.observe(handler);
    this.syncStructureFromCode(operatorId, yCode.toString());

    return () => {
      yCode.unobserve(handler);
      subscription.unsubscribe();
      codeChanges.complete();
    };
  }

  /**
   * Parses UDF code and emits merged parameter rows when the shape changes.
   * If codeFromEditor is omitted, reads from Yjs; does nothing if the operator or code is unavailable.
   */
  syncStructureFromCode(operatorId: string, codeFromEditor?: string): void {
    const operator = this.workflowActionService.getTexeraGraph().getOperator(operatorId);

    const language = getUiUdfLanguage(operator);
    if (!language) return;

    const code = codeFromEditor ?? this.getSharedCode(operatorId);
    if (!isDefined(code)) return;

    const existingParameters = (operator.operatorProperties?.uiParameters ?? []) as UiUdfParameter[];
    let mergedParameters: UiUdfParameter[];

    try {
      mergedParameters = this.buildParsedShapeWithPreservedValues(code, existingParameters, language);
    } catch (error) {
      if (error instanceof UiUdfParametersParseError) {
        this.uiParametersParseErrorSubject.next({ operatorId, message: error.message });
        return;
      }
      throw error;
    }

    this.clearParseError(operatorId);

    if (isEqual(normaliseForComparison(existingParameters), normaliseForComparison(mergedParameters))) return;

    this.uiParametersChangedSubject.next({ operatorId, parameters: mergedParameters });
  }

  private buildParsedShapeWithPreservedValues(
    code: string,
    existingParameters: UiUdfParameter[],
    language: UiUdfLanguage
  ): UiUdfParameter[] {
    const parsedParameters = this.uiUdfParametersParserService.parse(code, language);
    // A value carries over only while the row names the same kind of resource: a model path
    // left in a row that now names a dataset would resolve to the wrong thing, a version left
    // in a row that now names a file inside one would answer it with a directory, and a
    // literal value left in a row that now names a dataset would sit in its browser as a path
    // that is not one. Choices are deliberately NOT part of this key: adding an option to an
    // existing list would then clear the value every saved workflow had already chosen.
    const rowKey = (parameter: UiUdfParameter) => `${parameter.attribute.attributeName}:${parameter.inputType ?? ""}`;
    const existingValues = new Map(existingParameters.map(parameter => [rowKey(parameter), parameter.value] as const));

    return parsedParameters.map(parameter => {
      const carried = existingValues.get(rowKey(parameter)) ?? "";
      // A carried value the row no longer offers would sit in the dropdown as a value the
      // user cannot pick again, so it is dropped -- but only when the row actually declares
      // a set, so a row whose choices became unreadable mid-edit keeps what was filled in.
      const keepsCarried = !parameter.choices || parameter.choices.includes(carried);
      return { ...parameter, value: keepsCarried ? carried : "" };
    });
  }

  /**
   * Inserts a declaration into the operator's shared code and immediately re-syncs the rows.
   * Python declarations go in open(); R declarations precede the script's final function; Java declarations become instance fields.
   * Throws UiUdfParametersEditError or UiUdfParametersParseError when the code cannot be edited.
   */
  addParameter(operatorId: string, attributeName: string, attributeType: AttributeType): void {
    const operator = this.workflowActionService.getTexeraGraph().getOperator(operatorId);
    const language = getUiUdfLanguage(operator);
    if (!language) throw new UiUdfParametersEditError("This operator does not support UI parameters.");
    const yCode = this.getSharedYCode(operatorId);
    if (!yCode) throw new UiUdfParametersEditError("UDF code is not available for this operator.");

    const edit = this.uiUdfParametersParserService.computeParameterInsertion(
      yCode.toString(),
      attributeName,
      attributeType,
      language
    );
    yCode.insert(edit.offset, edit.text);
    this.syncStructureFromCode(operatorId);
  }

  private getSharedCode(operatorId: string): string | undefined {
    return this.getSharedYCode(operatorId)?.toString();
  }

  private getSharedYCode(operatorId: string): YText | undefined {
    try {
      const sharedOperatorType = this.workflowActionService.getTexeraGraph().getSharedOperatorType(operatorId);

      const operatorProperties = sharedOperatorType.get("operatorProperties") as YType<SharedOperatorProperties>;
      return operatorProperties.get("code") as unknown as YText;
    } catch (error) {
      console.warn("Unable to read UDF code from shared operator properties.", error);
      return undefined;
    }
  }

  private clearParseError(operatorId: string): void {
    this.uiParametersParseErrorSubject.next({ operatorId });
  }
}

/**
 * The shape to compare a stored row against a freshly parsed one. The backend writes an absent
 * choices list as `[]` and an empty inputType as `""`, while the parser omits both keys; without
 * this the shapes never match and every open of the code editor would write the workflow again.
 */
function normaliseForComparison(parameters: UiUdfParameter[]): unknown[] {
  return parameters.map(parameter => ({
    attribute: parameter.attribute,
    value: parameter.value,
    inputType: parameter.inputType ?? "",
    choices: parameter.choices ?? [],
  }));
}
