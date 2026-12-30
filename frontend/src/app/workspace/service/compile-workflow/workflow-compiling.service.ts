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

import { HttpClient } from "@angular/common/http";
import { Injectable } from "@angular/core";
import { JSONSchema7Definition } from "json-schema";
import { defer, EMPTY, merge, Observable, of, ReplaySubject } from "rxjs";
import { CustomJSONSchema7 } from "src/app/workspace/types/custom-json-schema.interface";
import { AppSettings } from "../../../common/app-setting";
import { areOperatorSchemasEqual, OperatorSchema } from "../../types/operator-schema.interface";
import { ExecuteWorkflowService } from "../execute-workflow/execute-workflow.service";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { catchError, debounceTime, map, switchMap, filter } from "rxjs/operators";
import { DynamicSchemaService } from "../dynamic-schema/dynamic-schema.service";
import {
  AttributeType,
  CompilationState,
  CompilationStateInfo,
  OperatorPortSchemaMap,
  PortSchema,
  WorkflowCompilationResponse,
} from "../../types/workflow-compiling.interface";
import { WorkflowFatalError } from "../../types/workflow-websocket.interface";
import { LogicalPlan } from "../../types/execute-workflow.interface";
import { ValidationWorkflowService } from "../validation/validation-workflow.service";
import { WorkflowGraphReadonly } from "../workflow-graph/model/workflow-graph";
import { serializePortIdentity } from "../../../common/util/port-identity-serde";
import { addCompilationError, areAllPortSchemasEqual } from "../../../common/util/workflow-compilation-utils";
import { parseLogicalOperatorPortID } from "../../../common/util/logical-operator-port-serde";
import { isMacro, compiledInputLinks, macroSchema, schemaReference } from "../../../common/util/workflow-macro";
import { portOrdinal } from "@texera/workflow-macros";

import { MacroDraftRequest, MacroNavigationService } from "../macro/macro-navigation.service";
import { LogicalPort, OperatorLink, OperatorPredicate } from "../../types/workflow-common.interface";
import { MacroExpansionService } from "../macro/macro-expansion.service";
import { WorkflowContent } from "../../../common/type/workflow";
import { OperatorMetadataService } from "../operator-metadata/operator-metadata.service";

// endpoint for workflow compile
export const WORKFLOW_COMPILATION_ENDPOINT = "compile";

export const WORKFLOW_COMPILATION_DEBOUNCE_TIME_MS = 500;

/**
 * Workflow Compiling Service provides mainly 3 functionalities:
 * 1. autocomplete attribute property of operators (previously done by the SchemaPropagationService)
 * 2. receive static errors (previously done by sending EditingTimeCompilationRequest and saving in the ExecutionStateInfo)
 * 3. manage PhysicalPlan (TODO: send the physical plan to the standalone WorkflowExecutingService once we have it)
 *
 * When user creates and connects operators in workflow, the WorkflowCompilingService's api will be triggered, which,
 * propagate the schemas, compiles the user's workflow to get the physical plan and static errors(if any).
 *
 * Specifically for schema autocomplete, by contract, property name `attribute` and `attributes` indicate the field is a column of the operator's input,
 *  and schema propagation can provide autocomplete for the column names.
 */
@Injectable({
  providedIn: "root",
})
export class WorkflowCompilingService {
  private currentCompilationStateInfo: CompilationStateInfo = {
    state: CompilationState.Uninitialized,
  };
  private macroInputs?: {
    doc: object;
    inputLinks: (id: string) => OperatorLink[];
    schemas: Record<string, OperatorPortSchemaMap>;
    bound: Map<string, OperatorPredicate["operatorProperties"]>;
  };
  private compilationStateInfoChangedStream = new ReplaySubject<CompilationState>(1);
  private macroSchemas = new Map<string, OperatorSchema>();

  constructor(
    private httpClient: HttpClient,
    private workflowActionService: WorkflowActionService,
    private dynamicSchemaService: DynamicSchemaService,
    private validationWorkflowService: ValidationWorkflowService,
    private macros: MacroNavigationService,
    private expansion: MacroExpansionService,
    private metadata: OperatorMetadataService
  ) {
    // Subscribe to compilation state changes to apply schema propagation
    this.compilationStateInfoChangedStream.subscribe(() => {
      this.applySchemaPropagationResult();
    });

    // invoke the compilation service when there are any changes on workflow topology and properties. This includes:
    // - operator add, delete, property changed, disabled
    // - link add, delete
    merge(
      this.workflowActionService.getTexeraGraph().getLinkAddStream(),
      this.workflowActionService.getTexeraGraph().getLinkDeleteStream(),
      this.workflowActionService.getTexeraGraph().getOperatorAddStream(),
      this.workflowActionService.getTexeraGraph().getOperatorDeleteStream(),
      this.workflowActionService.getTexeraGraph().getOperatorPropertyChangeStream(),
      this.workflowActionService.getTexeraGraph().getDisabledOperatorsChangedStream(),
      this.workflowActionService.macroChanged$ ?? EMPTY,
      this.macros.changed$
    )
      .pipe(debounceTime(WORKFLOW_COMPILATION_DEBOUNCE_TIME_MS))
      .pipe(
        switchMap(() =>
          defer(() => {
            const content = this.workflowActionService.getWorkflowContent();
            const doc = this.workflowActionService.editorDocument;
            const draft = this.macros.compilationDraft();
            const overrides = this.macros.parentOverrides();
            const logicalPlan =
              draft ??
              (content.macroInterface
                ? { operators: [], links: [], macroContent: content, opsToViewResult: [], opsToReuseResult: [] }
                : ExecuteWorkflowService.getLogicalPlanRequest(
                    this.validationWorkflowService.getValidTexeraGraph(),
                    undefined,
                    this.workflowActionService.getMacroDependencies?.() ?? []
                  ));
            return this.compile(logicalPlan).pipe(
              filter(() => this.workflowActionService.editorDocument === doc),
              map(response => {
                if (response.macroExpansion && !draft) this.expansion.remember(content, response.macroExpansion);
                const context =
                  (draft || content.macroInterface) && response.macroExpansion
                    ? this.macros.compilationContext(response.macroExpansion, content, overrides)
                    : undefined;
                this.macroInputs = context
                  ? {
                      doc,
                      inputLinks: context.inputLinks,
                      schemas: response.operatorOutputSchemas,
                      bound: new Map(context.local.content.operators.map(op => [op.operatorID, op.operatorProperties])),
                    }
                  : undefined;
                const remap = <T>(values: Record<string, T>): Record<string, T> =>
                  Object.fromEntries(
                    Object.entries(context?.ids ?? {}).flatMap(([local, runtime]) =>
                      values[runtime] === undefined ? [] : [[local, values[runtime]]]
                    )
                  );
                const projected = context
                  ? {
                      ...response,
                      operatorOutputSchemas: remap(response.operatorOutputSchemas),
                      operatorErrors: Object.fromEntries(
                        Object.entries(remap(response.operatorErrors ?? {})).map(([id, error]) => [
                          id,
                          { ...error, operatorId: id },
                        ])
                      ),
                    }
                  : response;
                this.macroSchemas = this.compiledMacroSchemas(content, response, context?.path);
                return projected;
              })
            );
          }).pipe(
            catchError((error: unknown) => {
              this.macroSchemas.clear();
              this.macroInputs = undefined;
              const graph = this.workflowActionService.getTexeraGraph();
              const operatorID =
                graph.getAllOperators().find(isMacro)?.operatorID ??
                graph.getAllOperators()[0]?.operatorID ??
                "workflow";
              return of({
                operatorOutputSchemas: {},
                operatorErrors: {
                  [operatorID]: {
                    message: error instanceof Error ? error.message : String(error),
                    details: "",
                    operatorId: operatorID,
                    workerId: "",
                    type: { name: "MacroValidation" },
                    timestamp: { nanos: 0, seconds: 0 },
                  },
                },
              } as WorkflowCompilationResponse);
            })
          )
        )
      )
      .subscribe(response => {
        if (response.physicalPlan) {
          this.currentCompilationStateInfo = {
            state: CompilationState.Succeeded,
            physicalPlan: response.physicalPlan,
            operatorOutputPortSchemaMap: response.operatorOutputSchemas,
          };
        } else {
          this.currentCompilationStateInfo = {
            state: CompilationState.Failed,
            operatorOutputPortSchemaMap: response.operatorOutputSchemas,
            operatorErrors: response.operatorErrors,
          };
        }
        this.compilationStateInfoChangedStream.next(this.currentCompilationStateInfo.state);
      });
  }

  public getWorkflowCompilationState(): CompilationState {
    return this.currentCompilationStateInfo.state;
  }

  public getWorkflowCompilationErrors(): Readonly<Record<string, WorkflowFatalError>> {
    if (
      this.currentCompilationStateInfo.state === CompilationState.Succeeded ||
      this.currentCompilationStateInfo.state === CompilationState.Uninitialized
    ) {
      return {};
    }
    return this.currentCompilationStateInfo.operatorErrors;
  }

  public getOperatorInputSchemaMap(operatorID: string): OperatorPortSchemaMap | undefined {
    if (
      this.currentCompilationStateInfo.state == CompilationState.Uninitialized ||
      !this.currentCompilationStateInfo.operatorOutputPortSchemaMap
    ) {
      return undefined;
    }

    if (this.macroInputs && this.macroInputs.doc === this.workflowActionService.editorDocument)
      return this.extractOperatorInputPortSchemaMap(operatorID, this.macroInputs.schemas, {
        getInputLinksByOperatorId: this.macroInputs.inputLinks,
      });
    return this.extractOperatorInputPortSchemaMap(
      operatorID,
      this.currentCompilationStateInfo.operatorOutputPortSchemaMap,
      this.workflowActionService.getTexeraGraph()
    );
  }

  public getOperatorOutputSchemaMap(operatorID: string): OperatorPortSchemaMap | undefined {
    if (
      this.currentCompilationStateInfo.state == CompilationState.Uninitialized ||
      !this.currentCompilationStateInfo.operatorOutputPortSchemaMap
    ) {
      return undefined;
    }

    return this.currentCompilationStateInfo.operatorOutputPortSchemaMap[operatorID];
  }

  public getPortInputSchema(operatorID: string, portIndex: number): PortSchema | undefined {
    return this.getOperatorInputSchemaMap(operatorID)?.[serializePortIdentity({ id: portIndex, internal: false })];
  }

  public getOperatorInputAttributeType(
    operatorID: string,
    portIndex: number,
    attributeName: string
  ): AttributeType | undefined {
    return this.getPortInputSchema(operatorID, portIndex)?.find(e => e.attributeName === attributeName)?.attributeType;
  }

  /**
   * Apply the schema propagation result to an operator.
   * The schema propagation result contains the input attributes of operators.
   *
   * If an operator is not in the result, then:
   * 1. the operator's input attributes cannot be inferred. In this case, the operator dynamic schema is unchanged.
   * 2. the operator is a source operator. In this case, we need to fill in the attributes using the selected table.
   */
  private applySchemaPropagationResult(): void {
    // for each operator, try to apply schema propagation result
    Array.from(this.dynamicSchemaService.getDynamicSchemaMap().keys()).forEach(operatorID => {
      const currentDynamicSchema = this.dynamicSchemaService.getDynamicSchema(operatorID);

      // Get the input schema for this operator using the centralized method
      const inputSchema = this.getOperatorInputSchemaMap(operatorID);

      let newDynamicSchema: OperatorSchema;
      if (inputSchema || this.macroSchemas.has(operatorID)) {
        newDynamicSchema =
          this.macroSchemas.get(operatorID) ??
          WorkflowCompilingService.setOperatorInputAttrs(currentDynamicSchema, inputSchema);

        // Caller schemas supply choices in a nested editor. Cleaning the saved
        // defaults against one caller's columns would change every future use.
        const operator = this.workflowActionService.getTexeraGraph().getOperator(operatorID);
        if (this.macros.parents.length) {
          const bound = this.macroInputs?.bound.get(operatorID);
          if (bound && inputSchema && !isMacro(operator))
            includeSavedColumns(newDynamicSchema.jsonSchema, operator.operatorProperties, bound);
        } else {
          const { value, changed } = WorkflowCompilingService.dropInvalidAttributeValues(
            newDynamicSchema.jsonSchema,
            operator.operatorProperties
          );
          if (changed) this.workflowActionService.setOperatorProperty(operatorID, value);
        }
      } else {
        // otherwise, the input attributes of the operator is unknown
        // if the operator is not a source operator, restore its original schema of input attributes
        if (currentDynamicSchema.additionalMetadata.inputPorts.length > 0) {
          newDynamicSchema = WorkflowCompilingService.restoreOperatorInputAttrs(currentDynamicSchema);
        } else {
          newDynamicSchema = currentDynamicSchema;
        }
      }

      if (!areOperatorSchemasEqual(currentDynamicSchema, newDynamicSchema)) {
        this.dynamicSchemaService.setDynamicSchema(operatorID, newDynamicSchema);
      }
    });
  }

  /** Resolve exposed properties against their actual compiled inputs, including internal transformations. */
  private compiledMacroSchemas(
    content: WorkflowContent,
    response: WorkflowCompilationResponse,
    prefix: string[] = []
  ): Map<string, OperatorSchema> {
    const expanded = response.macroExpansion;
    if (!expanded) return new Map();
    const getSchema = (type: string) => this.metadata.getOperatorSchema(type);
    const schemaFor = (op: OperatorPredicate, path: string[] = prefix): OperatorSchema => {
      if (isMacro(op))
        return macroSchema(this.metadata.getMacroDefinition(op.operatorType)!, getSchema, child =>
          schemaFor(child, [...path, op.operatorID])
        );
      const schema = getSchema(op.operatorType);
      return WorkflowCompilingService.setOperatorInputAttrs(
        schema,
        this.extractOperatorInputPortSchemaMap(
          op.operatorID,
          response.operatorOutputSchemas,
          { getInputLinksByOperatorId: () => compiledInputLinks(expanded, path, op) },
          schema
        )
      );
    };
    return new Map(content.operators.filter(isMacro).map(op => [op.operatorID, schemaFor(op)]));
  }

  /**
   * Extracts input schema per port for an operator by looking at the output schemas of operators that are connecting to it.
   *
   * @param operatorID The target operator's ID
   * @param outputSchemas Map of operator IDs to their output schemas per output port
   * @param workflowGraph to get input links from
   * @returns The extracted input schema per port or undefined
   */
  private extractOperatorInputPortSchemaMap(
    operatorID: string,
    outputSchemas: Record<string, OperatorPortSchemaMap>,
    workflowGraph: Pick<WorkflowGraphReadonly, "getInputLinksByOperatorId">,
    operatorSchema?: OperatorSchema
  ): OperatorPortSchemaMap | undefined {
    const inputLinks = workflowGraph.getInputLinksByOperatorId(operatorID);
    if (!inputLinks.length) return undefined;

    // Get the operator's dynamic schema to know what input ports it has
    const dynamicSchema = operatorSchema ?? this.dynamicSchemaService.getDynamicSchema(operatorID);
    if (!dynamicSchema) return undefined;

    const graph = this.workflowActionService.getTexeraGraph();
    const ordinal = (end: LogicalPort & { portIndex?: number }, direction: "inputPorts" | "outputPorts") => {
      if (end.portIndex !== undefined) return end.portIndex;
      const op = graph.hasOperator(end.operatorID) ? graph.getOperator(end.operatorID) : undefined;
      return op ? portOrdinal(op, direction, end.portID) : parseLogicalOperatorPortID(end.portID)?.portNumber;
    };

    const inputPortSchemaMap = new Map<string, PortSchema | undefined>();

    dynamicSchema.additionalMetadata.inputPorts.forEach((inputPort, portIndex) => {
      const portId = serializePortIdentity({ id: portIndex, internal: false });
      inputPortSchemaMap.set(portId, undefined);

      // Find all links that connect to this input port
      const linksToThisPort = inputLinks.filter(link => ordinal(link.target, "inputPorts") === portIndex);

      if (linksToThisPort.length > 0) {
        // Check if multiple links have different schemas
        const schemas: (PortSchema | undefined)[] = linksToThisPort.map(link => {
          const sourcePortSchemaMap = outputSchemas[link.source.operatorID];
          if (!sourcePortSchemaMap) {
            return undefined;
          }

          const outputPort = ordinal(link.source, "outputPorts");
          if (outputPort === undefined) {
            return undefined;
          }

          return sourcePortSchemaMap[serializePortIdentity({ id: outputPort, internal: false })];
        });

        // Check if all schemas are the same using utility function
        if (schemas.length > 1 && !areAllPortSchemasEqual(schemas)) {
          // Set compilation state to failed and add error using utility function
          this.currentCompilationStateInfo = addCompilationError(
            this.currentCompilationStateInfo,
            operatorID,
            `Multiple links with different schemas connected to the same input port ${portIndex}`,
            `Port ${portIndex} received ${schemas.length} different schemas (some may be undefined)`
          );
          return undefined;
        }

        // All port schemas of this input port has been checked to be the same, use the first schema to set
        if (schemas.length > 0) {
          inputPortSchemaMap.set(portId, schemas[0]);
        }
      }
    });

    if (!inputPortSchemaMap.size) return undefined;
    return Object.fromEntries(inputPortSchemaMap);
  }

  /**
   * Used for automated propagation of input schema in workflow.
   *
   * When users are in the process of building a workflow, Texera can propagate schema forwards so
   * that users can easily set the properties of the next operator. For eg: If there are two operators Source:Scan and KeywordSearch and
   * a link is created between them, the attributed of the table selected in Source can be propagated to the KeywordSearch operator.
   */
  private compile(plan: LogicalPlan | MacroDraftRequest): Observable<WorkflowCompilationResponse> {
    const url = `${AppSettings.getApiEndpoint()}/${WORKFLOW_COMPILATION_ENDPOINT}`;
    const draft = "drafts" in plan;
    const body = draft ? plan : { ...plan, opsToReuseResult: [], opsToViewResult: [] };
    const request = this.httpClient.post<WorkflowCompilationResponse>(draft ? `${url}/draft` : url, body, {
      headers: { "Content-Type": "application/json" },
    });
    return request.pipe(
      catchError((error: unknown) => {
        console.warn("compile workflow API returns error", error);
        return EMPTY;
      })
    );
  }

  public static setOperatorInputAttrs(
    operatorSchema: OperatorSchema,
    inputPortSchemaMap: OperatorPortSchemaMap | undefined
  ): OperatorSchema {
    // If the inputSchema is empty, just return the original operator metadata.
    if (!inputPortSchemaMap || Object.keys(inputPortSchemaMap).length === 0) {
      return operatorSchema;
    }

    let newJsonSchema = operatorSchema.jsonSchema;

    const getAttrNames = (attrName: string, v: CustomJSONSchema7): string[] | undefined => {
      const i = v.autofillAttributeOnPort;
      if (i === undefined || i === null || !Number.isInteger(i)) {
        return undefined;
      }

      // Use serializePortIdentity to get the correct key for the input port
      const portId = serializePortIdentity({ id: i, internal: false });
      const inputAttrAtPort = inputPortSchemaMap[portId];
      if (!inputAttrAtPort) {
        return undefined;
      }
      const attrNames: string[] = inputAttrAtPort.map(attr => attr.attributeName);
      if (v.additionalEnumValue) {
        attrNames.push(v.additionalEnumValue);
      }

      // ajv does not support null values, so it converts all the nulls to empty strings.
      // https://github.com/ajv-validator/ajv/issues/1471
      // the null -> "" change is done by Ajv.validate() with useDefault set to true.
      // It is converted during the property editor form initialization and workflow validation, instead of during schema propagation.
      if (!operatorSchema.jsonSchema.required?.includes(attrName)) {
        if (v.default) {
          if (typeof v.default !== "string") {
            throw new Error("default value must be a string");
          }
          // We are adding the default value or "" into
          // the enum list to pass the frontend check for optional properties.
          attrNames.push(v.default);
        } else {
          attrNames.push("");
        }
      }
      return attrNames;
    };

    newJsonSchema = DynamicSchemaService.mutateProperty(
      newJsonSchema,
      (k, v) => v.autofill === "attributeName",
      (attrName, old) => ({
        ...old,
        type: "string",
        enum: getAttrNames(attrName, old),
        uniqueItems: true,
      })
    );

    newJsonSchema = DynamicSchemaService.mutateProperty(
      newJsonSchema,
      (k, v) => v.autofill === "attributeNameList",
      (attrName, old) => ({
        ...old,
        type: "array",
        uniqueItems: true,
        items: {
          ...(old.items as CustomJSONSchema7),
          type: "string",
          enum: getAttrNames(attrName, old),
        },
      })
    );

    return {
      ...operatorSchema,
      jsonSchema: newJsonSchema,
    };
  }

  /**
   * Walks an operator's property values with its json schema and drops any
   * value that references an input attribute which is no longer valid.
   *
   * Only properties marked with an `autofill` annotation are affected, and only when the schema carries an
   * `enum` of valid attribute names (i.e. the input schema is known). Two cases are handled:
   *  - `attributeName`: a single column name. Reset to "" if it's not in the enum.
   *  - `attributeNameList`: a list of column names. Filter out entries that aren't in the enum.
   *
   * Returns the (possibly new) properties object and whether anything changed.
   */
  public static dropInvalidAttributeValues(
    schema: JSONSchema7Definition | undefined,
    value: any
  ): { value: any; changed: boolean } {
    if (typeof schema !== "object" || schema === null || value === undefined || value === null) {
      return { value, changed: false };
    }
    const s = schema as CustomJSONSchema7;

    if (s.autofill === "attributeNameList") {
      const itemEnum = (s.items as CustomJSONSchema7 | undefined)?.enum;
      if (Array.isArray(value) && Array.isArray(itemEnum)) {
        const filtered = value.filter(v => itemEnum.includes(v));
        return { value: filtered, changed: filtered.length !== value.length };
      }
      return { value, changed: false };
    }

    if (s.autofill === "attributeName") {
      if (Array.isArray(s.enum) && typeof value === "string" && !s.enum.includes(value)) {
        return { value: "", changed: true };
      }
      return { value, changed: false };
    }

    // recurse into object properties
    if (s.properties && typeof value === "object" && !Array.isArray(value)) {
      let changed = false;
      const newValue = { ...value };
      Object.entries(s.properties).forEach(([key, propSchema]) => {
        if (key in newValue) {
          const res = WorkflowCompilingService.dropInvalidAttributeValues(propSchema, newValue[key]);
          if (res.changed) {
            newValue[key] = res.value;
            changed = true;
          }
        }
      });
      return { value: changed ? newValue : value, changed };
    }

    // recurse into array items (only when items is a single schema, not a tuple schema)
    if (s.items && !Array.isArray(s.items) && Array.isArray(value)) {
      let changed = false;
      const newArr = value.map(item => {
        const res = WorkflowCompilingService.dropInvalidAttributeValues(s.items as JSONSchema7Definition, item);
        if (res.changed) {
          changed = true;
          return res.value;
        }
        return item;
      });
      return { value: changed ? newArr : value, changed };
    }

    return { value, changed: false };
  }

  public static restoreOperatorInputAttrs(operatorSchema: OperatorSchema): OperatorSchema {
    let newJsonSchema = operatorSchema.jsonSchema;

    newJsonSchema = DynamicSchemaService.mutateProperty(
      newJsonSchema,
      (k, v) => v.autofill === "attributeName",
      (attrName, old) => ({
        ...old,
        type: "string",
        enum: undefined,
        uniqueItems: undefined,
      })
    );

    newJsonSchema = DynamicSchemaService.mutateProperty(
      newJsonSchema,
      (k, v) => v.autofill === "attributeNameList",
      (attrName, old) => ({
        ...old,
        type: "array",
        uniqueItems: undefined,
        items: {
          ...(old.items as CustomJSONSchema7),
          type: "string",
          enum: undefined,
        },
      })
    );

    return {
      ...operatorSchema,
      jsonSchema: newJsonSchema,
    };
  }

  public getCompilationStateInfoChangedStream(): Observable<CompilationState> {
    return this.compilationStateInfoChangedStream.asObservable();
  }
}

/** Keep the child's selected column visible when this call binds a different one.
 * Only the editor's fresh schema is extended. The compiler checks the bound values. */
function includeSavedColumns(root: CustomJSONSchema7, defaults: unknown, bound: unknown): void {
  function visit(
    node: CustomJSONSchema7 | boolean | undefined,
    saved: unknown,
    used: unknown,
    columnItem = false
  ): void {
    if (!node || typeof node === "boolean" || saved == null || saved === used) return;
    const field = node.$ref ? schemaReference(root, node.$ref) : node;
    if (!field) return;
    if (Array.isArray(saved)) {
      if (!Array.isArray(field.items)) {
        const item = field.items;
        saved.forEach((value, i) =>
          visit(item, value, Array.isArray(used) ? used[i] : undefined, field.autofill === "attributeNameList")
        );
      }
    } else if (typeof saved === "object") {
      for (const [key, value] of Object.entries(saved))
        visit(field.properties?.[key], value, (used as Record<string, unknown> | undefined)?.[key]);
    } else if (
      (columnItem || field.autofill === "attributeName") &&
      typeof saved === "string" &&
      field.enum &&
      !field.enum.includes(saved)
    ) {
      field.enum.push(saved);
    }
  }
  visit(root, defaults, bound);
}
