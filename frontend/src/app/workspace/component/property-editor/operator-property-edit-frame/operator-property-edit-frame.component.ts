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

import { ChangeDetectorRef, Component, Input, OnChanges, OnDestroy, OnInit, SimpleChanges } from "@angular/core";
import { ExposePropertyWrapperComponent } from "../../../../common/formly/expose-property-wrapper/expose-property-wrapper.component";
import type { ParameterPermissions } from "../../../../common/type/workflow";
import { FormBindingService } from "../../../service/form-binding/form-binding.service";
import { ExecuteWorkflowService } from "../../../service/execute-workflow/execute-workflow.service";
import { WorkflowStatusService } from "../../../service/workflow-status/workflow-status.service";
import { Subject } from "rxjs";
import { AbstractControl, FormGroup, FormsModule, ReactiveFormsModule } from "@angular/forms";
import { FormlyFieldConfig, FormlyFormOptions, FormlyModule } from "@ngx-formly/core";
import Ajv from "ajv";
import { FormlyJsonschema } from "@ngx-formly/core/json-schema";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { cloneDeep, get, isEqual } from "lodash-es";
import {
  AttributeTypeAllOfRule,
  AttributeTypeConstRule,
  AttributeTypeEnumRule,
  AttributeTypeRuleSet,
  CustomJSONSchema7,
} from "../../../types/custom-json-schema.interface";
import { isDefined } from "../../../../common/util/predicate";
import {
  conditionalRequiredRules,
  customFormlyFieldType,
  NON_FORM_FIELD_TYPES,
} from "../../../util/custom-formly-type";
import { applyHuggingFaceFieldBindings } from "../../../util/hugging-face-field-bindings";
import {
  applyLoopVariableField,
  inheritNoLoopVariable,
  primitiveSchemaType,
} from "../../../util/loop-variable-field.util";
import { loopScopeChangeStream, loopVariablesInScope } from "../../../util/loop-variable.util";
import { ExecutionState, OperatorState } from "src/app/workspace/types/execute-workflow.interface";
import { DynamicSchemaService } from "../../../service/dynamic-schema/dynamic-schema.service";
import { WorkflowCompilingService } from "../../../service/compile-workflow/workflow-compiling.service";
import {
  createOutputFormChangeEventStream,
  setFieldBehavior,
  setFieldDependencies,
} from "src/app/common/formly/formly-utils";
import {
  TYPE_CASTING_OPERATOR_TYPE,
  TypeCastingDisplayComponent,
} from "../typecasting-display/type-casting-display.component";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { filter } from "rxjs/operators";
import { NotificationService } from "../../../../common/service/notification/notification.service";
import { PresetWrapperComponent } from "src/app/common/formly/preset-wrapper/preset-wrapper.component";
import { WorkflowVersionService } from "../../../../dashboard/service/user/workflow-version/workflow-version.service";
import { QuillBinding } from "y-quill";
import Quill from "quill";
import QuillCursors from "quill-cursors";
import * as Y from "yjs";
import { OperatorSchema } from "src/app/workspace/types/operator-schema.interface";
import { AttributeType } from "../../../types/workflow-compiling.interface";
import { GuiConfigService } from "../../../../common/service/gui-config.service";
import { NgFor, NgIf, NgSwitch, NgSwitchCase } from "@angular/common";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzPopoverDirective } from "ng-zorro-antd/popover";
import { NzFormDirective } from "ng-zorro-antd/form";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { WorkflowPveService } from "../../../service/virtual-environment/virtual-environment.service";
import { ComputingUnitStatusService } from "../../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { of } from "rxjs";
import { map, switchMap, take } from "rxjs/operators";
import { UiUdfParametersSyncService } from "../../../service/code-editor/ui-udf-parameters-sync.service";

Quill.register("modules/cursors", QuillCursors);

export { conditionalRequiredRules } from "../../../util/custom-formly-type";
import { MacroVersionComponent } from "../../left-panel/operator-menu/macro-version.component";
import { isMacro, schemaReference } from "../../../../common/util/workflow-macro";
import { parameterPath, parameterRowSources } from "../../../../common/util/parameter-permissions";

type RunValue = { path: string[] | null; label: string; message: string };

/** Show schema fields, including added and removed rows, without copying run data into the form. */
function changedUnits(
  schema: CustomJSONSchema7,
  saved: unknown,
  used: unknown,
  permissionsFor: (key: string) => ParameterPermissions | undefined,
  label = "",
  root = schema,
  path: string[] | null = []
): RunValue[] {
  if (isEqual(saved, used) || schema.format === "password" || schema.widget?.formlyConfig.props?.type === "password")
    return [];
  // After a deletion the displayed controls still refer to the saved rows. Never attribute
  // the next row's value to the removed one just because it moved into the same position.
  if (schema.items && Array.isArray(saved) && Array.isArray(used) && saved.length !== used.length) {
    const count = (rows: unknown[]) => (rows.length === 1 ? "1 item" : `${rows.length} items`);
    const summary = { path, label, message: `This run used ${count(used)} instead of ${count(saved)}.` };
    const item = schema.items;
    if (typeof item === "boolean" || Array.isArray(item)) return [summary];
    const field = item.$ref ? schemaReference(root, item.$ref) : item;
    if (!field) return [summary];
    const [key, ...keys] = path ?? [];
    const sources = parameterRowSources(
      saved,
      used,
      key ? permissionsFor(key) : undefined,
      keys.reduce(parameterPath, "")
    );
    return [
      summary,
      ...used.flatMap((row, i) => {
        const index = sources[i];
        const original = index === undefined ? undefined : saved[index];
        const target = path && index !== undefined ? [...path, String(index)] : null;
        return changedUnits(field, original, row, permissionsFor, `${label} · Item ${i + 1}`, root, target);
      }),
    ];
  }
  if (schema.properties || schema.items) {
    const keys = new Set([...Object.keys(saved ?? {}), ...Object.keys(used ?? {})]);
    return Array.from(keys).flatMap(key => {
      const item = schema.properties?.[key] ?? schema.items;
      if (!item || typeof item === "boolean" || Array.isArray(item)) return [];
      const field = item.$ref ? schemaReference(root, item.$ref) : item;
      if (!field) return [];
      const name = schema.items ? `Item ${Number(key) + 1}` : field.title ?? key;
      return changedUnits(
        field,
        get(saved, [key]),
        get(used, [key]),
        permissionsFor,
        label ? `${label} · ${name}` : name,
        root,
        path && [...path, key]
      );
    });
  }
  if ((typeof saved === "object" && saved) || (typeof used === "object" && used)) return [];
  return [{ path, label, message: used == null ? "Not set for this run" : `This run used\u00a0${used}` }];
}

@UntilDestroy()
@Component({
  selector: "texera-formly-form-frame",
  templateUrl: "./operator-property-edit-frame.component.html",
  styleUrls: ["./operator-property-edit-frame.component.scss"],
  imports: [
    NgIf,
    NgFor,
    NgSwitch,
    NgSwitchCase,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    ɵNzTransitionPatchDirective,
    NzTooltipDirective,
    NzIconDirective,
    NzPopoverDirective,
    FormsModule,
    NzFormDirective,
    ReactiveFormsModule,
    FormlyModule,
    TypeCastingDisplayComponent,
    NzWaveDirective,
    MacroVersionComponent,
  ],
})
export class OperatorPropertyEditFrameComponent implements OnInit, OnChanges, OnDestroy {
  @Input() currentOperatorId?: string;
  /** True while an author is choosing which properties appear on the Form View; adds a tick
   *  box beside each. Off, the property editor is unchanged. */
  @Input() exposeChoosing = false;
  /** Whether opening a step here behaves as an editor or as a pure viewer. As an editor the frame
   *  may write to the shared workflow, and every write it can produce is gated on this: the
   *  "currently editing" co-editor broadcast, the operator-version sync, the operator properties
   *  (both the form-change sink and the UDF ui-parameter sync), the runtime-reconfiguration unlock,
   *  and interactivity itself, which setInteractivity clamps. A viewer writes nothing, so a reader
   *  inspecting a step is neither shown as a co-editor nor able to change the workflow -- not even
   *  by opening it, which is what makes this more than a presence flag: ajv fills in new schema
   *  defaults on open and emits a form change like any edit. True on the operator canvas; the Form
   *  View sets it false. The property writes are gated at their single sink rather than per caller,
   *  so a new write path cannot quietly escape it. */
  @Input() actsAsEditor = true;

  currentOperatorSchema?: OperatorSchema;
  runOverrides: RunValue[] = [];
  private readonly fieldDescriptions = new Map<FormlyFieldConfig, string | undefined>();
  private macroOverrides?: object;

  get hasMacroOverrides(): boolean {
    return !!this.macroOverrides && Object.keys(this.macroOverrides).length > 0;
  }

  readonly OperatorState = OperatorState;
  currentOperatorState?: OperatorState;

  // re-declare enum for angular template to access it
  readonly ExecutionState = ExecutionState;

  // whether the editor can be edited
  interactive: boolean = false;

  // the source event stream of form change triggered by library at each user input
  sourceFormChangeEventStream = new Subject<Record<string, unknown>>();

  // the output form change event stream after debounce time and filtering out values
  operatorPropertyChangeStream = createOutputFormChangeEventStream(
    this.sourceFormChangeEventStream,
    data => this.checkOperatorProperty(data),
    this.workflowActionService.editorChanging$
  );

  listeningToChange: boolean = true;

  // inputs and two-way bindings to formly component
  formlyFormGroup: FormGroup | undefined;
  formData: any;
  formlyOptions: FormlyFormOptions = {};
  formlyFields: FormlyFieldConfig[] | undefined;
  formTitle: string | undefined;
  operatorDescription: string | undefined;

  // The field name and its css style to be overridden, e.g., for showing the diff between two workflows.
  // example: new Map([
  //     ["attribute", "outline: 3px solid green; transition: 0.3s ease-in-out outline;"],
  //     ["condition", "background: red; border-color: red;"],
  //   ]);
  fieldStyleOverride: Map<String, String> = new Map([]);

  editingTitle: boolean = false;

  // used to fill in default values in json schema to initialize new operator
  ajv = new Ajv({ useDefaults: true, strict: false });

  isTypeCasting: boolean = false;

  // for display component of some extra information
  public operatorVersion: string = "";
  quillBinding?: QuillBinding;
  quill!: Quill;
  // used to tear down subscriptions that takeUntil(teardownObservable)
  private teardownObservable: Subject<void> = new Subject();
  // The loop variables the form was last built with, undefined for an operator outside every block;
  // see registerLoopScopeChangeHandler.
  private loopVariableScope: string[] | undefined;

  readonly huggingFaceTaskPreviewSamples: Record<
    string,
    {
      kind: "image" | "video" | "audio" | "text";
      inputLabel?: string;
      outputLabel?: string;
      title?: string;
      body?: string;
      outputBody?: string;
      pills?: string[];
      assetSrc?: string;
    }
  > = {
    "text-to-image": {
      kind: "image",
      inputLabel: "Text prompt",
      outputLabel: "Generated image",
      title: "Illustrated rooftop leap at sunset",
      body: "Prompt becomes a generated image preview.",
      assetSrc: "assets/sample-image.png",
    },
    "image-to-image": {
      kind: "image",
      inputLabel: "Source image",
      outputLabel: "Edited image",
      title: "Image transformation preview",
      body: "Image input produces a modified image result.",
      assetSrc: "assets/sample-image.png",
    },
    "text-to-video": {
      kind: "video",
      inputLabel: "Text prompt",
      outputLabel: "Generated video",
      title: "Prompt-based motion preview",
      body: "Prompt becomes a generated video clip.",
      assetSrc: "assets/sample-video.mp4",
    },
    "image-to-video": {
      kind: "video",
      inputLabel: "Source image",
      outputLabel: "Animated clip",
      title: "Image animation preview",
      body: "Image input becomes a short generated video.",
      assetSrc: "assets/sample-video.mp4",
    },
    "text-to-speech": {
      kind: "audio",
      inputLabel: "Text input",
      outputLabel: "Spoken audio",
      title: "Speech synthesis preview",
      body: "Text becomes an audio clip the user can play back.",
      assetSrc: "assets/sample-audio.wav",
    },
    "automatic-speech-recognition": {
      kind: "audio",
      inputLabel: "Audio input",
      outputLabel: "Transcript text",
      title: "Speech-to-text preview",
      body: "Uploaded audio is transcribed into plain text.",
      assetSrc: "assets/sample-audio.wav",
    },
    "audio-classification": {
      kind: "audio",
      inputLabel: "Audio input",
      outputLabel: "Labels and scores",
      title: "Audio tagging preview",
      body: "Uploaded audio returns classification labels.",
      assetSrc: "assets/sample-audio.wav",
    },
    "image-text-to-text": {
      kind: "image",
      inputLabel: "Image + text prompt",
      outputLabel: "Generated text",
      title: "Image-text-to-text preview",
      body: "The model reads an image and a text prompt to produce a response.",
      outputBody: "The image shows a person leaping across rooftops at sunset.",
      assetSrc: "assets/sample-image.png",
    },
    "image-classification": {
      kind: "image",
      inputLabel: "Image input",
      outputLabel: "Predicted labels",
      title: "Image classification preview",
      body: "The model assigns labels such as parkour, city, or action scene.",
      assetSrc: "assets/sample-image.png",
      pills: ["parkour", "cityscape", "action"],
    },
    "object-detection": {
      kind: "image",
      inputLabel: "Image input",
      outputLabel: "Detected objects",
      title: "Object detection preview",
      body: "The model returns detected objects and bounding boxes.",
      assetSrc: "assets/sample-image.png",
      pills: ["person", "building", "sky"],
    },
    "image-segmentation": {
      kind: "image",
      inputLabel: "Image input",
      outputLabel: "Segmented regions",
      title: "Segmentation preview",
      body: "The model separates the image into labeled regions.",
      assetSrc: "assets/sample-image.png",
      pills: ["foreground", "background", "subject"],
    },
    "image-to-text": {
      kind: "image",
      inputLabel: "Image input",
      outputLabel: "Caption text",
      title: "Captioning preview",
      body: "The model turns an uploaded image into a textual description.",
      outputBody: "A person leaps between rooftops above a downtown skyline at sunset.",
      assetSrc: "assets/sample-image.png",
    },
    "visual-question-answering": {
      kind: "image",
      inputLabel: "Image + question",
      outputLabel: "Answer text",
      title: "Visual question answering preview",
      body: "The model reads the image and answers the user question.",
      outputBody: "A person is jumping between two rooftops.",
      assetSrc: "assets/sample-image.png",
    },
    "document-question-answering": {
      kind: "image",
      inputLabel: "Document image + question",
      outputLabel: "Answer text",
      title: "Document QA preview",
      body: "The model extracts answers from a document image.",
      outputBody: "Invoice total: $248.90",
      assetSrc: "assets/sample-image.png",
    },
    "zero-shot-image-classification": {
      kind: "image",
      inputLabel: "Image + candidate labels",
      outputLabel: "Ranked labels",
      title: "Zero-shot image labeling preview",
      body: "Candidate labels are scored against the uploaded image.",
      assetSrc: "assets/sample-image.png",
      pills: ["parkour", "sports", "travel"],
    },
    "text-generation": {
      kind: "text",
      inputLabel: "Prompt",
      outputLabel: "Generated text",
      title: "Text generation preview",
      body: "Write a short action scene set above a crowded city skyline.",
      outputBody: "The hero vaulted between rooftops as the city lights came alive below.",
    },
    "text-classification": {
      kind: "text",
      inputLabel: "Text input",
      outputLabel: "Predicted label",
      title: "Text classification preview",
      body: "This launch update sounds confident and customer-focused.",
      pills: ["positive", "announcement"],
    },
    "token-classification": {
      kind: "text",
      inputLabel: "Text input",
      outputLabel: "Tagged spans",
      title: "Token classification preview",
      body: "Maya Chen visited New York yesterday.",
      pills: ["Maya Chen: PERSON", "New York: LOCATION"],
    },
    "question-answering": {
      kind: "text",
      inputLabel: "Question + context",
      outputLabel: "Answer span",
      title: "Question answering preview",
      body: "Question: Who led the launch?\nContext: Maya led the launch while Jordan handled analytics.",
      outputBody: "Maya",
    },
    "table-question-answering": {
      kind: "text",
      inputLabel: "Question + table",
      outputLabel: "Answer",
      title: "Table QA preview",
      body: "Question: Which month had the highest revenue?",
      outputBody: "March",
    },
    "zero-shot-classification": {
      kind: "text",
      inputLabel: "Text + candidate labels",
      outputLabel: "Ranked labels",
      title: "Zero-shot classification preview",
      body: "We need to accelerate onboarding for enterprise customers.",
      pills: ["business", "operations", "support"],
    },
    translation: {
      kind: "text",
      inputLabel: "Source text",
      outputLabel: "Translated text",
      title: "Translation preview",
      body: "Good morning, thanks for joining the call.",
      outputBody: "Buenos dias, gracias por unirte a la llamada.",
    },
    summarization: {
      kind: "text",
      inputLabel: "Long text",
      outputLabel: "Summary",
      title: "Summarization preview",
      body: "A long project update is compressed into a short summary.",
      outputBody: "The team shipped the release, fixed two regressions, and started the next milestone.",
    },
    "feature-extraction": {
      kind: "text",
      inputLabel: "Text input",
      outputLabel: "Embedding/vector output",
      title: "Feature extraction preview",
      body: "Input text is converted into a numeric representation.",
      pills: ["0.12", "-0.08", "0.44", "..."],
    },
    "fill-mask": {
      kind: "text",
      inputLabel: "Masked sentence",
      outputLabel: "Top completions",
      title: "Fill-mask preview",
      body: "The hero saved the [MASK].",
      pills: ["city", "day", "crowd"],
    },
    "sentence-similarity": {
      kind: "text",
      inputLabel: "Source + candidate sentences",
      outputLabel: "Similarity scores",
      title: "Sentence similarity preview",
      body: "Compare one sentence against several alternatives.",
      pills: ["0.93", "0.61", "0.22"],
    },
    "text-ranking": {
      kind: "text",
      inputLabel: "Query + candidate texts",
      outputLabel: "Ranked results",
      title: "Text ranking preview",
      body: "Candidate passages are ordered by relevance to the query.",
      pills: ["doc_2", "doc_5", "doc_1"],
    },
  };

  get huggingFaceTaskPreview(): {
    kind: "image" | "video" | "audio" | "text";
    inputLabel?: string;
    outputLabel?: string;
    title?: string;
    body?: string;
    outputBody?: string;
    pills?: string[];
    assetSrc?: string;
  } | null {
    if (!this.isHuggingFaceOperator()) {
      return null;
    }
    const task = this.formData?.["task"];
    if (typeof task !== "string" || task.trim().length === 0) {
      return null;
    }
    return (
      this.huggingFaceTaskPreviewSamples[task] ?? {
        kind: "text",
        inputLabel: "Task input",
        outputLabel: "Task output",
        title: this.formatTaskTitle(task),
        body: "This task transforms the provided input into a model response.",
      }
    );
  }

  constructor(
    private formBindingService: FormBindingService,
    private formlyJsonschema: FormlyJsonschema,
    private workflowActionService: WorkflowActionService,
    public executeWorkflowService: ExecuteWorkflowService,
    private dynamicSchemaService: DynamicSchemaService,
    private workflowCompilingService: WorkflowCompilingService,
    private notificationService: NotificationService,
    private changeDetectorRef: ChangeDetectorRef,
    private workflowVersionService: WorkflowVersionService,
    private workflowStatusSerivce: WorkflowStatusService,
    private config: GuiConfigService,
    private workflowPveService: WorkflowPveService,
    private computingUnitStatusService: ComputingUnitStatusService,
    private uiUdfParametersSyncService: UiUdfParametersSyncService
  ) {}

  private patchPythonUdfEnvironmentSchema(schema: CustomJSONSchema7, environments: string[]): CustomJSONSchema7 {
    const patchedSchema = cloneDeep(schema);

    if (patchedSchema.properties && typeof patchedSchema.properties !== "boolean") {
      const envProperty = patchedSchema.properties["envName"] as CustomJSONSchema7;
      envProperty.enum = environments;
    }

    return patchedSchema;
  }

  private hideEnvNameWhenDefaultEnvChecked(): void {
    const envField = this.formlyFields?.[0]?.fieldGroup?.find(f => f.key === "envName");
    if (envField) {
      envField.expressions = {
        ...envField.expressions,
        hide: "!!field.parent.model.defaultEnv",
        "props.required": "!field.parent.model.defaultEnv",
      };
    }
  }

  ngOnChanges(changes: SimpleChanges): void {
    this.currentOperatorId = changes.currentOperatorId?.currentValue;
    if (!this.currentOperatorId) {
      return;
    }
    this.rerenderEditorForm();
  }

  ngOnInit(): void {
    // listen to the autocomplete event, remove invalid properties, and update the schema displayed on the form
    this.registerOperatorSchemaChangeHandler();

    // when the operator's property is updated via program instead of user updating the json schema form,
    //  this observable will be responsible in handling these events.
    this.registerOperatorPropertyChangeHandler();

    // handle the form change event on the user interface to actually set the operator property
    this.registerOnFormChangeHandler();

    this.registerDisableEditorInteractivityHandler();

    this.registerOperatorDisplayNameChangeHandler();

    this.workflowActionService.formBindingChanged$
      .pipe(untilDestroyed(this))
      .subscribe(() => this.formlyFields?.forEach(field => this.formlyOptions.detectChanges?.(field)));
    this.registerLoopScopeChangeHandler();

    this.workflowStatusSerivce
      .getStateUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(update => {
        if (this.currentOperatorId) {
          this.currentOperatorState = update[this.currentOperatorId];
          this.showRunValues(this.currentOperatorId);
        }
      });

    this.uiUdfParametersSyncService.uiParametersChanged$
      .pipe(untilDestroyed(this))
      .subscribe(({ operatorId, parameters }) => {
        if (operatorId !== this.currentOperatorId) return;

        const currentOperator = this.workflowActionService.getTexeraGraph().getOperator(operatorId);

        const newModel = {
          ...cloneDeep(currentOperator.operatorProperties),
          uiParameters: cloneDeep(parameters),
        };

        this.listeningToChange = false;
        // Show the new ui parameters either way; only the write to the shared workflow is gated,
        // so a read-only inspect still renders what the UDF script now declares.
        this.formData = cloneDeep(newModel);
        if (this.actsAsEditor) {
          this.workflowActionService.setOperatorProperty(operatorId, newModel);
        }
        this.listeningToChange = true;
        this.changeDetectorRef.detectChanges();
      });
  }

  private isHuggingFaceOperator(): boolean {
    if (!this.currentOperatorId) return false;
    const graph = this.workflowActionService.getTexeraGraph();
    if (!graph.hasOperator(this.currentOperatorId)) return false;
    return graph.getOperator(this.currentOperatorId).operatorType === "HuggingFace";
  }

  private formatTaskTitle(task: string): string {
    return task
      .split("-")
      .map(part => part.charAt(0).toUpperCase() + part.slice(1))
      .join(" ");
  }

  async ngOnDestroy() {
    // await this.checkAndSavePreset();
    this.teardownObservable.complete();
  }

  /**
   * Callback function provided to the Angular Json Schema Form library,
   *  whenever the form data is changed, this function is called.
   * It only serves as a bridge from a callback function to RxJS Observable
   * @param event
   */
  onFormChanges(event: Record<string, unknown>): void {
    const requiredFields = this.currentOperatorSchema?.jsonSchema?.required ?? [];
    const macro = this.currentOperatorSchema && isMacro(this.currentOperatorSchema);
    const properties = macro ? this.currentOperatorSchema?.jsonSchema.properties : undefined;
    const cleanedEvent = Object.fromEntries(
      Object.entries(event).filter(([key, value]) => {
        if (value == null && !requiredFields.includes(key)) return false;
        // The form displays inherited values. Saving those as overrides freezes a followed
        // revision's defaults even when the caller just opened the panel.
        const property = properties?.[key];
        return (
          !property ||
          typeof property === "boolean" ||
          Object.hasOwn(this.macroOverrides ?? {}, key) ||
          !isEqual(value, property.default)
        );
      })
    );
    this.macroOverrides = macro ? cleanedEvent : undefined;
    this.sourceFormChangeEventStream.next(cleanedEvent);
  }

  private showRunValues(id: string): void {
    const used = this.workflowActionService.runtimeProperties?.(id);
    if (!used && !this.fieldDescriptions.size && !this.runOverrides.length) return;
    for (const [field, description] of this.fieldDescriptions) {
      if (field.props) field.props.description = description;
    }
    this.fieldDescriptions.clear();
    const schema = this.currentOperatorSchema?.jsonSchema;
    const changes =
      used && schema
        ? changedUnits(
            schema,
            this.workflowActionService.getTexeraGraph().getOperator(id).operatorProperties,
            used,
            key => this.formBindingService.findBinding(id, key)?.permissions
          )
        : [];
    // Use the widget's normal help text. A row added by the caller has no control in the saved form.
    this.runOverrides = changes.filter(change => {
      const field = change.path && this.formlyFields?.[0].get?.(change.path);
      if (!field?.props || field.hide || !field.wrappers?.includes("form-field")) return true;
      const description = field.props.description;
      this.fieldDescriptions.set(field, description);
      field.props.description = [change.message, description].filter(Boolean).join("\n");
      return false;
    });
    this.formlyFields?.forEach(field => this.formlyOptions.detectChanges?.(field));
  }

  resetMacroDefaults(): void {
    if (!this.actsAsEditor || !this.interactive || !this.currentOperatorSchema || !isMacro(this.currentOperatorSchema))
      return;
    this.replaceMacroProperties({});
    this.onFormChanges(this.formData);
  }

  private replaceMacroProperties(overrides: object): void {
    this.macroOverrides = overrides;
    this.formData = cloneDeep(overrides);
    if (!this.currentOperatorSchema) return;
    const schema = this.currentOperatorSchema.jsonSchema;
    this.ajv.validate(schema, this.formData);
    // Formly resetModel reuses controls by index, including a previous row's locks.
    this.setFormlyFormBinding(schema);
  }

  /**
   * Changes the property editor to use the new operator data.
   * Sets all the data needed by the json schema form and displays the form.
   */
  rerenderEditorForm(): void {
    if (!this.currentOperatorId) {
      return;
    }
    this.currentOperatorSchema = this.dynamicSchemaService.getDynamicSchema(this.currentOperatorId);
    this.currentOperatorState = this.workflowStatusSerivce.getCurrentState()[this.currentOperatorId];

    if (this.actsAsEditor) {
      this.workflowActionService
        .getTexeraGraph()
        .updateSharedModelAwareness("currentlyEditing", this.currentOperatorId);
    }
    const operator = this.workflowActionService.getTexeraGraph().getOperator(this.currentOperatorId);
    // Syncing the operator to the current schema version writes the new version into the Yjs shared
    // model (changeOperatorVersion), which broadcasts and persists. That is right on the canvas, but
    // a read-only inspect (actsAsEditor=false) must not mutate the workflow just by opening a
    // step, so skip the sync there and show the version as stored.
    if (this.actsAsEditor) {
      this.workflowActionService.setOperatorVersion(operator.operatorID, this.currentOperatorSchema.operatorVersion);
    }
    this.operatorVersion = isMacro(operator) ? "" : operator.operatorVersion.slice(0, 9);
    this.setFormlyFormBinding(this.currentOperatorSchema.jsonSchema);
    this.formTitle = operator.customDisplayName ?? this.currentOperatorSchema.additionalMetadata.userFriendlyName;
    this.operatorDescription = isMacro(operator)
      ? undefined
      : this.currentOperatorSchema.additionalMetadata.operatorDescription;
    // Keep form edits isolated until WorkflowActionService commits them.
    this.formData = cloneDeep(operator.operatorProperties);
    this.macroOverrides = isMacro(operator) ? operator.operatorProperties : undefined;

    const isPythonUdf =
      this.currentOperatorSchema.operatorType === "PythonUDFV2" ||
      this.currentOperatorSchema.operatorType === "DualInputPortsPythonUDFV2" ||
      this.currentOperatorSchema.operatorType === "PythonUDFSourceV2";
    if (isPythonUdf && this.formData.defaultEnv === undefined) {
      this.formData.defaultEnv = true;
    }

    const baseSchema = cloneDeep(this.currentOperatorSchema.jsonSchema);

    if (isPythonUdf) {
      this.computingUnitStatusService
        .getSelectedComputingUnit()
        .pipe(
          take(1),
          switchMap(unit => {
            const cuid = unit?.computingUnit?.cuid;
            return cuid !== undefined
              ? this.workflowPveService.fetchPVEs(cuid).pipe(map(pves => pves.map(p => p.pveName)))
              : of<string[]>([]);
          }),
          untilDestroyed(this)
        )
        .subscribe({
          next: (environments: string[]) => {
            const patchedSchema = this.patchPythonUdfEnvironmentSchema(baseSchema, environments);
            this.setFormlyFormBinding(patchedSchema);
            this.hideEnvNameWhenDefaultEnvChecked();
          },
          error: (err: unknown) => {
            console.error("Failed to load Python virtual environments:", err);
            this.notificationService.error(
              `Could not load Python virtual environments: ${err instanceof Error ? err.message : String(err)}`
            );
            const patchedSchema = this.patchPythonUdfEnvironmentSchema(baseSchema, []);
            this.setFormlyFormBinding(patchedSchema);
            this.hideEnvNameWhenDefaultEnvChecked();
          },
        });
    } else {
      this.setFormlyFormBinding(baseSchema);
    }

    // AJV also fills defaults for imported operators and updated schemas.
    this.ajv.validate(this.currentOperatorSchema.jsonSchema, this.formData);
    // Formly does not emit a change for defaults. The write handler guards read-only views.
    this.onFormChanges(this.formData);
    this.isTypeCasting = this.workflowActionService
      .getTexeraGraph()
      .getOperator(this.currentOperatorId)
      .operatorType.includes(TYPE_CASTING_OPERATOR_TYPE);
    // execute set interactivity immediately in another task because of a formly bug
    // whenever the form model is changed, formly can only disable it after the UI is rendered
    setTimeout(() => {
      this.setInteractivity(this.interactive);
      if (this.currentOperatorId) this.showRunValues(this.currentOperatorId);
      this.changeDetectorRef.detectChanges();
    }, 0);
  }

  setInteractivity(interactive: boolean) {
    // A viewer mount never becomes interactive, whatever asks for it: the modification-enabled
    // stream flips to true whenever a run finishes, and the runtime unlock button calls this with
    // true directly. Clamping here keeps the form disabled through both.
    this.interactive = interactive && this.actsAsEditor;
    if (this.formlyFormGroup !== undefined) {
      if (this.interactive) {
        this.formlyFormGroup.enable();
        // Angular enables every descendant. Reapply the child-defined disabled expressions,
        // including those whose results Formly cached before a run temporarily locked the form.
        if (this.currentOperatorSchema && isMacro(this.currentOperatorSchema)) this.formlyOptions.build?.();
      } else {
        this.formlyFormGroup.disable();
      }
    }
  }

  checkOperatorProperty(formData: object): boolean {
    // check if the component is displaying operator property
    if (this.currentOperatorId === undefined) {
      return false;
    }
    // check if the operator still exists, it might be deleted during debounce time
    const operator = this.workflowActionService.getTexeraGraph().getOperator(this.currentOperatorId);
    if (!operator) {
      return false;
    }
    // only emit change event if the form data actually changes
    return !isEqual(formData, operator.operatorProperties);
  }

  /**
   * This method handles the schema change event from autocomplete. It will get the new schema
   *  propagated from autocomplete and check if the operators' properties that users input
   *  previously are still valid. If invalid, it will remove these fields and triggered an event so
   *  that the user interface will be updated through registerOperatorPropertyChangeHandler() method.
   *
   * If the operator that experiences schema changed is the same as the operator that is currently
   *  displaying on the property panel, this handler will update the current operator schema
   *  to the new schema.
   */
  registerOperatorSchemaChangeHandler(): void {
    this.dynamicSchemaService
      .getOperatorDynamicSchemaChangedStream()
      .pipe(filter(({ operatorID }) => operatorID === this.currentOperatorId))
      .pipe(untilDestroyed(this))
      .subscribe(_ => this.rerenderEditorForm());
  }

  /**
   * This method captures the change in operator's property via program instead of user updating the
   *  json schema form in the user interface.
   *
   * For instance, when the input doesn't match the new json schema and the UI needs to remove the
   *  invalid fields, this form will capture those events.
   */
  registerOperatorPropertyChangeHandler(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorPropertyChangeStream()
      .pipe(
        filter(_ => this.listeningToChange),
        filter(_ => this.currentOperatorId !== undefined),
        filter(operatorChanged => operatorChanged.operator.operatorID === this.currentOperatorId)
      )
      .pipe(untilDestroyed(this))
      .subscribe(operatorChanged => {
        const { operator } = operatorChanged;
        if (isMacro(operator)) this.replaceMacroProperties(operator.operatorProperties);
        else this.formData = cloneDeep(operator.operatorProperties);
        this.changeDetectorRef.detectChanges();
      });
  }

  registerOnFormChangeHandler(): void {
    this.operatorPropertyChangeStream.pipe(untilDestroyed(this)).subscribe(formData => {
      if (this.currentOperatorId && this.actsAsEditor) {
        this.listeningToChange = false;
        this.typeInferenceOnLambdaFunction(formData);
        this.workflowActionService.setOperatorProperty(this.currentOperatorId, cloneDeep(formData));
        this.listeningToChange = true;
      }
    });
  }

  typeInferenceOnLambdaFunction(formData: any): void {
    if (!this.currentOperatorId?.includes("PythonLambdaFunction")) {
      return;
    }
    const opInputSchema = this.workflowCompilingService.getOperatorInputSchemaMap(this.currentOperatorId);
    if (!opInputSchema) {
      return;
    }
    const firstPortInputSchema = opInputSchema[0];
    if (!firstPortInputSchema) {
      return;
    }
    const schemaMap = new Map(firstPortInputSchema?.map(obj => [obj.attributeName, obj.attributeType]));
    formData.lambdaAttributeUnits.forEach((unit: any, index: number, a: any) => {
      if (unit.attributeName === "Add New Column" && !unit.newAttributeName) a[index].attributeType = "";
      if (schemaMap.has(unit.attributeName)) a[index].attributeType = schemaMap.get(unit.attributeName);
    });
  }

  registerDisableEditorInteractivityHandler(): void {
    this.workflowActionService
      .getWorkflowModificationEnabledStream()
      .pipe(untilDestroyed(this))
      .subscribe(canModify => {
        if (this.currentOperatorId) {
          this.setInteractivity(canModify);
          this.changeDetectorRef.detectChanges();
        }
      });
  }

  /**
   * The loop variables in scope of the operator being edited, or undefined when it is not inside any
   * control block (or not in the graph at all), so that such operators keep today's form exactly.
   */
  private loopVariableNamesInScope(): string[] | undefined {
    if (this.currentOperatorId === undefined) {
      return undefined;
    }
    return loopVariablesInScope(this.workflowActionService.getTexeraGraph(), this.currentOperatorId);
  }

  /**
   * Which fields take a $reference, and which variables they offer, depend on the blocks around the
   * operator and on their Loop Starts' variables, which other operators' links and properties decide. So
   * on every edit that can change them (loopScopeChangeStream, on which ValidationWorkflowService
   * re-validates the operators holding a reference), rebuild the form when the operator's scope is no
   * longer the one it was built with, rather than only when the operator is next opened.
   */
  private registerLoopScopeChangeHandler(): void {
    const graph = this.workflowActionService.getTexeraGraph();
    loopScopeChangeStream(graph)
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        if (
          this.currentOperatorId !== undefined &&
          graph.hasOperator(this.currentOperatorId) &&
          !isEqual(this.loopVariableNamesInScope(), this.loopVariableScope)
        ) {
          this.rerenderEditorForm();
        }
      });
  }

  setFormlyFormBinding(schema: CustomJSONSchema7) {
    var operatorPropertyDiff = this.workflowVersionService.operatorPropertyDiff;
    if (this.currentOperatorId != undefined && operatorPropertyDiff[this.currentOperatorId] != undefined) {
      this.fieldStyleOverride = operatorPropertyDiff[this.currentOperatorId];
    }
    if (this.fieldStyleOverride.has("operatorVersion")) {
      var boundary = this.fieldStyleOverride.get("operatorVersion");
      if (boundary) {
        document.getElementsByClassName("operator-version")[0]?.setAttribute("style", boundary.toString());
      }
    }
    // Read once: the rules describe the whole schema, not one field.
    const conditionalRules = conditionalRequiredRules(this.currentOperatorSchema?.jsonSchema);
    // The loop variables the operator may refer to as $name, when it sits inside a control block;
    // undefined outside every block, where the form keeps today's controls untouched.
    const loopVariableNames = this.loopVariableNamesInScope();
    this.loopVariableScope = loopVariableNames;
    // intercept JsonSchema -> FormlySchema process, adding custom options
    // this requires a one-to-one mapping.
    // for relational custom options, have to do it after FormlySchema is generated.
    const jsonSchemaMapIntercept = (
      mappedField: FormlyFieldConfig,
      mapSource: CustomJSONSchema7
    ): FormlyFieldConfig => {
      // apply the overridden css style if applicable
      mappedField.expressions = {
        "templateOptions.attributes": () => {
          if (
            isDefined(mappedField) &&
            typeof mappedField.key === "string" &&
            this.fieldStyleOverride.has(mappedField.key)
          ) {
            return { style: this.fieldStyleOverride.get(mappedField.key) };
          } else {
            return {};
          }
        },
      };

      // Disable dummy operator for user
      if (mappedField.key === "dummyOperator") {
        mappedField.expressions = {
          ...mappedField.expressions,
          "templateOptions.disabled": () => true,
          "templateOptions.readonly": () => true,
        };
      }

      // Disable dummy property and value fields for user
      if (mappedField.key === "dummyProperty" || mappedField.key === "dummyValue") {
        mappedField.expressions = {
          ...mappedField.expressions,
          "templateOptions.readonly": () => true,
          "templateOptions.disabled": () => true,
        };
      }

      // Disable dummy property list for all operators, except for dummy operator.
      if (mappedField.key === "dummyPropertyList") {
        mappedField.hide = this.currentOperatorSchema?.operatorType !== "Dummy";
        mappedField.expressions = {
          ...mappedField.expressions,
          "templateOptions.disabled": () => true,
          "templateOptions.readonly": () => true,
          "templateOptions.canRemove": () => false,
          "templateOptions.canAdd": () => false,
        };
      }

      setFieldBehavior(mappedField, mapSource, conditionalRules.get(mappedField.key as string));
      if (this.currentOperatorSchema?.operatorType === "Filter" && mappedField.key === "predicates") {
        mappedField.expressions["props.description"] = field =>
          field.model?.length > 1 ? mapSource.description : undefined;
      }

      // The custom widget this property renders as (file picker, model picker, uploaders, dataset
      // selector, code box, drag-reorder list). Extracted to customFormlyFieldType so a later view
      // (the Form View) renders the same control; each field's extra behaviour -- the task-driven
      // hide rules below, the Projection reorder callback -- stays here.
      const customType = customFormlyFieldType({
        key: mappedField.key,
        operatorType: this.currentOperatorSchema?.operatorType,
        description: mapSource?.description,
        currentType: mappedField.type,
      });
      if (customType) {
        mappedField.type = customType;
      }

      // Inside a control block a primitive property may hold a loop-variable reference ("$K"), which the
      // backend binds at run time (issue #8635): render it as a text input that takes "$K" next to plain
      // values, offer the variables the enclosing Loop Starts declare, and warn about a name none declares.
      // Enums and custom widgets keep their controls; `mappedField.type` still equal to the schema type
      // is what tells a plain primitive from a field formly or a widget already resolved otherwise. A
      // field with value rules is a primitive too, on the rules' control (setValueRules above): the text
      // input replaces that control, keeps its rules for every value but a reference, and offers the
      // values they accept next to the variables. A setting the plan is built from, and every field under
      // one (`noLoopVariable`, spread down by inheritNoLoopVariable below), keeps its plain control: the
      // compiler rejects a reference there, so none is offered, and one it already holds is left for the
      // compiler's error to name.
      const loopSchemaType = primitiveSchemaType(mapSource.type);
      if (
        loopVariableNames !== undefined &&
        customType === undefined &&
        loopSchemaType !== undefined &&
        (mappedField.type === loopSchemaType || isDefined(mapSource.valueRules)) &&
        !isDefined(mapSource.enum) &&
        mapSource.noLoopVariable !== true
      ) {
        applyLoopVariableField(mappedField, loopSchemaType, loopVariableNames);
      }

      if (this.currentOperatorSchema?.operatorType === "HuggingFace") {
        applyHuggingFaceFieldBindings(mappedField);
      }

      if (this.currentOperatorSchema?.operatorType === "FileScanOp" && mappedField.key === "outputFileName") {
        mappedField.expressions = {
          ...mappedField.expressions,
          hide: (field: FormlyFieldConfig) => {
            const model = field.model as { extract?: boolean; attributeType?: string } | undefined;
            const attributeType = model?.attributeType;
            return !(
              model?.extract === true ||
              attributeType === "single string" ||
              attributeType === "binary" ||
              attributeType === "large binary"
            );
          },
        };
      }

      // if presetService is ready and operator property allows presets, setup formly field to display presets
      if (
        this.config.env.userPresetEnabled &&
        mapSource["enable-presets"] !== undefined &&
        this.currentOperatorId !== undefined
      ) {
        PresetWrapperComponent.setupFieldConfig(
          mappedField,
          "operator",
          this.workflowActionService.getTexeraGraph().getOperator(this.currentOperatorId).operatorType,
          this.currentOperatorId
        );
      }

      // TODO: we temporarily disable this due to Yjs update causing issues in Formly.

      // if (
      //   this.currentOperatorId !== undefined &&
      //   ["string", "textarea"].includes(mappedField.type as string) &&
      //   (mappedField.key as string) !== "password"
      // ) {
      //   CollabWrapperComponent.setupFieldConfig(
      //     mappedField,
      //     this.workflowActionService.getTexeraGraph().getOperator(this.currentOperatorId).operatorType,
      //     this.currentOperatorId,
      //     mappedField.wrappers?.includes("preset-wrapper")
      //   );
      // }

      if (mappedField.type === "repeat-section-dnd") {
        // type ("repeat-section-dnd") is set by customFormlyFieldType above; the reorder callback
        // is the canvas's own and stays here.
        mappedField.props = {
          ...mappedField.props,
          reorder: () => this.onFormChanges(cloneDeep(this.formData)),
        };
      }

      if (mappedField.validators === undefined) {
        mappedField.validators = {};
        // set show to true, or else the error will only show after the user changes the field
        mappedField.validation = {
          show: true,
        };
      }

      if (isDefined(mapSource.enum)) {
        mappedField.validators.inEnum = {
          expression: (c: AbstractControl) => c.value == null || mapSource.enum?.includes(c.value),
          message: (error: any, field: FormlyFieldConfig) =>
            `"${field.formControl?.value}" is no longer a valid option`,
        };
      }

      // A field the schema marks unique holds a meaning the enclosing list cannot repeat.
      // uniqueItems cannot say this: two hyperparameter rows naming one parameter differ in
      // their other fields, so they are distinct items while still emitting one keyword twice.
      if (mapSource.uniqueAmongRows === true) {
        mappedField.validators.uniqueAmongRows = {
          expression: (control: AbstractControl, field: FormlyFieldConfig) => {
            const rows = field.parent?.parent?.model;
            const key = field.key;
            if (!isDefined(control?.value) || !Array.isArray(rows) || typeof key !== "string") {
              return true;
            }
            return rows.filter(row => isDefined(row) && row[key] === control.value).length <= 1;
          },
          message: (error: any, field: FormlyFieldConfig) =>
            `"${field.formControl?.value}" is already set by another row`,
        };
        // Whether a row repeats another is a property of the whole column, but Angular reruns a
        // validator only on the control that changed. The list as a whole is watched instead, so
        // that a row deleted counts as a change as much as a row edited: the row that resolves a
        // duplicate, by any means, clears the one it left behind, and a row changed onto a
        // parameter another row holds marks that row too.
        mappedField.hooks = {
          ...mappedField.hooks,
          onInit: (field: FormlyFieldConfig) => {
            field.parent?.parent?.formControl?.valueChanges
              .pipe(untilDestroyed(this))
              .subscribe(() =>
                field.parent?.parent?.fieldGroup?.forEach(row =>
                  row.fieldGroup
                    ?.find(sibling => sibling.key === field.key)
                    ?.formControl?.updateValueAndValidity({ emitEvent: false })
                )
              );
          },
        };
      }

      // Add custom validators for attribute type
      if (isDefined(mapSource.attributeTypeRules)) {
        mappedField.validators.checkAttributeType = {
          expression: (control: AbstractControl, field: FormlyFieldConfig) => {
            if (
              !(
                isDefined(this.currentOperatorId) &&
                isDefined(mapSource.attributeTypeRules) &&
                isDefined(mapSource.properties)
              )
            ) {
              return true;
            }

            // A property that takes several columns holds a list of names rather
            // than one, so both shapes are read as a list here and each name is
            // then checked on its own.
            const selectedAttributeNames = (propertyName: string): string[] => {
              const value = control.value[propertyName];
              if (Array.isArray(value)) {
                return value.filter(name => typeof name === "string");
              }
              return typeof value === "string" ? [value] : [];
            };

            const findAttributeType = (propertyName: string, attributeName: string): AttributeType | undefined => {
              if (
                !isDefined(this.currentOperatorId) ||
                !isDefined(mapSource.properties) ||
                !isDefined(mapSource.properties[propertyName])
              ) {
                return undefined;
              }
              const portIndex = (mapSource.properties[propertyName] as CustomJSONSchema7).autofillAttributeOnPort;
              if (!isDefined(portIndex)) {
                return undefined;
              }
              return this.workflowCompilingService.getOperatorInputAttributeType(
                this.currentOperatorId,
                portIndex,
                attributeName
              );
            };

            const checkEnumConstraint = (inputAttributeType: AttributeType, enumConstraint: AttributeTypeEnumRule) => {
              if (!enumConstraint.includes(inputAttributeType)) {
                throw TypeError(`it's expected to be ${enumConstraint.join(" or ")}.`);
              }
            };

            const checkConstConstraint = (
              inputAttributeType: AttributeType,
              constConstraint: AttributeTypeConstRule
            ) => {
              const data = constConstraint?.$data;
              if (!isDefined(data)) {
                return;
              }
              // Every rule written so far compares against a single-column
              // property, so the first name is that property's whole value.
              const dataAttributeName = selectedAttributeNames(data)[0];
              const dataAttributeType = isDefined(dataAttributeName)
                ? findAttributeType(data, dataAttributeName)
                : undefined;
              if (!isDefined(dataAttributeType)) {
                // if data attribute type is not defined, then data attribute is not yet selected. skip validation
                return;
              }
              if (inputAttributeType !== dataAttributeType) {
                throw TypeError(`it's expected to be the same type as '${dataAttributeName}' (${dataAttributeType}).`);
              }
            };

            const checkAllOfConstraint = (
              inputAttributeType: AttributeType,
              allOfConstraint: AttributeTypeAllOfRule
            ) => {
              // traverse through all "if-then" sets in "allOf" constraint
              for (const allOf of allOfConstraint) {
                // Only return false when "if" condition is satisfied but "then" condition is not satisfied
                let ifCondSatisfied = true;
                for (const [ifProp, ifConstraint] of Object.entries(allOf.if)) {
                  // Currently, only support "valEnum" constraint
                  // Find attribute value (not type)
                  const ifAttributeValue = control.value[ifProp];
                  if (!ifConstraint.valEnum?.includes(ifAttributeValue)) {
                    ifCondSatisfied = false;
                    break;
                  }
                }
                // Currently, only support "enum" constraint,
                // add more to the condition if needed
                if (ifCondSatisfied && isDefined(allOf.then.enum)) {
                  try {
                    checkEnumConstraint(inputAttributeType, allOf.then.enum);
                  } catch {
                    // parse if condition to readable string
                    const ifCondStr = Object.entries(allOf.if)
                      .map(([ifProp]) => `'${ifProp}' is ${control.value[ifProp]}`)
                      .join(" and ");
                    throw TypeError(`it's expected to be ${allOf.then.enum?.join(" or ")}, given that ${ifCondStr}`);
                  }
                }
              }
            };

            // Get the type of constrains for each property in AttributeTypeRuleSchema

            const checkConstraint = (propertyName: string, constraint: AttributeTypeRuleSet) => {
              for (const attributeName of selectedAttributeNames(propertyName)) {
                const inputAttributeType = findAttributeType(propertyName, attributeName);

                if (!isDefined(inputAttributeType)) {
                  // when inputAttributeType is undefined, it means the property is not set
                  continue;
                }
                try {
                  if (isDefined(constraint.enum)) {
                    checkEnumConstraint(inputAttributeType, constraint.enum);
                  }

                  if (isDefined(constraint.const)) {
                    checkConstConstraint(inputAttributeType, constraint.const);
                  }
                  if (isDefined(constraint.allOf)) {
                    checkAllOfConstraint(inputAttributeType, constraint.allOf);
                  }
                } catch (err) {
                  // The checks above describe the expectation, and only this loop
                  // knows which of several columns broke it.
                  // @ts-ignore
                  throw TypeError(`The type of '${attributeName}' is ${inputAttributeType}, but ${err.message}`);
                }
              }
            };

            // iterate through all properties in attributeType
            for (const [prop, constraint] of Object.entries(mapSource.attributeTypeRules)) {
              try {
                checkConstraint(prop, constraint);
              } catch (err) {
                if (field.validators === undefined) {
                  field.validators = {};
                }
                // @ts-ignore
                field.validators.checkAttributeType.message = `Warning: ${err.message}`;
                return false;
              }
            }
            return true;
          },
        };
      }

      return mappedField;
    };

    this.formlyFormGroup = new FormGroup({});
    this.formlyOptions = {
      formState: {
        beforeListChange: (list: FormlyFieldConfig) => {
          // Flush a pending value edit before Formly changes this list's indices.
          if (!this.actsAsEditor || !this.currentOperatorId) return;
          let key = list.key;
          for (let parent = list.parent; parent; parent = parent.parent) key = parent.key ?? key;
          if (typeof key === "string" && this.formBindingService.findBinding(this.currentOperatorId, key)?.permissions)
            this.workflowActionService.editorChanging$.next();
        },
      },
    };
    // convert the json schema to formly config, pass a copy because formly mutates the schema object;
    // inside a block, a copy that also marks every field under a setting the plan is built from
    const field = this.formlyJsonschema.toFieldConfig(
      cloneDeep(loopVariableNames === undefined ? schema : inheritNoLoopVariable(schema)),
      { map: jsonSchemaMapIntercept }
    );
    field.hooks = {
      onInit: fieldConfig => {
        if (!this.interactive) {
          fieldConfig?.form?.disable();
        }
      },
    };

    const fields = field.fieldGroup;

    // Expose the property once. Each of its native controls can then grant a parent edit access.
    if (this.actsAsEditor && this.exposeChoosing && this.currentOperatorId && fields) {
      const operatorId = this.currentOperatorId;
      for (const topLevelField of fields) {
        const fieldType = topLevelField.type;
        const isNonFormField = typeof fieldType === "string" && NON_FORM_FIELD_TYPES.has(fieldType);
        if (typeof topLevelField.key === "string" && !isNonFormField) {
          const propertyKey = topLevelField.key;
          topLevelField.props ??= {};
          const read = () => this.formBindingService.findBinding(operatorId, propertyKey);
          topLevelField.props["parameterEditor"] = {
            read,
            write: (permissions: ParameterPermissions) => {
              const binding = read();
              if (binding && this.actsAsEditor && this.workflowActionService.checkWorkflowModificationEnabled()) {
                this.workflowActionService.bundleMacroActions(() =>
                  this.formBindingService.updateBinding(binding.id, { permissions })
                );
              }
            },
          };
          ExposePropertyWrapperComponent.decorate(
            topLevelField,
            () => this.formBindingService.isExposed(operatorId, propertyKey),
            (checked: boolean) => {
              if (this.actsAsEditor && this.workflowActionService.checkWorkflowModificationEnabled())
                this.workflowActionService.bundleMacroActions(() =>
                  this.formBindingService.setExposed(operatorId, propertyKey, checked)
                );
            }
          );
        }
      }
    }

    setFieldDependencies(
      schema,
      fields ?? [],
      this.currentOperatorId
        ? this.workflowCompilingService.getOperatorInputSchemaMap(this.currentOperatorId)
        : undefined
    );
    // not return field.fieldGroup directly because
    // doing so the validator in the field will not be triggered
    this.formlyFields = [field];
  }

  allowModifyOperatorLogic(): void {
    this.setInteractivity(true);
  }

  async confirmModifyOperatorLogic(): Promise<void> {
    if (this.currentOperatorId) {
      try {
        await this.executeWorkflowService.modifyOperatorLogic(this.currentOperatorId);
        this.setInteractivity(false);
      } catch (e) {
        this.notificationService.error((e as Error).message);
      }
    }
  }

  /**
   * Connects the actual y-text structure of this operator's name to the editor's awareness manager.
   */
  connectQuillToText() {
    this.registerQuillBinding();
    const currentOperatorSharedType = this.workflowActionService
      .getTexeraGraph()
      .getSharedOperatorType(<string>this.currentOperatorId);
    if (this.currentOperatorId) {
      if (!currentOperatorSharedType.has("customDisplayName")) {
        currentOperatorSharedType.set("customDisplayName", new Y.Text());
      }
      const ytext = currentOperatorSharedType.get("customDisplayName");
      this.quillBinding = new QuillBinding(
        ytext as Y.Text,
        this.quill,
        this.workflowActionService.getTexeraGraph().getSharedModelAwareness()
      );
    }
  }

  /**
   * Stop editing title and hide the editor.
   */
  disconnectQuillFromText() {
    this.quill.blur();
    this.quillBinding = undefined;
    this.editingTitle = false;
  }

  private registerOperatorDisplayNameChangeHandler(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorDisplayNameChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(({ operatorID, newDisplayName }) => {
        if (operatorID === this.currentOperatorId) this.formTitle = newDisplayName;
      });
  }

  /**
   * Initializes shared text editor.
   * @private
   */
  private registerQuillBinding() {
    // Operator name editor
    const element = document.getElementById("customName") as HTMLElement;
    this.quill = new Quill(element, {
      modules: {
        cursors: true,
        toolbar: false,
        history: {
          // Local undo shouldn't undo changes
          // from remote users
          userOnly: true,
        },
        // Disable newline on enter and instead quit editing
        keyboard: {
          bindings: {
            enter: {
              key: "Enter",
              handler: () => this.disconnectQuillFromText(),
            },
            shift_enter: {
              key: "Enter",
              shiftKey: true,
              handler: () => this.disconnectQuillFromText(),
            },
          },
        },
      },
      formats: [],
      placeholder: "Start collaborating...",
      theme: "snow",
    });
  }
}
