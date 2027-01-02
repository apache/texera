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

import { CdkScrollable } from "@angular/cdk/scrolling";
import { ChangeDetectorRef, Component, ElementRef, HostListener, OnDestroy, OnInit } from "@angular/core";
import { CommonModule, DatePipe } from "@angular/common";
import { AbstractControl, FormArray, FormControl, FormGroup, FormsModule, ReactiveFormsModule } from "@angular/forms";
import { FormlyFieldConfig, FormlyModule } from "@ngx-formly/core";
import { FormlyJsonschema } from "@ngx-formly/core/json-schema";
import { ActivatedRoute, Router } from "@angular/router";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { NzAvatarModule } from "ng-zorro-antd/avatar";
import { NzIconModule } from "ng-zorro-antd/icon";
import { NzButtonModule } from "ng-zorro-antd/button";
import { NzTooltipModule } from "ng-zorro-antd/tooltip";
import { UserIconComponent } from "../../../dashboard/component/user/user-icon/user-icon.component";
import { cloneDeep } from "lodash-es";
import { MarkdownService } from "ngx-markdown";
import { asapScheduler, EMPTY, forkJoin, merge, Observable, Subject } from "rxjs";
import { catchError, concatMap, debounceTime, finalize, observeOn, takeUntil, tap } from "rxjs/operators";

import { CdkDragDrop, DragDropModule } from "@angular/cdk/drag-drop";
import { isLeavingWorkspace, USER_WORKFLOW, workspaceCanvasUrl } from "../../../app-routing.constant";
import { EditableLabelWrapperComponent } from "../../../common/formly/editable-label-wrapper/editable-label-wrapper.component";
import {
  FormRowOverride,
  ROW_OVERRIDE_READER_PROP,
  SUB_FIELD_VIEW_PROP,
  SubFieldView,
} from "../../../common/formly/sub-field-view";
import { FormFieldBinding, Workflow, WorkflowContent } from "../../../common/type/workflow";
import { ComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { ComputingUnitState } from "../../../common/type/computing-unit-connection.interface";
import { unavailableComputingUnitReason } from "../../../common/util/computing-unit.util";
import { DashboardWorkflowComputingUnit } from "../../../common/type/workflow-computing-unit";
import { WorkflowPersistService } from "../../../common/service/workflow-persist/workflow-persist.service";
import { NotificationService } from "../../../common/service/notification/notification.service";
import { UserService } from "../../../common/service/user/user.service";
import { DynamicSchemaService } from "../../service/dynamic-schema/dynamic-schema.service";
import { customFormlyFieldType, CANVAS_ONLY_FORMLY_TYPES, FIELD_OPERATOR_ID_PROP } from "../../util/custom-formly-type";
import { UiUdfParametersSyncService } from "../../service/code-editor/ui-udf-parameters-sync.service";
import type { UiUdfParameter } from "../../service/code-editor/ui-udf-parameters-parser.service";
import { WorkflowCompilingService } from "../../service/compile-workflow/workflow-compiling.service";
import { ExecuteWorkflowService, FORM_DEBOUNCE_TIME_MS } from "../../service/execute-workflow/execute-workflow.service";
import { OperatorMetadataService } from "../../service/operator-metadata/operator-metadata.service";
import { FormBindingService, ResolvedField } from "../../service/form-binding/form-binding.service";
import { WorkflowActionService } from "../../service/workflow-graph/model/workflow-action.service";
import { ValidationWorkflowService } from "../../service/validation/validation-workflow.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { WarehouseService } from "../../../common/service/warehouse/warehouse.service";
import { WorkflowConsoleService } from "../../service/workflow-console/workflow-console.service";
import { WorkflowResultService } from "../../service/workflow-result/workflow-result.service";
import { ResultRestoreService } from "../../service/workflow-result/result-restore.service";
import { PanelResizeService } from "../../service/workflow-result/panel-resize/panel-resize.service";
import { WorkflowWebsocketService } from "../../service/workflow-websocket/workflow-websocket.service";
import { ExecutionState, ExecutionStateInfo, queuedLabel } from "../../types/execute-workflow.interface";
import { OperatorPredicate, Point } from "../../types/workflow-common.interface";
import { ComputingUnitSelectionComponent } from "../power-button/computing-unit-selection.component";
import { PropertyEditorComponent } from "../property-editor/property-editor.component";
import { ResultTableFrameComponent } from "../result-panel/result-table-frame/result-table-frame.component";
import { VisualizationFrameContentComponent } from "../visualization-panel-content/visualization-frame-content.component";
import { WorkflowEditorComponent } from "../workflow-editor/workflow-editor.component";
import { MiniMapComponent } from "../workflow-editor/mini-map/mini-map.component";
import { CoeditorUserIconComponent } from "../menu/coeditor-user-icon/coeditor-user-icon.component";
import { ReadOnlyCardDirective } from "./read-only-card.directive";
import { CoeditorPresenceService } from "../../service/workflow-graph/model/coeditor-presence.service";
import { SAVE_DEBOUNCE_TIME_IN_MS } from "../workspace.component";

/**
 * Input types that take a click, not text. Focusing one is not "typing", so a rebuild that arrives
 * while one has the focus loses nothing and must not be held back (see isTypingInTheForm).
 */
const NON_TEXT_INPUT_TYPES = new Set([
  "checkbox",
  "radio",
  "button",
  "submit",
  "reset",
  "range",
  "color",
  "file",
  "image",
]);

/**
 * One rendered input: the resolved binding plus the operator's own formly field for that property.
 * Building the field from the operator's JSON schema (not guessing from the value) is what gives a
 * file its picker and an attribute its column dropdown.
 */
interface RenderedField {
  resolved: ResolvedField;
  fields: FormlyFieldConfig[];
  form: FormGroup;
  model: Record<string, unknown>;
  /** The operator schema the card was built from, serialized: a compilation that leaves it as it
   *  is has nothing to rebuild for this card. Empty for a broken card. */
  schemaKey: string;
  /** The operator's other properties the card was seeded with, serialized: the context a custom
   *  widget reads to decide what to show (the HuggingFace picker reads `task`). Only a rebuild
   *  re-seeds it, so a change there has to count as a change the card shows. The card's own
   *  property is left out -- that one is compared on its own, and the card's pending edit must not
   *  read as a change. Empty for a broken card. */
  contextKey: string;
  /** An edit the card holds that its debounced write-back has not written to the operator yet. */
  pendingWrite: boolean;
  /** Write the card's value to the operator now, if it differs (what the debounced write-back does);
   *  absent on a read-only card. */
  flushWrite?: () => void;
  /** Take a write another card of the same operator just made, so this card does not read as stale
   *  against it: its model and controls carry the written values, and its baseline and context key
   *  advance with them. Absent on a read-only card. */
  absorbWrite?: (patch: Record<string, unknown>) => void;
}

/** Whether two property values are the same, taking an empty string and an absent value as one (formly's
 *  blank default for a property the operator never had). */
const sameValue = (a: unknown, b: unknown): boolean =>
  JSON.stringify(a === "" ? null : a ?? null) === JSON.stringify(b === "" ? null : b ?? null);

/** One row of the "which results to show" picker: a candidate step and whether it is currently shown. */
interface ResultChoice {
  operatorID: string;
  label: string;
  shown: boolean;
}

/**
 * The Form View: a second way to use a workflow. On top of the title-bar frame and the collapsible
 * read-only workflow preview, this PR renders the inputs an author exposed -- each as its
 * operator's own formly field, so a file property gets the real picker and an attribute a column
 * dropdown -- and writes a filled-in value straight back to its operator, the same edit the canvas
 * makes, with each sub-field of a nested or repeated property renamed and hidden as the author set
 * it up. It also shows the author's instruction above the inputs, and runs the workflow: a Run
 * button (a reader's simplified Run/Stop, sharing the canvas's disable conditions), the
 * computing-unit selector, a run clock and plain-language failure messages. It then shows results
 * underneath -- the final step's output plus the author's chosen view-result steps, each a table, a
 * visualisation, or a compact "no result yet" -- reading the canvas's view-result set and never
 * writing it. A reader can also click a step on the embedded preview to open its property panel
 * read-only: the panel writes nothing to the shared workflow and its content is inert. With write
 * access, an Edit toggle turns the page into in-place authoring: rename an input or its sub-fields,
 * hide a sub-field, reorder inputs by drag, expose a new one by clicking a step (the panel goes
 * live and its writes turn on), remove one, write the instruction, and pick which extra results to
 * feature. A view, not a new object: every graph edit goes through the same shared graph the
 * operator canvas edits, and the form-binding config is local until #8351 shares it.
 */
@UntilDestroy()
@Component({
  selector: "texera-workflow-form",
  templateUrl: "./workflow-form.component.html",
  styleUrls: ["./workflow-form.component.scss"],
  imports: [
    CommonModule,
    FormsModule,
    ReactiveFormsModule,
    FormlyModule,
    DragDropModule,
    NzAvatarModule,
    NzIconModule,
    NzButtonModule,
    NzTooltipModule,
    UserIconComponent,
    ComputingUnitSelectionComponent,
    PropertyEditorComponent,
    ResultTableFrameComponent,
    VisualizationFrameContentComponent,
    WorkflowEditorComponent,
    MiniMapComponent,
    CoeditorUserIconComponent,
    ReadOnlyCardDirective,
  ],
  // The page itself is the scroller (:host is `overflow-y: auto`), so the host is the element that
  // has to tell the CDK it scrolls: a dropdown opened in an input is a CDK overlay whose reposition
  // strategy hears about an inner element's scrolling only from a registered CdkScrollable.
  // Measured unregistered: scrolling the page moved a select 92px and left its open list where it
  // was. The directive has no bindings, the registration is the whole point. (As on the operator
  // panel, a dropdown nz-select builds follows this only with one @angular/cdk in the bundle.)
  hostDirectives: [CdkScrollable],
})
export class WorkflowFormComponent implements OnInit, OnDestroy {
  public wid?: number;
  public workflowName = "";
  public loading = true;
  /** "Saved at …", worded and formatted exactly as on the operator canvas. */
  public autoSaveState = "";
  /** Write access: only then does a filled-in value write back, and only then does the page save. */
  public canEdit = false;
  /** Edit mode: a writer authoring the form in place (rename/hide/reorder/expose/remove inputs,
   *  edit the instruction, pick results). Off, the page is the read-only form a reader sees. */
  public authoring = false;
  /** While authoring, the instruction is edited as raw markdown ("write") or shown rendered
   *  ("preview"); a reader always sees it rendered. */
  public instructionMode: "write" | "preview" = "write";
  /** The results listed under the preview: every candidate step with its shown flag. The name
   *  reaches the result, the eye beside it decides whether it shows -- the author's default for
   *  everyone while editing (saved in the config), the viewer's own page otherwise. */
  public resultChoices: ResultChoice[] = [];
  /** A viewer's own pick of results for this page, once they have hidden or brought one back;
   *  undefined means "the author's default". Kept for the page's lifetime only, and cleared on
   *  entering edit mode so the author edits the real default rather than their own view of it. */
  private viewerResultIds?: Set<string>;

  /** The exposed inputs, resolved against the live graph, and the formly field built for each. */
  private parameters: ResolvedField[] = [];
  public rendered: RenderedField[] = [];
  /** Torn down and replaced whenever the form is rebuilt, so an old field's write-back stops. */
  private formsRebuilt = new Subject<void>();

  /** The author's instruction, rendered above the inputs; the reader always sees it as markdown. */
  public instructionOpen = true;
  public instructionTitle = "";
  public instructionBody = "";
  public instructionPreviewHtml = "";

  /**
   * Milliseconds the current run has been going, counted from the same engine event the operator
   * canvas counts: the engine reports the real elapsed time, and a local 1s timer fills in between
   * reports so the display ticks instead of jumping.
   */
  public executionDuration = 0;
  public executionState: ExecutionState = ExecutionState.Uninitialized;
  public runError = "";
  /** The picked unit's connection state, mirrored from the same stream the operator canvas reads,
   *  so "Connecting" here means exactly what it means there. */
  public computingUnitStatus: ComputingUnitState = ComputingUnitState.NoComputingUnit;
  /** The picked unit itself, kept so Run can be gated on write access to it -- the same gate the
   *  operator canvas applies (a READ/NONE-shared unit can be viewed but not executed on). */
  private selectedUnit: DashboardWorkflowComputingUnit | null = null;
  /** Workflow validity, read from the same validation stream the operator canvas uses, so Run is
   *  disabled ("Invalid" / "Empty") in the same cases. */
  public isWorkflowValid = true;
  public isWorkflowEmpty = false;

  /** The step whose property panel is open for read-only inspection, if any. The panel shows the
   *  operator's own title, so this id is all the page needs to track. */
  public selectedOperatorId?: string;

  /**
   * Which steps' results to show: the author's saved list (`shownResultIds` in the config) or, until
   * the author has chosen, the terminal (final) steps, whose results the engine always materializes;
   * either way kept to steps that still have a result on the canvas. The form NEVER writes the
   * canvas's view-result flags -- it only decides what it itself shows, so a canvas user's
   * result-viewing is unaffected.
   */
  public shownResultIds: string[] = [];
  /** Chart height per result (0 compact / 1 default / 2 tall). Per operator so one does not resize
   *  the others, and in memory only -- a viewing preference, not part of the workflow. */
  private zoomByResult = new Map<string, number>();
  /** The result whose card is full screen, if any. */
  private fullScreenResult?: string;
  /** The collapsible workflow preview: closed until the reader opens it. */
  public workflowOpen = false;
  /** The embedded canvas is built the first time the strip opens, never while collapsed. */
  public workflowEverOpened = false;

  /** Set on teardown so deferred callbacks stop touching a view that is gone. */
  private destroyed = false;
  /** Save requests, each the workflow as it was when the save was asked for. Drained one at a time and
   *  in order (see registerAutoPersist), so two saves can never race each other to the backend; the
   *  last one enqueued is the latest content. */
  private persistQueue = new Subject<Workflow>();
  /** Saves enqueued and not yet finished; the queue is drained when this returns to zero. */
  private queuedSaves = 0;
  /** What to do once the queue has drained (the Canvas switch navigates then): every save enqueued up
   *  to that point, and any enqueued while waiting, has to have completed first. A failed save drops
   *  them, so nobody navigates away from changes that were never stored. */
  private afterDrain: Array<() => void> = [];
  /** An edit has happened since the last snapshot was enqueued. The autosave behind workflowChanged
   *  is debounced, so at the moment the queue drains such an edit may not be queued yet -- and the
   *  hand-over waiting on the drain would leave it to an autosave firing under the other view. Set the moment an edit is
   *  reported (before the debounce), cleared when a snapshot is enqueued (it carries everything up
   *  to then), and checked by the drain, which flushes one more save instead of handing over. */
  private dirtySinceLastEnqueue = false;
  /** A rebuild of the inputs that arrived while the reader was typing, held until the typing ends. */
  private rebuildDeferred = false;
  /** A re-check of that hold is already queued: a burst of keys queues one, not one per key. */
  private flushQueued = false;
  /** Set while this page makes a presentation write, so the write's own announcement does not rebuild
   *  the form under the control that took it (see reflectLocally). */
  private reflectingLocally = false;
  /** The later rows of a repeated section, per input and sub-field path (followerKey): they show the
   *  path's name and hidden state statically and follow the first row's controls, so the rows agree
   *  without a rebuild. Rebuilt with the form (applyFieldOverrides). */
  private followersByPath = new Map<string, FormlyFieldConfig[]>();

  /**
   * Operator positions as loaded, kept only as a fallback: a save writes the live positions
   * from the shared model (a co-editor's drags included), and falls back to this snapshot, then
   * origin, if the live map is ever missing an operator -- so a save never drops an operator's
   * position, and never overwrites a co-editor's move with a stale one.
   */
  private storedPositions: { [operatorID: string]: Point } = {};

  constructor(
    // Public for the template: shows the same live collaborator avatars as the canvas.
    public coeditorPresenceService: CoeditorPresenceService,
    private route: ActivatedRoute,
    private router: Router,
    private workflowActionService: WorkflowActionService,
    private workflowPersistService: WorkflowPersistService,
    private operatorMetadataService: OperatorMetadataService,
    private formBindingService: FormBindingService,
    private executeWorkflowService: ExecuteWorkflowService,
    private workflowResultService: WorkflowResultService,
    private notificationService: NotificationService,
    private userService: UserService,
    private markdownService: MarkdownService,
    private formlyJsonschema: FormlyJsonschema,
    private cdr: ChangeDetectorRef,
    // Injected for its side effect: it fills its map from the operator-add stream, so it has to
    // exist before the workflow loads or every operator arrives unregistered and anything asking
    // for a schema later throws. It also carries the per-instance schema (upstream column names)
    // that turns an attribute box into a dropdown.
    private dynamicSchemaService: DynamicSchemaService,
    // Injected for its side effect: it compiles on graph changes and writes column names into each
    // operator's dynamic schema. Nothing else on this page injects it, so without this line it
    // never runs and an attribute input stays a plain text box.
    private workflowCompilingService: WorkflowCompilingService,
    private computingUnitStatusService: ComputingUnitStatusService,
    private workflowConsoleService: WorkflowConsoleService,
    private workflowWebsocketService: WorkflowWebsocketService,
    private host: ElementRef<HTMLElement>,
    private datePipe: DatePipe,
    // The result table sizes its rows-per-page from this shared panel height. On the operator
    // canvas the docked panel drives it; this page has no such panel, so left at the tiny default
    // every table showed a single row per page. Given a realistic height in ngOnInit instead.
    private panelResizeService: PanelResizeService,
    // Same source the operator canvas reads its "Invalid" / "Empty" states from, so Run is
    // disabled here exactly when it is disabled there.
    private validationWorkflowService: ValidationWorkflowService,
    private config: GuiConfigService,
    private warehouseService: WarehouseService,
    private uiUdfParametersSyncService: UiUdfParametersSyncService,
    private resultRestoreService: ResultRestoreService
  ) {}

  ngOnInit(): void {
    const wid = Number(this.route.snapshot.params.id);
    if (!Number.isFinite(wid)) {
      void this.router.navigate([USER_WORKFLOW]);
      return;
    }
    this.wid = wid;
    // Give the result tables a realistic height to page against, so they show a screenful of rows
    // instead of one. (~7 rows; the card scrolls for the rest.)
    this.panelResizeService.changePanelSize(900, 560);
    // Highlighting is off by default; turning it on is what makes a click on a step select it,
    // which is how a reader opens that step's panel to inspect it (and, later, an author to expose).
    this.workflowActionService.setHighlightingEnabled(true);
    this.load(wid);

    // Selecting a step on the embedded (read-only) canvas opens its property panel read-only. The
    // canvas is not editable, but highlighting still works, so reuse it rather than teach the editor
    // a second click mode.
    this.workflowActionService
      .getJointGraphWrapper()
      .getJointOperatorHighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.syncSelectionFromHighlight();
        // The panel is mounted with [actsAsEditor]="false", so opening a step here never
        // announces "currently editing this operator" on the shared co-editor channel -- a reader
        // inspecting a step is not editing the graph, and broadcasting would print the reader's own
        // name in colour over that operator on everyone else's canvas. Suppressed at the frame (the
        // only place that writes it), not here, so it cannot be re-set after this handler runs.
      });

    // Un-highlighting moves the selection just as highlighting does: clicking empty canvas drops it
    // to none, and dropping one of two shift-selected steps leaves exactly one -- which has to OPEN
    // the panel, since the highlight stream stays silent (nothing was newly highlighted). So both
    // streams run the same rule rather than each testing for its own special case.
    this.workflowActionService
      .getJointGraphWrapper()
      .getJointOperatorUnhighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => this.syncSelectionFromHighlight());

    // And once now: the selection is the canvas's too, handed over rather than rebuilt when the
    // views switch, so a step chosen there is already selected here and no event will say so.
    this.syncSelectionFromHighlight();

    // A result update re-limits what the form shows and re-fits the visualisations. The chart
    // frame is left alone: it redraws in place on its own operator's updates. A per-operator
    // version used to be bumped here to key the frame, rebuilding it on every update: a visualiser
    // that outputs a row per input row (HTML Visualizer, URL Visualizer) sends several updates with
    // a picture over a slow source, and each rebuild was the flicker of #8759.
    this.workflowResultService
      .getResultUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.refreshShownResults();
        // markForCheck, not detectChanges: this fires often during a run, and a synchronous pass
        // can be thrown out of by an unrelated component's NG0100, killing the subscription.
        this.cdr.markForCheck();
        this.later(() => this.fitVisualisations(), 300);
      });

    // What has a result, and what the picker offers, also follows the graph's shape and names: a
    // step deleted, disabled, given a downstream link, or renamed (a co-editor's edit included)
    // changes what shows or what its pill says. Those edits arrive on their own streams; compilation
    // re-reads the config after the structural ones too, but debounced and held while the reader is
    // typing, and a rename reaches no other stream at all, so refresh the two derived collections
    // from them directly, as for the eye below. Only these collections: nothing here rebuilds the inputs.
    const graph = this.workflowActionService.getTexeraGraph();
    merge(
      graph.getOperatorAddStream(),
      graph.getOperatorDeleteStream(),
      graph.getLinkAddStream(),
      graph.getLinkDeleteStream(),
      graph.getDisabledOperatorsChangedStream(),
      graph.getOperatorDisplayNameChangedStream()
    )
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.refreshShownResults();
        this.rebuildResultChoices();
        this.cdr.markForCheck();
      });

    // Turning a step's view-result OFF on the canvas emits no result-update event, so the filter
    // above would miss it and leave a stale card. React to the view-result set changing directly
    // (a co-editor's toggle included), so a de-viewed step drops out here at once.
    graph
      .getViewResultOperatorsChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        // An eye toggled on the canvas changes both what shows (a newly-viewed step) and what the
        // author can pick, so rebuild the picker here too -- otherwise a just-eyed step would not
        // appear as an option (and an un-eyed one would linger) until the next full re-read.
        this.refreshShownResults();
        this.rebuildResultChoices();
        this.cdr.markForCheck();
      });

    // The run clock, reusing the operator canvas's source outright rather than timing anything
    // here: the engine is the only thing that knows when the run really began, so a stopwatch
    // started at the click would drift and would be wrong after a reload.
    // From the service, not from the engine's event directly: that event arrives twice in a whole
    // run, so a timer hung off it never started for a view that mounted in between -- which is what
    // a routed switch between this page and the canvas makes. The service anchors the clock and
    // ticks it, and replays the current value to whoever subscribes.
    this.executeWorkflowService
      .getExecutionDurationStream()
      .pipe(untilDestroyed(this))
      .subscribe(duration => {
        this.executionDuration = duration;
        this.cdr.markForCheck();
      });

    // The run button's state is read from getters, so a change in unit/connection/validity has to
    // repaint the view. markForCheck, not detectChanges: a synchronous pass can be thrown out of by
    // an unrelated component's NG0100, killing the subscription.
    this.computingUnitStatusService
      .getSelectedComputingUnit()
      .pipe(untilDestroyed(this))
      .subscribe(unit => {
        this.selectedUnit = unit;
        this.cdr.markForCheck();
      });
    this.computingUnitStatusService
      .getStatus()
      .pipe(untilDestroyed(this))
      .subscribe(status => {
        this.computingUnitStatus = status;
        this.cdr.markForCheck();
      });
    this.workflowWebsocketService
      .getConnectionStatusStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => this.cdr.markForCheck());
    // Validity from the canvas's own stream, so a broken graph disables Run ("Invalid") here
    // exactly as it does there.
    this.validationWorkflowService
      .getWorkflowValidationErrorStream()
      .pipe(untilDestroyed(this))
      .subscribe(value => {
        this.isWorkflowEmpty = value.workflowEmpty;
        this.isWorkflowValid = Object.keys(value.errors).length === 0;
        this.cdr.markForCheck();
      });

    this.executeWorkflowService
      .getExecutionStateStream()
      .pipe(untilDestroyed(this))
      .subscribe(({ current }) => {
        const wasRunning = this.isRunning;
        this.executionState = current.state;
        // Reconcile the lock with the new state. The execute service flips the lock BEFORE it emits
        // the state (updateWorkflowActionLock runs first in updateExecutionState), so when a run ends
        // the clamp below still saw "running" and locked the graph again; this is where edit mode
        // gets it back. Every other state is a no-op re-application of the same rule.
        this.applyEditability();
        // Clear a stale failure banner the moment any new run starts -- this session's or a
        // co-editor's. onRun() clears it for a run started here, but a co-editor's run moves the
        // shared execution stream to an in-flight state without going through onRun(), so without
        // this the previous failure would linger over their running run.
        if (!wasRunning && this.isRunning) {
          this.runError = "";
        }
        this.showFailureIfAny(current);
        // Fit the charts to their cards once a run has results. Deliberately not on run START: the
        // run repaints operators and a re-fit then zoomed the whole preview down. Deliberately does
        // not open the workflow either -- someone using the form came for the inputs and results.
        if (this.hasResults) {
          this.later(() => this.fitVisualisations(), 400);
        }
        // markForCheck, not detectChanges: this is the one subscription the page cannot afford to
        // lose. A synchronous detectChanges can be thrown out of by an unrelated component's NG0100,
        // which would kill this stream and freeze the Run button on a stale state with no error
        // shown; marking dirty and letting the next pass render avoids that.
        this.cdr.markForCheck();
      });

    // Attribute boxes become dropdowns only after compilation writes the column enums into each
    // operator's dynamic schema -- which lands after these cards were built. Follow the
    // compilation-state stream, a ReplaySubject(1) so a late subscriber (this page is created anew
    // on every Canvas<->Form switch, mid-session) gets the current state at once, and rebuild when
    // it changed something the cards show (see onCompilationChanged). Held, not dropped, while
    // someone is typing (see rebuildFormOrDefer), so it neither throws away a half-entered value
    // under the cursor nor goes missing.
    this.workflowCompilingService
      .getCompilationStateInfoChangedStream()
      .pipe(debounceTime(FORM_DEBOUNCE_TIME_MS), untilDestroyed(this))
      .subscribe(() => this.onCompilationChanged());

    // A Python UDF's code declares its UI parameters (`self.UiParameter(...)`); the parser announces
    // them when the code changes, and the operator property panel's frame writes them onto the
    // operator -- for the operator it shows, and only while it acts as the editor. A parameter added
    // from a Form View card (the ui-udf-parameters widget's Add parameter) changes the code with the
    // panel closed or on another step, so the form writes them then; see writeUiParameters.
    this.uiUdfParametersSyncService.uiParametersChanged$
      .pipe(untilDestroyed(this))
      .subscribe(({ operatorId, parameters }) => {
        this.writeUiParameters(operatorId, parameters);
        this.followUiParameters(operatorId);
      });

    // Exposing or un-exposing a property in the panel changes the definition; the inputs above have
    // to follow at once, which is the whole point of editing them side by side. Today this fires for
    // this client's own edits; once #8351 moves formBinding into the shared model it also fires for
    // a co-editor's -- so, like the compilation path, the rebuild is held while the reader is typing
    // (a remote change would otherwise throw away a half-entered value under the cursor) and runs
    // the moment the typing ends.
    this.workflowActionService.formBindingChanged$.pipe(untilDestroyed(this)).subscribe(() => {
      // A presentation write this page just made (see reflectLocally) is already shown by the
      // control that took it; rebuilding on its own announcement would replace that control
      // mid-click and drop the focus. The announcement still reaches the autosave.
      if (this.reflectingLocally) {
        return;
      }
      this.rebuildFormOrDefer(true);
    });

    // A step renamed (in the live panel, or by a co-editor) changes the "From ..." attribution on
    // every card that belongs to it, and nothing else emits for a rename: no compilation, no config
    // change. Rebuild the inputs from it too, held while the reader is typing like the other two.
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorDisplayNameChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => this.rebuildFormOrDefer(true));
  }

  /**
   * Rebuild the inputs from the config now or, while the reader is typing, hold the rebuild until
   * the focus leaves the text control (onFocusOut). Held rather than dropped: the change that asked
   * for it (a property exposed in the panel, a schema compiled) still has to reach the page, only
   * not under the cursor. Dropping it left an exposed property's card missing until something else
   * happened to rebuild, which read as the tick box doing nothing.
   */
  private rebuildFormOrDefer(detect: boolean): void {
    if (this.isTypingInTheForm()) {
      this.rebuildDeferred = true;
      return;
    }
    this.rebuildDeferred = false;
    this.readConfig();
    if (detect) {
      this.cdr.detectChanges();
    }
  }

  /**
   * focusout fires before the next element takes the focus, so the held rebuild is decided after
   * the current tick: a reader who merely tabbed to another text field keeps it held, anyone else
   * gets it now. The hold is re-checked when that tick fires: the very click that took the focus
   * can be a control whose own change rebuilds at once (the expose tick box), clearing the hold in
   * between, and a stale callback that rebuilt regardless would only rebuild the same cards twice.
   */
  @HostListener("focusout")
  public onFocusOut(): void {
    this.flushHeldRebuild();
  }

  /**
   * A click or a key also ends a hold, because a focus change is not the only thing that does:
   * closing an nz-select leaves the focus in its search box (ng-zorro re-focuses it), so no focusout
   * fires, and a rebuild held while the list was open would have waited for an unrelated event
   * (Copilot on #8839). The same later() re-check as below decides it after the current tick, by
   * when the dropdown has lost its open class.
   *
   * The click is listened for on the document, not on this host. A dropdown's options are drawn in
   * the CDK's overlay container, a sibling of the whole app rather than a descendant of this page,
   * so the click that picks one -- or that picks the option already chosen, which changes no value
   * and moves no focus -- never bubbles through here (Copilot). A click anywhere else ends the hold
   * for the same reason a focusout does: the reader is no longer typing into the card. The handler
   * returns at once unless a rebuild is actually held. Keys stay on the host: what is typed goes
   * into controls this page owns (nz-select keeps its search box in the trigger, not the overlay),
   * and a document-wide key listener would run on every keystroke in the workspace.
   */
  @HostListener("document:click")
  @HostListener("keyup")
  public onInteraction(): void {
    this.flushHeldRebuild();
  }

  private flushHeldRebuild(): void {
    // Typing into a card with a rebuild held is a keyup per character, each asking for this same
    // re-check: one callback per burst, where every keystroke used to queue its own (Copilot).
    if (!this.rebuildDeferred || this.flushQueued) {
      return;
    }
    this.flushQueued = true;
    this.later(() => {
      this.flushQueued = false;
      if (this.rebuildDeferred) {
        this.rebuildFormOrDefer(true);
      }
    }, 0);
  }

  private load(wid: number): void {
    // With the feature off the form does not exist: hand straight to the operator canvas
    // without loading anything, so a request that then fails cannot strand the visitor on
    // an error instead of the page they would have gotten.
    if (!this.config.env.formViewEnabled) {
      void this.router.navigateByUrl(workspaceCanvasUrl(wid), { replaceUrl: true });
      return;
    }
    // Arriving from the operator canvas of this same workflow, which kept its session for us.
    // The graph is already here and already in its co-editing room, so there is nothing to fetch
    // and nothing to rebuild: take the name and access from what is open and settle in.
    if (this.workflowActionService.hasWorkflowOpen(wid)) {
      const metadata = this.workflowActionService.getWorkflowMetadata();
      this.workflowName = metadata.name;
      this.storedPositions = { ...(this.workflowActionService.getWorkflow().content?.operatorPositions ?? {}) };
      this.canEdit = !metadata.readonly;
      this.settleIntoForm();
      // This page and everything on it is new, and the metadata it needs was set by the view that
      // was here before: the stream that carries it does not replay, so say it again now that this
      // page's own subscribers are listening -- after settling in, which is what mounts them.
      // The fields read above are this component's own; the computing unit picker below the form
      // has no such shortcut and would not restore the unit this workflow last ran on.
      this.workflowActionService.republishWorkflowMetadata();
      return;
    }
    this.workflowActionService.resetAsNewWorkflow();
    forkJoin({
      metadata: this.operatorMetadataService.getOperatorMetadata(),
      workflow: this.workflowPersistService.retrieveWorkflow(wid),
    })
      .pipe(untilDestroyed(this))
      .subscribe({
        next: ({ workflow }) => {
          // With the flag on, the form renders for any workflow: default_view only decides
          // which view a workflow lands on by default, not whether the form is reachable
          // (settled on #8011). Gating the form on default_view here would quietly reintroduce
          // a per-workflow switch -- and bounce a later PR's canvas-to-form switch straight
          // back for any canvas-default workflow.
          this.workflowName = workflow.name;
          this.storedPositions = { ...(workflow.content?.operatorPositions ?? {}) };
          this.canEdit = !workflow.readonly;
          this.workflowActionService.setNewSharedModel(wid, this.userService.getCurrentUser());
          this.workflowActionService.reloadWorkflow(workflow);
          this.settleIntoForm();
          // As the operator canvas does on opening a workflow: show the results of the user's
          // latest finished run until the computing unit pushes results of its own.
          this.resultRestoreService.restoreLatestResults();
        },
        // The load can fail for many reasons (no access, a network or server error, the
        // metadata call): a neutral message covers them without claiming it was permissions.
        error: () => {
          this.notificationService.error("Unable to open this workflow.");
          void this.router.navigate([USER_WORKFLOW]);
        },
      });
  }

  /**
   * Surface a failed run. Without this the spinner just stops and the form gives zero feedback --
   * the opposite of what a reader needs. Reads the fields, so it runs after they are built.
   */
  private showFailureIfAny(state: ExecutionStateInfo): void {
    if (state.state !== ExecutionState.Failed) {
      return;
    }
    // A required input left empty is by far the commonest reason a run fails here, and the engine
    // reports it as an opaque "... is not contained in the schema". Answer with the same word the
    // field itself already shows ("required"), so the two messages are consistent -- and it covers
    // every operator, not just this one.
    this.runError = this.hasEmptyRequiredInputs()
      ? "Run failed: please fill in the required fields."
      : this.friendlyRunError(state.errorMessages?.[0]?.message?.trim() ?? "");
  }

  /** What the page does once the workflow is in front of it, whichever way it got there. */
  private settleIntoForm(): void {
    // The run this page arrived on top of. The state stream is a plain Subject and carries no
    // current value, so a page handed a session mid-run hears nothing about it until the run
    // changes state: it showed Run for a workflow that was running, and the lock rule below --
    // which reads `isRunning` -- would have let edit mode unlock a graph mid-run. On the loading
    // path there is nothing in flight and this reads the same Uninitialized it started at.
    const retained = this.executeWorkflowService.getExecutionState();
    this.executionState = retained.state;
    // The workflow is shown, not edited, from here: dragging operators around or deleting them
    // belongs to the operator canvas. Lock now, and keep it locked against anything else that
    // unlocks the graph (clampEditability). The clamp is dropped when this page is destroyed;
    // the lock itself is the canvas's to lift when it takes the session back.
    this.applyEditability();
    this.clampEditability();
    this.refreshSavedState();
    this.later(() => this.adjustWorkflowNameWidth(), 0);
    this.readConfig();
    // After the fields exist: a failure banner asks them whether a required one was left empty.
    // A page handed a session after a failed run would otherwise show no failure at all, while
    // the canvas it came from still showed one.
    this.showFailureIfAny(retained);
    this.registerMetadataRefresh();
    this.registerAutoPersist();
    this.loading = false;
    this.cdr.detectChanges();
  }

  /**
   * Whether this page may hold the graph unlocked: a writer in edit mode, and no run in flight. The
   * run rule is the canvas's own (a run locks the graph until it ends), kept here too so that entering
   * edit mode mid-run cannot undo it. Every other state is locked, so a reader, or a writer merely
   * viewing, cannot change the workflow through this page.
   */
  private mayUnlock(): boolean {
    return this.authoring && this.canEdit && !this.isRunning;
  }

  /**
   * Whether the step panel is live (acting as an editor, tick boxes on, not inert): the same rule as
   * the lock, not edit mode alone. The property frame does not consult the lock before its own
   * writes -- it syncs the operator version on mount, writes the schema defaults ajv fills in, and
   * publishes the "currently editing" marker whenever it acts as an editor -- so a step selected
   * while a run is in flight must mount read-only even in edit mode, and turns live when the run ends.
   */
  public get panelLive(): boolean {
    return this.mayUnlock();
  }

  /** Lock or unlock editing from the current state (see mayUnlock); the one reducer for both directions. */
  private applyEditability(): void {
    if (this.mayUnlock()) {
      this.workflowActionService.enableWorkflowModification();
    } else {
      this.workflowActionService.disableWorkflowModification();
    }
  }

  /**
   * The lock is a root-level flag with writers that know nothing of this page: the execute service
   * unlocks it whenever a run ends (completed, failed, killed, reset), the computing-unit selector
   * unlocks it when it finds no run on the chosen unit, and any future caller may too. Rather than
   * chase each one, clamp at the one place they all report to: whenever the flag turns on while this
   * page must stay locked, turn it off again. In edit mode the canvas rule then stands unchanged:
   * locked while a run is in flight, unlocked once it ends -- the execute service flips the lock
   * before it emits the new state, so that unlock is clamped here (this page still sees "running")
   * and given back by the execution-state handler, which re-applies the rule with the new state.
   *
   * The clamp runs a microtask later (observeOn), never inside the unlocking call: enableWorkflow-
   * Modification emits the flag and only then enables undo/redo, and the stream still has to reach
   * its other subscribers. A disable nested inside that emission would leave undo/redo enabled and
   * later subscribers ending on the stale "true"; run after the call has finished, the disable is the
   * last word and every consumer sees the same locked state. Nothing a user does fits in that gap.
   */
  private clampEditability(): void {
    this.workflowActionService
      .getWorkflowModificationEnabledStream()
      .pipe(observeOn(asapScheduler), untilDestroyed(this))
      .subscribe(enabled => {
        if (enabled && !this.mayUnlock()) {
          this.workflowActionService.disableWorkflowModification();
        }
      });
  }

  // ---------------------------------------------------------------------------
  // Inputs: the exposed properties, rendered as their operators' own fields
  // ---------------------------------------------------------------------------

  /**
   * Whether the reader is mid-way through typing somewhere on this page: the caret is in a control
   * that holds text (a text-like input, a textarea, a select, a content-editable). A tick box, radio
   * or button also takes the focus when clicked but holds no half-entered value, so it is not typing
   * -- a tick box (the step panel's expose boxes, once that panel is live for authoring) is precisely
   * the click that has to rebuild the cards at once, and counting it as typing held that rebuild back.
   */
  private isTypingInTheForm(): boolean {
    const active = document.activeElement as HTMLElement | null;
    if (!active || !this.host.nativeElement.contains(active)) {
      return false;
    }
    // A dropdown (nz-select) keeps the focus on its search box after a pick. That is typing only
    // while the list is open and a filter can be typed; a closed dropdown that merely holds the
    // focus held every rebuild, so a change made elsewhere (the canvas, a co-editor) never showed.
    const dropdown = active.closest(".ant-select");
    if (dropdown) {
      return dropdown.classList.contains("ant-select-open");
    }
    if (active.tagName === "INPUT") {
      return !NON_TEXT_INPUT_TYPES.has((active as HTMLInputElement).type);
    }
    return ["TEXTAREA", "SELECT"].includes(active.tagName) || active.isContentEditable;
  }

  /**
   * The steps a result can come from. The engine compiles only the enabled operators, so a disabled
   * step produces nothing however it is flagged: not offered in the picker, not shown as a result.
   */
  private enabledOperators(): OperatorPredicate[] {
    return this.workflowActionService
      .getTexeraGraph()
      .getAllOperators()
      .filter(op => !(op.isDisabled ?? false));
  }

  /**
   * The picker's candidates: every final step (the engine always materialises it) and every
   * intermediate step with view-result ("the eye") on the canvas. In edit mode a step already on the
   * author's saved list is kept as well, eye or no eye, so the author can take a stale choice off the
   * list; a reader is not offered it, since with no result materialised its pill could never turn on.
   * Reuse the one terminal rule (terminalOperatorIds) rather than a second copy. Disabled steps are
   * not offered at all, listed or not: they are left out of the run, so choosing one could never show
   * anyone anything. The shown flag mirrors shownResultIds, so it reflects the viewer's own choice when
   * they have made one and the author's default otherwise.
   */
  private rebuildResultChoices(): void {
    const config = this.formBindingService.getConfig();
    const viewed = this.workflowActionService.getTexeraGraph().getOperatorsToViewResult();
    const listed = new Set(this.authoring && this.canEdit ? config.shownResultIds ?? [] : []);
    const terminals = new Set(this.terminalOperatorIds());
    const shown = new Set(this.shownResultIds);
    this.resultChoices = this.enabledOperators()
      .filter(op => terminals.has(op.operatorID) || viewed.has(op.operatorID) || listed.has(op.operatorID))
      .map(op => ({
        operatorID: op.operatorID,
        label: this.formBindingService.operatorLabel(op),
        shown: shown.has(op.operatorID),
      }));
  }

  /**
   * Re-read the saved form config and rebuild everything derived from it. An input whose operator
   * has since been deleted is NOT dropped here: resolveFields marks it broken, a reader never sees
   * it (visibleFields), and an author sees it as an empty card with the reason and removes it
   * explicitly. Deleting it silently on entering edit mode would be a config write nobody asked for,
   * and would leave the author guessing where an input went.
   */
  private readConfig(): void {
    const config = this.formBindingService.getConfig();
    this.parameters = this.formBindingService.resolveFields();
    this.instructionTitle = config.instruction?.title ?? "";
    this.instructionBody = config.instruction?.body ?? "";
    this.refreshShownResults();
    this.rebuildResultChoices();
    // Readers always see the instruction rendered; an author sees it rendered only while previewing
    // (otherwise they are editing the raw markdown in the textarea).
    if (!this.authoring || this.instructionMode === "preview") {
      void this.renderInstruction();
    }
    this.buildForm();
  }

  /**
   * Decide which operators' result cards to show. The engine materializes a result for every terminal
   * operator (no enabled downstream) as well as every view-result operator, so a terminal's result is
   * always available. The author's default is the saved list (shownResultIds: exactly those steps, an
   * empty list meaning none) or, until the author has chosen, every terminal step. A viewer who has
   * hidden one on this page sees their own set instead (viewerResultIds), which is never written
   * anywhere. Either way this is a pure display filter that reads the graph and never writes it, so a
   * normal canvas user's result-viewing is unaffected. A step that is neither viewed nor terminal (or
   * was deleted) drops out rather than rendering a stale card.
   */
  private refreshShownResults(): void {
    const graph = this.workflowActionService.getTexeraGraph();
    const viewed = graph.getOperatorsToViewResult();
    // A result exists for an operator that is view-result (the eye) or terminal (no enabled
    // downstream); the engine materializes both (WorkflowCompiler stores terminal operators plus
    // opsToViewResult) -- but only for enabled operators, since a disabled one is left out of the
    // compiled plan. A terminal id comes from terminalOperatorIds (enabled operators only) already; a
    // view-result id keeps its eye while disabled, so it is checked against the enabled set here.
    const terminals = new Set(this.terminalOperatorIds());
    const disabled = new Set(
      graph
        .getAllOperators()
        .filter(op => op.isDisabled ?? false)
        .map(op => op.operatorID)
    );
    const availableOnCanvas = (id: string): boolean => (viewed.has(id) && !disabled.has(id)) || terminals.has(id);
    // The author's default: the saved list when there is one, otherwise the final steps. The
    // downstream hasNonEmptyResult filter drops steps that produced no data.
    const authorsDefault = this.formBindingService.getConfig().shownResultIds ?? [...terminals];
    const wanted = this.viewerResultIds ? [...this.viewerResultIds] : authorsDefault;
    this.shownResultIds = [...new Set(wanted)].filter(availableOnCanvas);
  }

  /** The workflow's terminal operators: enabled operators with no enabled downstream link. Matches the
   *  backend's storage rule (WorkflowCompiler treats out-degree-0 operators of the enabled plan as
   *  terminal and always materializes them), so a disabled link or operator does not mislead this. */
  private terminalOperatorIds(): string[] {
    const graph = this.workflowActionService.getTexeraGraph();
    const hasEnabledDownstream = new Set(graph.getAllEnabledLinks().map(link => link.source.operatorID));
    return graph
      .getAllOperators()
      .filter(op => !(op.isDisabled ?? false) && !hasEnabledDownstream.has(op.operatorID))
      .map(op => op.operatorID);
  }

  /**
   * Build the form from the operators' JSON schemas (FormlyJsonschema), keeping the one field per
   * exposed property. Each input gets its own form keyed by binding id.
   */
  private buildForm(): void {
    // A rebuild ends every card's write-back subscription, so an edit whose debounced write has not
    // fired yet is written now, and the rebuilt card is seeded with it rather than without it.
    this.rendered.forEach(card => card.pendingWrite && card.flushWrite?.());
    this.formsRebuilt.next();
    this.rendered = this.visibleFields
      .map(field => this.renderField(field))
      .filter((r): r is RenderedField => r !== undefined);
  }

  /**
   * A compilation result rebuilds the cards only when it changed something they show: a card's
   * operator schema (the column enums compilation writes into it, which turn an attribute box into a
   * dropdown), the set of inputs (an operator deleted on the canvas makes its card broken), or an
   * operator value a card does not hold (a co-editor's edit; the card's own edit, written back or
   * still on its way, is not that). Most compilations change none of these -- the one a card's own
   * write triggers, for one -- and used to rebuild every card regardless: the controls were redrawn
   * under the reader's eyes, the focus went with them, and a click made in the last moments before
   * the rebuild was lost, since the rebuild cancelled that card's pending write. The canvas's
   * property panel redraws only for a schema change; the form does the same. The result picker and
   * the shown results still follow the graph either way.
   */
  private onCompilationChanged(): void {
    if (this.cardsNeedRebuild()) {
      this.rebuildFormOrDefer(false);
      return;
    }
    this.refreshShownResults();
    this.rebuildResultChoices();
    this.cdr.markForCheck();
  }

  private cardsNeedRebuild(): boolean {
    const fields = this.visibleOf(this.formBindingService.resolveFields());
    const sameInputs =
      fields.length === this.rendered.length &&
      fields.every((field, i) => {
        const shown = this.rendered[i].resolved;
        return field.binding.id === shown.binding.id && (field.brokenReason ?? "") === (shown.brokenReason ?? "");
      });
    if (!sameInputs) {
      return true;
    }
    return this.rendered.some(card => {
      const { binding, brokenReason } = card.resolved;
      if (brokenReason) {
        return false;
      }
      if (this.schemaKeyFor(binding.operatorID) !== card.schemaKey) {
        return true;
      }
      // The widget context the card was seeded with: checked before the pending-write skip below,
      // which is only about the card's own property, and safe to rebuild through because buildForm
      // flushes a pending write first.
      if (this.contextKeyFor(binding.operatorID) !== card.contextKey) {
        return true;
      }
      // The card's own edit is on its way to the operator; the two agree once it is written.
      if (card.pendingWrite) {
        return false;
      }
      // Keyed by the property, not the binding id: a card's model is the operator's properties and
      // the field keeps the property's own key, so that a widget reaching a sibling finds the same
      // keys it does on the panel (see renderField).
      return !sameValue(
        card.model[binding.propertyKey],
        this.formBindingService.readValue(binding.operatorID, binding.propertyKey)
      );
    });
  }

  private schemaKeyFor(operatorID: string): string {
    return JSON.stringify(this.operatorSchemaFor(operatorID) ?? null);
  }

  /**
   * The operator's properties other than the one a card is bound to, as the context key they make
   * (see contextKeyOf). This is the context the card is seeded with (see renderField): a widget
   * reads a sibling to decide what to show, and nothing but a rebuild re-seeds it, so the card goes
   * stale when the canvas or a co-editor changes one.
   */
  private contextKeyFor(operatorID: string): string {
    const graph = this.workflowActionService.getTexeraGraph();
    // getOperator throws for an operator that is gone, so it is only safe behind hasOperator.
    const properties = graph.hasOperator(operatorID) ? graph.getOperator(operatorID)?.operatorProperties ?? {} : {};
    return this.contextKeyOf(operatorID, properties);
  }

  /**
   * The context key `properties` make for a card of this operator: the properties other than those
   * an input is bound to, serialized with the keys sorted at every level, so a rewrite that only
   * reorders them is not a change. Every level, because the shared model updates a nested object
   * key by key and keeps its stored order, so a sibling written in another order reads back
   * reordered.
   */
  private contextKeyOf(operatorID: string, properties: Record<string, unknown>): string {
    // Every property an input is bound to is left out, this card's own and any other card's on the
    // same operator: each is compared against the card that shows it, one by one. Counting them as
    // context too would make one card's edit a change to every other card of that operator, and a
    // form with two inputs from one step would rebuild wholesale on every keystroke's compilation --
    // the churn this PR exists to stop (Copilot).
    const bound = new Set(
      this.parameters.filter(field => field.binding.operatorID === operatorID).map(field => field.binding.propertyKey)
    );
    const byKey = ([a]: [string, unknown], [b]: [string, unknown]) => a.localeCompare(b);
    return JSON.stringify(
      Object.entries(properties)
        .filter(([key]) => !bound.has(key))
        .sort(byKey),
      (_key, value: unknown) =>
        value !== null && typeof value === "object" && !Array.isArray(value)
          ? Object.fromEntries(Object.entries(value as Record<string, unknown>).sort(byKey))
          : value
    );
  }

  /**
   * Write the UI parameters a Python UDF's code declares onto the operator, as the operator
   * property panel's frame does for the operator it shows while it acts as the editor. The frame
   * does that only then, so the form writes when the frame does not: a writer only (a reader's card
   * changes no code, and may not write), not while the step panel shows that very step live (the
   * frame writes then, and the same write twice is churn), and only for an operator still on the
   * graph. The same value the frame writes: the operator's properties with the declared list.
   */
  private writeUiParameters(operatorId: string, parameters: UiUdfParameter[]): void {
    const graph = this.workflowActionService.getTexeraGraph();
    const frameWrites = this.selectedOperatorId === operatorId && this.panelLive;
    if (!this.canEdit || frameWrites || !graph.hasOperator(operatorId)) {
      return;
    }
    this.workflowActionService.setOperatorProperty(operatorId, {
      ...cloneDeep(graph.getOperator(operatorId).operatorProperties),
      uiParameters: cloneDeep(parameters),
    });
  }

  /**
   * Once the declared parameters are written -- by writeUiParameters, or by the step panel's frame
   * for the step it shows live, whose subscription runs after this page's -- the operator has the new
   * rows while this page's card for them still shows the old ones: a card is rebuilt from the
   * compilation result, half a second and a round trip later. A value typed into the card in that
   * window would have gone back with the old rows (the card writes its whole list), dropping the row
   * just declared. So the cards are rebuilt right after the current tick, once every writer has
   * written, when a card shows that operator's parameters; held while the reader is typing, as every
   * rebuild is. The compilation result rebuilds them once more, to the same rows.
   */
  private followUiParameters(operatorId: string): void {
    const shown = this.rendered.some(
      card => card.resolved.binding.operatorID === operatorId && card.resolved.binding.propertyKey === "uiParameters"
    );
    if (!shown) {
      return;
    }
    this.later(() => this.rebuildFormOrDefer(true), 0);
  }

  private renderField(resolved: ResolvedField): RenderedField | undefined {
    const { binding } = resolved;
    // A broken input (its operator gone) has no schema to build a field from. Only an author ever
    // sees it (visibleFields drops it for readers), rendered as an empty card so the author can
    // remove it; a reader never reaches here for one.
    if (resolved.brokenReason) {
      return {
        resolved,
        fields: [],
        form: new FormGroup({}),
        model: {},
        schemaKey: "",
        contextKey: "",
        pendingWrite: false,
      };
    }
    const schema = this.operatorSchemaFor(binding.operatorID);
    if (!schema) {
      return undefined;
    }
    const schemaKey = JSON.stringify(schema);
    const operator = this.workflowActionService.getTexeraGraph().getOperator(binding.operatorID);
    const operatorType = operator?.operatorType;
    const full = this.formlyJsonschema.toFieldConfig(cloneDeep(schema) as never, {
      map: (mapped, source) => {
        // Render the exact custom widget the operator property panel would (file/model/dataset
        // pickers, image/audio uploaders, ...), shared via customFormlyFieldType so an exposed
        // property shows its real control instead of degrading to a text box.
        const customType = customFormlyFieldType({
          key: mapped.key,
          operatorType,
          description: (source as { description?: string })?.description,
          currentType: mapped.type,
        });
        // A canvas-only widget (the code editor) does not work here; an older workflow may already
        // carry one, so leave it to formly's default editable control rather than a widget that
        // cannot function on a form.
        if (customType && !CANVAS_ONLY_FORMLY_TYPES.has(customType)) {
          mapped.type = customType;
        }
        return mapped;
      },
    });
    const source = (full.fieldGroup ?? []).find(child => child.key === binding.propertyKey);
    if (!source) {
      return undefined;
    }

    const field = cloneDeep(source);
    // The schema's own title ("Attributes", "Limit", "File") -- the reader's title when unnamed.
    // Falls back to this, not the lower-camel key ("fileName"), which would read inconsistently.
    const schemaLabel = (source.props?.label as string) || binding.propertyKey;
    // The field keeps the property's own key, as on the operator property panel: a widget that
    // reaches a sibling or itself by key (the HuggingFace picker resets `modelId` and its
    // task-scoped siblings on a task change) must find the same controls and model keys here.
    field.props = {
      ...(field.props ?? {}),
      label: binding.displayName || schemaLabel,
      // The operator the input belongs to rides on the field: nothing is highlighted on the form, so
      // a shared widget that needs its operator (the ui-udf-parameters renderer, adding a declared
      // parameter to the operator's code) reads it here, and the same mark tells it which host it is
      // on where the two must differ (its columns follow the author's overrides here, and keep their
      // fixed headers on the panel).
      [FIELD_OPERATOR_ID_PROP]: binding.operatorID,
    };

    const form = new FormGroup({});
    // The card's model is the operator's properties, as the panel's is: the exposed value, and
    // every other property as context a widget may read or change -- the HuggingFace model picker
    // reads `task` to load the right models and, when the task is changed, resets the task-scoped
    // siblings as it does on the panel. The copy is cloned so nothing reaches through to the real
    // operator; what changes is written back below, as one edit, the way the panel writes.
    const model: Record<string, unknown> = {
      ...cloneDeep(operator?.operatorProperties ?? {}),
      [binding.propertyKey]: cloneDeep(resolved.value),
    };
    // The other properties ride along as plain controls (formly builds only the exposed field), so
    // a widget finds its siblings on the card's form exactly as on the panel's -- the HuggingFace
    // picker writes `task` through its control, which is also what announces the change -- and a
    // control-level write lands in the model, which is what is written back.
    // What the card was built from, kept apart from the live model: the patch is what this card
    // changed since then, not every difference from the operator as it is now. Diffing against the
    // operator would have sent a sibling this card never touched but someone else had changed in
    // the meantime -- the canvas, a co-editor, or another card on the same operator -- putting the
    // stale value back over the newer one (Copilot on #8839). Advanced by every write below.
    let baseline: Record<string, unknown> = cloneDeep(model);
    const schemaKeys = Object.keys((schema as { properties?: Record<string, unknown> }).properties ?? {});
    const siblingKeys = [...new Set([...schemaKeys, ...Object.keys(model)])].filter(key => key !== binding.propertyKey);
    for (const key of siblingKeys) {
      const control = new FormControl(model[key] ?? null);
      control.valueChanges.pipe(takeUntil(this.formsRebuilt), untilDestroyed(this)).subscribe(value => {
        model[key] = value;
      });
      form.addControl(key, control);
    }

    const card: RenderedField = {
      resolved,
      fields: [field],
      form,
      model,
      schemaKey,
      contextKey: this.contextKeyFor(binding.operatorID),
      pendingWrite: false,
    };
    if (this.canEdit) {
      // The card has caught up with a write -- its own, or another card's on the same operator:
      // the baseline, the snapshot the template reads and the context key advance together.
      // Anything else on the operator stays someone else's, and only a rebuild re-seeds the card
      // with it. The context key has to advance too: left at what the card was built from, a
      // sibling the card itself wrote (the HuggingFace picker's `task`) read as a change to its
      // context, and the compilation the write triggers rebuilt the card, recreating the picker
      // and losing the state it keeps per task, so switching back blanked the model as a first
      // visit does, where the panel's picker, which survives, restored it (kunwp1).
      const caughtUp = (patch: Record<string, unknown>) => {
        baseline = { ...baseline, ...cloneDeep(patch) };
        const refreshed = this.parameters.find(p => p.binding.id === binding.id);
        if (refreshed) {
          card.resolved = refreshed;
        }
        card.contextKey = this.contextKeyOf(binding.operatorID, baseline);
      };
      card.flushWrite = () => {
        card.pendingWrite = false;
        // What this card changed since it was built is written back: the bound property, and the
        // siblings a widget changed with it. Formly emits the schema's empty default for the bound
        // control while building it, before any edit; writing that back silently wiped the
        // operator's real value (both views edit one workflow). So the bound property is taken
        // only from a dirtied form, or when it differs without being emptier (some controls set
        // values without marking dirty).
        const isEmpty = (v: unknown) => v === undefined || v === null || v === "";
        // An empty string and an absent property mean the same to an operator, and formly fills a
        // blank for a string the operator never had: neither is a change of the other (sameValue).
        const differs = (key: string) => !sameValue(model[key], baseline[key]);
        const bound = binding.propertyKey;
        const blankBeforeEdit = !form.dirty && isEmpty(model[bound]) && !isEmpty(baseline[bound]);
        const patch = Object.fromEntries(
          Object.keys(model)
            .filter(key => differs(key) && !(key === bound && blankBeforeEdit))
            .map(key => [key, model[key]])
        );
        if (Object.keys(patch).length === 0) {
          return;
        }
        // Write straight onto the operator (the same edit the canvas makes) and refresh this
        // card's snapshot, which the template reads.
        this.formBindingService.writeProperties(binding.operatorID, patch);
        this.parameters = this.formBindingService.resolveFields();
        caughtUp(patch);
        // The operator's other cards take the same write: a picker's task change resets a sibling
        // another card may be bound to, and a card left holding the old value would read as stale
        // to the compilation this write triggers, which rebuilds every card, the picker's included
        // (kunwp1).
        for (const other of this.rendered) {
          if (other !== card && other.resolved.binding.operatorID === binding.operatorID) {
            other.absorbWrite?.(patch);
          }
        }
      };
      // A write another card of this operator made: the model and the controls take the written
      // values without announcing an edit (the card has nothing of its own to send for them), and
      // the card catches up as it does with its own write.
      card.absorbWrite = patch => {
        for (const [key, value] of Object.entries(patch)) {
          model[key] = cloneDeep(value);
          form.get(key)?.setValue(model[key], { emitEvent: false });
        }
        caughtUp(patch);
      };
      // The card holds an unwritten edit from the first change until the debounced write below has
      // run (or a rebuild has flushed it, see buildForm).
      form.valueChanges.pipe(takeUntil(this.formsRebuilt), untilDestroyed(this)).subscribe(() => {
        card.pendingWrite = true;
      });
      form.valueChanges
        .pipe(debounceTime(FORM_DEBOUNCE_TIME_MS), takeUntil(this.formsRebuilt), untilDestroyed(this))
        .subscribe(() => {
          card.flushWrite?.();
          this.cdr.detectChanges();
        });
    } else {
      // A read-only viewer sees the author's values and can run with them, but cannot change them.
      // Disable at the field level, not with form.disable(): formly builds its controls into the
      // form after this, and a FormGroup disabled while still empty does not disable controls added
      // later (it re-enables itself), so the input stayed editable. props.disabled is what formly
      // honours, and it cascades to a nested property's sub-fields. No write-back is wired either.
      field.props = { ...(field.props ?? {}), disabled: true };
    }

    this.applyFieldOverrides(field, binding, schemaLabel);
    return card;
  }

  /**
   * The template for one row of a repeated section. formly's `fieldArray` may be the template
   * object or a function that builds one per row; resolve both so an array property's sub-fields
   * are reachable (treating the function case as a leaf hid them). @internal, exported for tests.
   */
  public static arrayItemOf(node: FormlyFieldConfig): FormlyFieldConfig | undefined {
    const fa = node.fieldArray;
    if (!fa) {
      return undefined;
    }
    if (typeof fa !== "function") {
      return fa;
    }
    try {
      return fa(node);
    } catch {
      // A builder that needs more context than we can give it tells us nothing about the row's
      // shape; better to list no sub-fields than to guess at them.
      return undefined;
    }
  }

  /**
   * The override path for a child field: the parent path joined with the child's key, but array
   * indices are dropped so one override entry covers every row of a repeated section. @internal,
   * exported for tests.
   */
  public static childPath(parent: string, key: unknown): string {
    if (typeof key !== "string" || key === "" || /^\d+$/.test(key)) {
      return parent;
    }
    return parent ? parent + "." + key : key;
  }

  /**
   * Walk the field and its sub-fields, dropping the operator schema's own per-field descriptions
   * (author notes about the operator, not guidance to a form reader) and applying the author's
   * stored per-sub-field overrides (rename, hide), keyed by field path. A repeated section builds
   * its row template on demand, so its builder is wrapped to decorate every row formly ever makes.
   *
   * One set of controls per path: a repeated section's rows all share one override, and a name box
   * and an eye on every row would be that many copies of one control, none following the others.
   * The first row this walk meets for a path carries the controls; later rows show the same name
   * and hidden state statically and follow the controls' edits (followersByPath), so the rows agree
   * without a rebuild. A section whose widget tells its rows apart also gets a per-row reader
   * (props.rowOverrideOf), so each row may carry a name and an eye of its own, stored under
   * `<section path>[<row id>]`. A scalar array's rows are walked as rows, never as the input's
   * root, so the input's own title box appears once, above them.
   */
  private applyFieldOverrides(field: FormlyFieldConfig, binding: FormFieldBinding, schemaLabel: string): void {
    for (const key of [...this.followersByPath.keys()]) {
      if (key.startsWith(binding.id + "/")) {
        this.followersByPath.delete(key);
      }
    }
    const controlsAt = new Set<string>();
    /** Published on the input's own field once the walk has seen every path; see sub-field-view. */
    const subFieldView: Record<string, SubFieldView> = {};
    this.subFieldViewByBinding.set(binding.id, subFieldView);
    const walk = (node: FormlyFieldConfig, path: string, root: boolean): void => {
      // Drop the schema's own description on every field, nested ones included: on this page the
      // one piece of guidance is the help text the form's author writes, rendered once by the card.
      node.props = { ...(node.props ?? {}), description: "" };
      if (root && this.authoring) {
        // Author mode, the input itself: its name is renamed in place by clicking the title, like
        // every nested field. No eye here -- a whole input leaves via Remove, not a hide toggle. The
        // editable label becomes the single title, so formly's own label is cleared to avoid printing
        // it twice. A repeated input has no labelable control of its own, so its title names it as a
        // group instead.
        EditableLabelWrapperComponent.decorate(
          node,
          {
            authoring: true,
            name: binding.displayName ?? "",
            hidden: false,
            fallback: schemaLabel,
            canHide: false,
            group: node.type === "array",
          },
          name => this.onBindingNamed(binding.id, name)
        );
        node.props = { ...(node.props ?? {}), label: "" };
      } else if (root && node.type === "array") {
        // Reader mode, a repeated input: the shared array widget prints its label at the BOTTOM,
        // beside its add button (the canvas panel's convention), while every other widget and the
        // author's editable title sit above. Left alone, the title would jump from above the rows
        // in edit mode to below them on Done. Give it the same static title above instead; the
        // wrapper blanks the widget's own label and names the rows as a group.
        EditableLabelWrapperComponent.decorate(node, {
          authoring: false,
          name: binding.displayName ?? "",
          hidden: false,
          fallback: schemaLabel,
          canHide: false,
          group: true,
        });
      }
      // Apply the author's stored overrides so a reader sees each sub-field renamed and hidden as
      // set up. The root (path "") carries the binding's own displayName, set in renderField.
      if (path) {
        const override = binding.overrides?.[path] ?? {};
        // The schema's own label, read BEFORE the override replaces it: it is the name box's
        // placeholder and tooltip, and what clearing the box yields, since an empty name deletes the
        // override (setFieldOverride).
        const schemaOwnLabel = (node.props?.label as string) || path;
        // What a widget that draws its own chrome has to show for this sub-field, resolved here
        // where the author's decision is, rather than left for the widget to read back out of the
        // fields below (see sub-field-view). The first node met for a path answers for it, as it
        // does for the controls: the rows of a repeated section share one override.
        subFieldView[path] ??= {
          // The author's name only. A widget drawing its own chrome has a name of its own for the
          // part and uses it when the author kept the schema's -- the table's "Type" heading, which
          // the operator property panel shows too, rather than the schema's "Attribute Type".
          label: override.displayName ?? "",
          // An author keeps a hidden sub-field on screen, to bring it back; a reader does not see it.
          shown: this.authoring || override.hidden !== true,
        };
        if (override.displayName) {
          node.props = { ...node.props, label: override.displayName };
        }
        if (this.authoring) {
          // An author edits the sub-field's label where it appears and keeps hidden fields on
          // screen (faded, via the wrapper) so they can be brought back, rather than removed from
          // the DOM as they are for a reader. The first node met for a path carries the controls;
          // any later row of a repeated section shows the same state and follows the controls.
          const carriesControls = !controlsAt.has(path);
          controlsAt.add(path);
          EditableLabelWrapperComponent.decorate(
            node,
            {
              authoring: carriesControls,
              name: override.displayName ?? "",
              hidden: override.hidden === true,
              fallback: schemaOwnLabel,
              group: node.type === "array",
            },
            carriesControls ? name => this.onSubFieldNamed(binding.id, path, name) : undefined,
            carriesControls ? hidden => this.onSubFieldHiddenAt(binding.id, path, hidden) : undefined
          );
          if (!carriesControls) {
            const key = WorkflowFormComponent.followerKey(binding.id, path);
            this.followersByPath.set(key, [...(this.followersByPath.get(key) ?? []), node]);
          }
        } else if (override.hidden) {
          node.hide = true;
          // Hidden means "not shown", not "cleared". Formly 7's resetFieldOnHide extra defaults to
          // true, so a field that renders hidden has its value stripped from the model -- and this
          // card writes the whole nested object back, so that strip would delete the author's pinned
          // value for the hidden sub-field the moment a writer opens the form. Opt this field out so
          // its value survives, matching FormFieldOverride.hidden's contract (the value still
          // applies; it is only hidden).
          node.resetOnHide = false;
        }
      }
      // A section whose widget tells its rows apart (the UDF parameter table, by parameter name)
      // may name and hide each row on its own. The walk below cannot: it keys overrides by path
      // with the row index dropped, so one entry covers every row, and the rows exist only once the
      // widget has built them. So the section gets a reader instead, and the widget asks for each
      // row's override itself and draws the controls (see FormRowOverride).
      if (node.fieldArray) {
        node.props = { ...node.props, [ROW_OVERRIDE_READER_PROP]: this.rowOverrideReader(binding, path) };
      }
      // A repeated section may build its row template on demand, once per row. Decorating the
      // object it returns is pointless -- the next row gets a fresh one. Wrap the builder instead,
      // so every row formly ever creates comes out decorated.
      if (typeof node.fieldArray === "function") {
        const build = node.fieldArray;
        node.fieldArray = (f: FormlyFieldConfig) => {
          const row = build(f);
          // Walk what is INSIDE each row, never the row container itself: the container carries the
          // array property's own name, so decorating it as a root (path "") printed the group title
          // a second time above the rows. Its sub-fields keep their own key paths, the same ones
          // their overrides are stored under.
          const children = row.fieldGroup ?? [];
          if (children.length === 0) {
            // A scalar array (a list of strings): the builder returns a leaf row with no sub-fields,
            // so decorate the row itself -- as a row, not as the input's root, or the input's title
            // box would appear on every row under the one already at the top.
            walk(row, path, false);
          } else {
            // An object row: not walked as a root (that reprints the array's group title), but its
            // own schema description (the items.description) still renders once per row via the
            // field wrapper's nzExtra, so drop just that -- the description-removal the walk does for
            // every other field, minus the title-reprinting root treatment.
            row.props = { ...(row.props ?? {}), description: "" };
          }
          for (const child of children) {
            walk(child, WorkflowFormComponent.childPath(path, child.key), false);
          }
          return row;
        };
        return;
      }
      const arrayItem = WorkflowFormComponent.arrayItemOf(node);
      const children = node.fieldGroup ?? arrayItem?.fieldGroup ?? [];
      for (const child of children) {
        walk(child, WorkflowFormComponent.childPath(path, child.key), false);
      }
      // A scalar array (e.g. a list of strings) has a row template with no sub-fields of its own;
      // decorate it directly (as a row, see above) so its schema description is dropped like every
      // other field's.
      if (arrayItem && !arrayItem.fieldGroup) {
        walk(arrayItem, path, false);
      } else if (arrayItem) {
        // A static object-array template: its sub-fields are walked above, but the template
        // container's own items.description still renders once per row, so drop just that (not
        // walking it as a root, which would reprint the array's group title).
        arrayItem.props = { ...(arrayItem.props ?? {}), description: "" };
      }
    };
    walk(field, "", true);
    // On the input's own field, where a widget drawing its own chrome reads it. Written after the
    // walk so it carries every path, including the ones a repeated section's builder adds.
    // The walk set props on the root before anything else, so there is always an object here.
    field.props = { ...field.props, [SUB_FIELD_VIEW_PROP]: subFieldView };
  }

  /**
   * The sub-field view published on each input's field, kept here so a rename being typed can be
   * written into the very object the field carries (see onSubFieldNamed and sub-field-view).
   */
  private readonly subFieldViewByBinding = new Map<string, Record<string, SubFieldView>>();

  /** Followers are kept per input and path; "/" cannot occur in a binding id (a uuid). */
  private static followerKey(bindingId: string, path: string): string {
    return bindingId + "/" + path;
  }

  private operatorSchemaFor(operatorID: string): object | undefined {
    const graph = this.workflowActionService.getTexeraGraph();
    if (!graph.hasOperator(operatorID)) {
      return undefined;
    }
    try {
      // Prefer the per-instance schema: it carries the upstream column names, so an attribute
      // picker renders as a dropdown of real columns rather than a text box.
      return this.dynamicSchemaService.getDynamicSchema(operatorID).jsonSchema;
    } catch {
      try {
        return this.operatorMetadataService.getOperatorSchema(graph.getOperator(operatorID).operatorType).jsonSchema;
      } catch {
        return undefined;
      }
    }
  }

  /**
   * The inputs a reader is offered. Broken bindings (the operator was deleted, or the property key
   * no longer exists) are left out, since filling one in could not affect a run; an author sees them
   * (below), to repair or remove them.
   */
  public get visibleFields(): ResolvedField[] {
    return this.visibleOf(this.parameters);
  }

  /** A reader never sees a broken input (its operator is gone, so filling it could not affect the run);
   *  an author sees it, to repair or remove it. */
  private visibleOf(fields: ResolvedField[]): ResolvedField[] {
    return this.authoring ? fields : fields.filter(field => !field.brokenReason);
  }

  public trackByRendered(_: number, rendered: RenderedField): string {
    return rendered.resolved.binding.id;
  }

  /** A pill per step: a toggle rebuilds the choices as new objects, and the pressed pill must stay the
   *  same element or the keyboard focus on it is lost. */
  public trackByChoice(_: number, choice: ResultChoice): string {
    return choice.operatorID;
  }

  // ---------------------------------------------------------------------------
  // Results: the final step's output plus the chosen steps', shown under the workflow that produced it
  // ---------------------------------------------------------------------------

  public get hasResults(): boolean {
    return this.shownResultIds.some(id => this.workflowResultService.hasNonEmptyResult(id));
  }

  /**
   * The shown steps (terminal plus chosen) that actually produced a result, so only those get a
   * card. Whether a Python UDF yields a result cannot be known from the graph -- some (a
   * download/publish step) never do -- so a step earns its card at runtime rather than sitting on a
   * permanent "No result yet.".
   */
  public get resultIdsToShow(): string[] {
    return this.shownResultIds.filter(id => this.workflowResultService.hasNonEmptyResult(id));
  }

  /**
   * Whether this step's card leads the Results: it is the selected step, and it has a card to lead
   * with. What the ring marks, on the card and on the step's chip, and what puts the card first
   * (see resultOrder). Read from the selection rather than kept beside it: a copy drifted from it
   * (hiding the selected step's result cleared the lead but not the selection, and its name then
   * read as "already leading" and let the step go instead of bringing the card back).
   */
  public leadsResults(operatorID: string): boolean {
    return this.selectedOperatorId === operatorID && this.resultIdsToShow.includes(operatorID);
  }

  /**
   * Where a card sits among the Results: the selected step's first, the rest in the saved order.
   *
   * The cards are laid out in a column and ordered by this, rather than by their order in the list
   * the template repeats. Moving them in the list moves their DOM, and a chart's srcdoc iframe
   * reloads when it is moved -- the picture comes back, but the zoom, the pan and the legend the
   * reader had set do not, so selecting a step reset a chart they were reading (Copilot on #9334).
   * The cards keep their order in the document, which is also the order they are read in; the one
   * being looked at is named there by its chip's aria-current rather than by its position.
   */
  public resultOrder(operatorID: string): number {
    return this.leadsResults(operatorID) ? -1 : 0;
  }

  /**
   * A result's name, in either mode: a click selects that step, the same selection clicking the step
   * on the preview makes -- through the action service, so co-editors see the ring as they do for a
   * canvas click -- and its card comes to the front, ringed. Two steps with the same name are told
   * apart by which one lights up. Clicking the name of the step already selected lets it go, putting
   * the cards back. Nothing is written either way.
   *
   * A hidden result has no card to bring to the top, so its name does nothing at all: the template
   * marks it unavailable, and this ignores it in case it is reached another way.
   *
   * The preview is left as the reader had it: opening it from here moved the results a third of the
   * page down, out from under the name just clicked (#9033).
   */
  public onChoiceClick(choice: ResultChoice): void {
    if (!choice.shown) {
      return;
    }
    if (this.selectedOperatorId === choice.operatorID) {
      this.closeOperatorPanel();
      return;
    }
    // A step that is already highlighted as part of a multi-select has to be let go first. The
    // wrapper drops an id it is already holding before it gets as far as clearing the others, so
    // shift-selecting two steps on the preview and then clicking one of their names left both of
    // them selected and no card leading -- the click did nothing (Copilot on #9334).
    const highlighted = this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedOperatorIDs();
    if (highlighted.includes(choice.operatorID)) {
      this.workflowActionService.unhighlightOperators(...highlighted);
    }
    this.workflowActionService.highlightOperators(false, choice.operatorID);
  }

  public isTabularResult(operatorID: string): boolean {
    return this.workflowResultService.hasPaginatedResult(operatorID);
  }

  /**
   * Whether this step's visualisation drew something. A visualiser reserves a fixed canvas even
   * when empty, so gating on real content lets an empty result collapse to the compact "No result
   * yet" line instead of a tall blank box. Tables are excluded (they take the tabular branch).
   */
  public vizHasContent(operatorID: string): boolean {
    if (this.isTabularResult(operatorID)) {
      return false;
    }
    const snapshot = this.workflowResultService.getResultService(operatorID)?.getCurrentResultSnapshot();
    return !!snapshot && snapshot.length > 0;
  }

  /** The operator's friendly label for a result card, falling back to its raw id. */
  public resultLabel(operatorID: string): string {
    const operator = this.workflowActionService.getTexeraGraph().getOperator(operatorID);
    return operator ? this.formBindingService.operatorLabel(operator) : operatorID;
  }

  public resultZoom(operatorID: string): number {
    return this.zoomByResult.get(operatorID) ?? 1;
  }

  public zoomResult(operatorID: string, delta: number): void {
    const next = Math.min(2, Math.max(0, this.resultZoom(operatorID) + delta));
    this.zoomByResult.set(operatorID, next);
    // Let the new card height land, then have the chart redraw into it -- growing the frame alone
    // leaves the picture at its old size until something asks it to re-measure.
    this.cdr.detectChanges();
    this.later(() => this.fitVisualisations(), 60);
  }

  public isFullScreen(operatorID: string): boolean {
    return this.fullScreenResult === operatorID;
  }

  /** False on iPhone Safari (no Fullscreen API outside video) or in a frame without
   *  allow="fullscreen"; the button is then left out rather than offered dead. */
  public get canFullScreen(): boolean {
    return !!document.fullscreenEnabled;
  }

  /** The card goes full screen, not its iframe, so it keeps its head (zoom, and the way back). */
  public toggleFullScreen(card: HTMLElement): void {
    // Either request can be refused; the state follows the fullscreenchange event regardless.
    if (document.fullscreenElement === card) {
      document.exitFullscreen().catch(() => {});
    } else {
      card.requestFullscreen().catch(() => {});
    }
  }

  /** Esc and the browser's own controls leave full screen too, so the state follows the document's
   *  event. markForCheck, not detectChanges, so an unrelated NG0100 cannot skip the re-fit below. */
  @HostListener("document:fullscreenchange")
  public onFullScreenChange(): void {
    const element = document.fullscreenElement;
    this.fullScreenResult =
      element instanceof HTMLElement && this.host.nativeElement.contains(element)
        ? element.dataset.resultId
        : undefined;
    this.cdr.markForCheck();
    this.later(() => this.fitVisualisations(), 60);
  }

  /**
   * Scale each visualisation to its card. They render in a same-origin srcdoc iframe at natural
   * size, so we inject a stylesheet to fit the content to the card and fire a resize so chart
   * libraries re-lay out. The operator's output is untouched.
   */
  /* v8 ignore start -- iframe/Plotly DOM fitting; no coverage in jsdom */
  private fitVisualisations(): void {
    const frames = this.host.nativeElement.querySelectorAll<HTMLIFrameElement>(".result-body iframe");
    frames.forEach(frame => {
      const apply = () => {
        try {
          const doc = frame.contentDocument;
          if (!doc?.body) {
            return;
          }
          if (!doc.getElementById("pc-fit")) {
            const style = doc.createElement("style");
            style.id = "pc-fit";
            style.textContent = `
              html, body { margin: 0; padding: 8px; overflow-x: hidden; }
              .js-plotly-plot, .plot-container, .plotly, .svg-container { width: 100% !important; height: 100% !important; }
              img, svg, canvas, video { max-width: 100% !important; height: auto !important; }
              table { max-width: 100%; }
            `;
            doc.head?.appendChild(style);
          }
          const win = frame.contentWindow as (Window & { Plotly?: any }) | null;
          const plots = doc.querySelectorAll<HTMLElement>(".js-plotly-plot");
          if (win?.Plotly?.Plots?.resize && plots.length) {
            plots.forEach(plot => {
              plot.style.width = "100%";
              plot.style.height = "100%";
              try {
                win.Plotly.Plots.resize(plot);
              } catch {
                // A chart mid-render cannot be resized; the next call will catch it.
              }
            });
          }
          win?.dispatchEvent(new Event("resize"));
        } catch {
          // A cross-origin document cannot be styled from here; leave it as it came.
        }
      };
      apply();
      // Re-apply after the iframe (re)loads. Bind once per frame element (guarded by a data flag):
      // a `{ once: true }` listener added on every fit call never fires for an already-loaded frame,
      // so repeated zoom/fit calls would pile up detached listeners. A single persistent listener
      // per frame re-fits on each reload and is torn down with the frame.
      if (!frame.dataset.pcFitBound) {
        frame.dataset.pcFitBound = "1";
        frame.addEventListener("load", apply);
      }
    });
  }
  /* v8 ignore stop */

  // ---------------------------------------------------------------------------
  // Instruction: the author's one piece of guidance, shown as rendered markdown
  // ---------------------------------------------------------------------------

  public get hasInstruction(): boolean {
    return this.instructionBody.trim().length > 0;
  }

  private async renderInstruction(): Promise<void> {
    // Capture the body this render is for: parsing can resolve on a later microtask, and a fresh
    // readConfig() may start another render meanwhile. If the configured body changed while we were
    // parsing, this result is stale -- drop it so the newer render's output stands.
    const body = this.instructionBody;
    const html = body.trim() ? await Promise.resolve(this.markdownService.parse(body)) : "";
    if (body !== this.instructionBody) {
      return;
    }
    this.instructionPreviewHtml = html;
    this.cdr.detectChanges();
  }

  public toggleInstruction(): void {
    this.instructionOpen = !this.instructionOpen;
  }

  // ---------------------------------------------------------------------------
  // Author mode: editing the form in place (write access only). Graph edits go through the same
  // shared graph the operator canvas edits; form-binding edits go through the form-binding config
  // (local until #8351 shares it). Each edit then re-reads the config.
  // ---------------------------------------------------------------------------

  public toggleAuthoring(): void {
    // Entering edit mode needs write access. The Edit button is only rendered for a writer, but the
    // guard belongs here, at the method, so no other caller can put a reader into a mode whose every
    // action writes the shared config. Leaving edit mode is always allowed.
    if (!this.authoring && !this.canEdit) {
      return;
    }
    if (this.authoring) {
      // Leaving: dismiss the step panel BEFORE the frame stops being an editor. The property editor
      // clears the "currently editing" marker it published only while it acts as one (the same gate as
      // the publish), and a remount as a viewer clears nothing -- co-editors would keep seeing this
      // session as editing the step after Done.
      this.closeOperatorPanel();
    }
    this.authoring = !this.authoring;
    if (this.authoring) {
      // An author picks fields off the workflow, so show it.
      this.showWorkflow();
      // In edit mode the eye sets the default for everyone, so the author's own view of the
      // results (if they hid any as a viewer) gives way to that default.
      this.viewerResultIds = undefined;
    } else {
      this.workflowOpen = false;
    }
    // Edit mode is what makes operator properties (and the embedded canvas) editable here.
    this.applyEditability();
    this.readConfig();
  }

  /**
   * Only presentation is editable here (the input's shown name and its help text). Which operator
   * property an input drives is decided by ticking it in the property panel, so there is nothing to
   * type and no way to point an input at a property that does not exist.
   */
  public onEditHelpText(resolved: ResolvedField, value: string): void {
    // Help text is presentation only and does not change which inputs the form has, so it is NOT
    // followed by readConfig: rebuilding the whole form on every keystroke would churn every card
    // (heavy file/model widgets included) and jump the cursor. Like the instruction, it is saved to
    // the config and reflected on the next full re-read. (A binding's shown name is edited through
    // the editable title, not here -- see onBindingNamed.)
    this.reflectLocally(() => this.formBindingService.updateBinding(resolved.binding.id, { helpText: value }));
  }

  /**
   * Take an input off the form. The card goes with it, so the keyboard focus that was on its Remove
   * button is handed to the next card's Remove (else the previous card's, else the Inputs heading)
   * once the list has rebuilt; dropped focus would send a keyboard author back to the top of the page.
   */
  public onRemoveBinding(resolved: ResolvedField): void {
    const at = this.rendered.findIndex(card => card.resolved.binding.id === resolved.binding.id);
    const neighbour = this.rendered[at + 1] ?? this.rendered[at - 1];
    // Re-read once, here (the write's own announcement would rebuild a second time), so the focus
    // hand-off below lands on the one rebuilt list.
    this.reflectLocally(() => this.formBindingService.removeBinding(resolved.binding.id));
    this.readConfig();
    this.later(() => this.focusAfterRemoval(neighbour?.resolved.binding.id), 0);
  }

  private focusAfterRemoval(neighbourId: string | undefined): void {
    const host: HTMLElement = this.host.nativeElement;
    const target =
      (neighbourId ? host.querySelector<HTMLElement>(`.remove[data-binding="${neighbourId}"]`) : null) ??
      host.querySelector<HTMLElement>(".pc-section-head .label");
    target?.focus();
  }

  /** The name a card's controls are announced with: the author's name for the input, else its key. */
  public cardName(card: RenderedField): string {
    return card.resolved.binding.displayName || card.resolved.binding.propertyKey;
  }

  public onDrop(event: CdkDragDrop<unknown>): void {
    this.moveRenderedCard(event.previousIndex, event.currentIndex);
  }

  /**
   * Keyboard counterpart of the drag: the Move up / Move down buttons on an author's card step it
   * one place. CDK drag-drop offers no keyboard path of its own and the drag handle is decorative,
   * so without these a keyboard-only author could not reorder at all.
   */
  public onMoveBinding(card: RenderedField, delta: -1 | 1): void {
    const at = this.rendered.indexOf(card);
    this.moveRenderedCard(at, at + delta);
  }

  /**
   * Move the card at one rendered position onto another. The positions are indices into `rendered`,
   * which can be shorter than the saved fields (a binding whose operator is live but whose schema is
   * momentarily unavailable renders no card), so reordering the saved fields by those raw indices
   * could move the wrong one. Translate both ends to the saved field they name, by binding id, and
   * reorder those. A position off either end, or a card the config no longer holds, moves nothing.
   */
  private moveRenderedCard(fromIndex: number, toIndex: number): void {
    const fields = this.formBindingService.getConfig().fields;
    const movedId = this.rendered[fromIndex]?.resolved.binding.id;
    const targetId = this.rendered[toIndex]?.resolved.binding.id;
    const from = fields.findIndex(f => f.id === movedId);
    const to = fields.findIndex(f => f.id === targetId);
    if (from === -1 || to === -1) {
      return;
    }
    // Re-read once, here: the write's own announcement would rebuild the form a second time.
    this.reflectLocally(() => this.formBindingService.reorder(from, to));
    this.readConfig();
  }

  public onInstructionChange(): void {
    this.formBindingService.updateConfig({
      instruction: { title: this.instructionTitle, body: this.instructionBody },
    });
  }

  public setInstructionMode(mode: "write" | "preview"): void {
    this.instructionMode = mode;
    if (mode === "preview") {
      void this.renderInstruction();
    }
  }

  /**
   * The eye beside a result's name: whether that result shows after a run. Editing, it sets the
   * default everyone gets -- the step joins or leaves the saved list (the first choice starts the
   * list from the final steps, the default until then) and the config is re-read. Otherwise it
   * changes only this viewer's page: nothing is written, so a reader without write access can hide
   * a result they do not care about and bring it back.
   */
  public onToggleResult(choice: ResultChoice): void {
    // Nothing to do about the order here: the card at the front is the selected step's, so hiding
    // that result takes its card away and showing it again brings it back to the front, with the
    // step still selected throughout.
    if (this.authoring && this.canEdit) {
      // Re-read once, here: the write's own announcement would rebuild the form a second time.
      this.reflectLocally(() =>
        this.formBindingService.toggleShownResult(choice.operatorID, this.terminalOperatorIds())
      );
      this.readConfig();
      return;
    }
    const next = new Set(this.shownResultIds);
    if (next.has(choice.operatorID)) {
      next.delete(choice.operatorID);
    } else {
      next.add(choice.operatorID);
    }
    this.viewerResultIds = next;
    this.refreshShownResults();
    this.rebuildResultChoices();
    this.cdr.markForCheck();
  }

  private showWorkflow(): void {
    if (!this.workflowOpen) {
      this.workflowOpen = true;
      this.openWorkflowStrip();
    }
  }

  /**
   * Renaming the input itself, from its own title. Like the help text, a name or a hide flag is
   * presentation only: the wrapper that took the edit already shows it, so the form is NOT rebuilt
   * here. A rebuild would replace the very control the author is on (the name box, the eye) and drop
   * the keyboard focus with it; the stored override is applied on the next full re-read (Done).
   */
  private onBindingNamed(bindingId: string, value: string): void {
    this.reflectLocally(() => this.formBindingService.updateBinding(bindingId, { displayName: value }));
  }

  private onSubFieldNamed(bindingId: string, path: string, value: string): void {
    this.reflectLocally(() => this.formBindingService.setFieldOverride(bindingId, path, { displayName: value }));
    // The later rows of a repeated section show this name statically; keep them in step with the
    // box on the first row, so the rows agree without a rebuild.
    for (const node of this.followersByPath.get(WorkflowFormComponent.followerKey(bindingId, path)) ?? []) {
      node.props = { ...(node.props ?? {}), authorName: value };
    }
    // And the published view, for a widget drawing its own headers: the same object the field
    // carries, so the header follows the typing without a rebuild. An emptied box deletes the
    // override, and the widget falls back to its own name (subFieldLabel).
    const view = this.subFieldViewByBinding.get(bindingId)?.[path];
    if (view !== undefined) {
      this.subFieldViewByBinding.get(bindingId)![path] = { ...view, label: value };
    }
  }

  private onSubFieldHiddenAt(bindingId: string, path: string, hidden: boolean): void {
    this.reflectLocally(() => this.formBindingService.setFieldOverride(bindingId, path, { hidden }));
    for (const node of this.followersByPath.get(WorkflowFormComponent.followerKey(bindingId, path)) ?? []) {
      node.props = { ...(node.props ?? {}), authorHidden: hidden };
    }
  }

  /**
   * How a repeated section's widget reads and writes one row's override (props.rowOverrideOf, see
   * applyFieldOverrides): the row's entry is keyed `<section path>[<row id>]`, beside the per-column
   * ones, and goes through the same writers. While authoring the handle carries the form's own
   * rename and hide writers for that path; a reader gets the stored name and hidden state and
   * nothing to call.
   */
  private rowOverrideReader(binding: FormFieldBinding, sectionPath: string): (rowId: string) => FormRowOverride {
    return (rowId: string) => {
      const rowPath = `${sectionPath}[${rowId}]`;
      const override = binding.overrides?.[rowPath] ?? {};
      return {
        authoring: this.authoring,
        name: override.displayName ?? "",
        hidden: override.hidden === true,
        rename: this.authoring ? (name: string) => this.onSubFieldNamed(binding.id, rowPath, name) : undefined,
        setHidden: this.authoring
          ? (hidden: boolean) => this.onSubFieldHiddenAt(binding.id, rowPath, hidden)
          : undefined,
      };
    };
  }

  /**
   * Make a presentation write (a name, a hide flag, help text, a result pick) without the rebuild
   * its own announcement would trigger. The control that took the edit already shows it, and the
   * announcement (formBindingChanged$) would otherwise rebuild the whole form synchronously inside
   * the click -- the eye is a button, so the typing hold does not cover it -- replacing that control,
   * dropping the keyboard focus and reverting a value typed elsewhere within its write debounce. The
   * announcement still reaches the autosave; only this page's own rebuild is skipped. Structural
   * writes (expose, remove, reorder) rebuild as before, through the announcement or through their
   * caller's own re-read.
   */
  private reflectLocally(write: () => void): void {
    this.reflectingLocally = true;
    try {
      write();
    } finally {
      this.reflectingLocally = false;
    }
  }

  // ---------------------------------------------------------------------------
  // Running the same workflow the canvas runs, through the same execute/kill service. The canvas
  // wraps its run with completion-email options (executeWorkflowWithEmailNotification); this page
  // runs plainly (executeWorkflow), so a form-started run does not send that email.
  // ---------------------------------------------------------------------------

  public get isRunning(): boolean {
    return (
      this.executionState !== ExecutionState.Uninitialized &&
      this.executionState !== ExecutionState.Completed &&
      this.executionState !== ExecutionState.Failed &&
      this.executionState !== ExecutionState.Killed &&
      this.executionState !== ExecutionState.Terminated
    );
  }

  /** The run is waiting for a free slot. Stop still applies, but nothing is computing yet. */
  public get isQueued(): boolean {
    return this.executionState === ExecutionState.Queued;
  }

  /** The note under the run button while the run is queued, with its queue position. */
  public get queuedNote(): string | undefined {
    const queued = queuedLabel(this.executeWorkflowService.getExecutionState());
    if (queued === undefined) {
      return undefined;
    }
    // A unit that is shutting down frees no slot, so don't promise a start.
    return unavailableComputingUnitReason(this.computingUnitStatus) === undefined
      ? `${queued} -- this starts on its own when a slot frees up.`
      : queued;
  }

  /**
   * A run has started and ended, as opposed to never having run. Lets the empty results section say
   * "this run produced nothing" after a completed-but-empty run, instead of the "press Run" hint
   * that wrongly implies nothing has run yet.
   */
  public get hasRunFinished(): boolean {
    return (
      this.executionState === ExecutionState.Completed ||
      this.executionState === ExecutionState.Failed ||
      this.executionState === ExecutionState.Killed ||
      this.executionState === ExecutionState.Terminated
    );
  }

  /**
   * A unit is picked but its socket is still coming up -- the same window the operator canvas shows
   * "Connecting" and disables its run button. Read from the exact condition the canvas uses
   * (menu.component's getRunButtonBehavior), so the two stay in step.
   *
   * Terminal units are excluded: they are not coming back, so runButtonState names them instead.
   */
  public get isConnecting(): boolean {
    return (
      this.computingUnitStatus !== ComputingUnitState.NoComputingUnit &&
      unavailableComputingUnitReason(this.computingUnitStatus) === undefined &&
      !this.workflowWebsocketService.isConnected
    );
  }

  /** The exact condition ExecuteWorkflowService refuses a run on, so the button can say it first
   *  instead of starting nothing and explaining in a toast. */
  public get hasNoWarehouse(): boolean {
    return this.config.env.warehouseEnabled && this.warehouseService.getSelectedWarehouseIdValue() === undefined;
  }

  /** No unit chosen yet: the button names what is missing and stays disabled, because the unit is
   *  picked in the embedded selector -- unlike the canvas, where that button is itself the click
   *  target for creating one. */
  public get hasNoComputingUnit(): boolean {
    return this.computingUnitStatus === ComputingUnitState.NoComputingUnit;
  }

  /** Write access to the chosen unit: the canvas gates execution on this (a READ/NONE-shared unit
   *  can be selected and viewed but not run on), so the form must too, or a reader could execute on
   *  a unit they only have read access to. */
  public get hasUnitWriteAccess(): boolean {
    return this.selectedUnit?.accessPrivilege === "WRITE";
  }

  /**
   * The Run button's label, icon and disabled state. It shares the operator canvas's disable
   * conditions -- an invalid or empty workflow, a unit still connecting, or no unit chosen each
   * disable it and say why -- but deliberately simplifies the execution states a reader needs down
   * to Run and Stop, with no pause/resume: while a run is in flight the button stops (kills) it,
   * otherwise it runs. (The canvas offers Pause/Resume/Submitting and a clickable Connect; a form
   * reader does not, and picks the unit in the embedded selector instead.)
   *
   * A unit that cannot accept work also disables it, named as on the canvas via
   * unavailableComputingUnitReason but with shorter labels. One difference: mid-run the canvas shows
   * "Shutting Down", but here Stop wins while the socket can still deliver it, because Stop is this
   * button's only run control.
   */
  public get runButtonState(): { label: string; icon: string; disabled: boolean } {
    // Connecting is checked before Stop on purpose: if the socket drops mid-run, a "Stop" would
    // send killWorkflow() through a dead socket and do nothing, so a disconnected unit disables the
    // button (as the canvas does) rather than offering a kill that cannot be delivered.
    if (this.isConnecting) {
      return { label: "Connecting", icon: "loading", disabled: true };
    }
    // Stop is shown only while the socket can deliver the kill. A run on a unit that died or
    // vanished mid-run falls through, so a later branch names the problem.
    if (this.isRunning && this.workflowWebsocketService.isConnected) {
      return { label: "Stop", icon: "stop", disabled: false };
    }
    if (!this.isWorkflowValid) {
      return { label: "Invalid", icon: "warning", disabled: true };
    }
    if (this.isWorkflowEmpty) {
      return { label: "Empty", icon: "info-circle", disabled: true };
    }
    // Before the access and warehouse checks: neither can fix a dead unit.
    const unavailableReason = unavailableComputingUnitReason(this.computingUnitStatus);
    if (unavailableReason === "terminating") {
      return { label: "Shutting Down", icon: "loading", disabled: true };
    }
    if (unavailableReason === "unavailable") {
      return { label: "Unavailable", icon: "warning", disabled: true };
    }
    if (this.hasNoComputingUnit) {
      return { label: "Computing Unit", icon: "plus-circle", disabled: true };
    }
    // A unit is chosen and connected, but shared to this reader read-only: the canvas gates
    // execution on write access to the unit, so the form disables Run rather than sending a request
    // that the unit would reject.
    if (!this.hasUnitWriteAccess) {
      return { label: "No access", icon: "lock", disabled: true };
    }
    // Last of the blocked states: picking a warehouse is the only one of them the reader can act
    // on here, so naming it earlier would send a reader without write access to fix the wrong thing.
    if (this.hasNoWarehouse) {
      return { label: "Warehouse", icon: "plus-circle", disabled: true };
    }
    return { label: "Run", icon: "caret-right", disabled: false };
  }

  public onRun(): void {
    if (this.isRunning) {
      this.executeWorkflowService.killWorkflow();
      return;
    }
    // The button is disabled in exactly the states a run cannot start from (invalid/empty workflow,
    // connecting, or no unit), so a stray call here would be a silent no-op.
    if (this.runButtonState.disabled) {
      return;
    }
    this.runError = "";
    // Run as-is, like the canvas -- no client-side "fill everything first" gate (it diverged from
    // the canvas and could not guarantee success anyway). Empty/invalid inputs surface as a real
    // engine error via the execution-state stream (see the Failed handler).
    this.executeWorkflowService.executeWorkflow(this.workflowName);
  }

  /**
   * Turn an engine error into something a reader can act on: raw SQL/jOOQ/Java traces collapse to
   * one plain sentence, a short human message is kept (minus any Java prefix). The full text is
   * always logged for developers.
   */
  private friendlyRunError(raw: string): string {
    if (raw) {
      // eslint-disable-next-line no-console
      console.error("[workflow-form] run failed:", raw);
    }
    const opaque =
      !raw || /\bSQL \[|org\.jooq|org\.apache|org\.postgresql|foreign key|constraint|jdbc|\bat [\w.$]+\(/i.test(raw);
    if (opaque) {
      return "Run failed -- please reload and try again.";
    }
    const cleaned = raw
      .replace(/^[\w.$]+(?:Exception|Error):\s*/, "")
      .replace(/^requirement failed:\s*/i, "")
      .trim();
    return `Run failed: ${cleaned || "please check your inputs and try again."}`;
  }

  /**
   * Whether any exposed input that is required is still empty. Reuses formly's own per-field
   * required validation -- the very thing that renders "This field is required" under the box -- so
   * the run-failure message stays consistent with the field hint.
   */
  private hasEmptyRequiredInputs(): boolean {
    // Specifically a `required` error (a required field left empty), not just any invalid control:
    // a pattern or range failure is a different problem and should not be answered with "fill in the
    // required fields". Walk the control tree for a real required error.
    const hasRequiredError = (control: AbstractControl): boolean => {
      if (control.hasError("required")) {
        return true;
      }
      if (control instanceof FormGroup) {
        return Object.values(control.controls).some(hasRequiredError);
      }
      if (control instanceof FormArray) {
        return control.controls.some(hasRequiredError);
      }
      return false;
    };
    return this.rendered.some(r => hasRequiredError(r.form));
  }

  // ---------------------------------------------------------------------------
  // Inspecting a step: its property panel, opened read-only from the preview
  // ---------------------------------------------------------------------------

  /**
   * Move the panel to whatever the preview currently has highlighted, read-only. Exactly one
   * highlighted step opens the panel for it; none, or a shift-click multi-select, closes it -- with
   * more than one the property editor shows no single operator either, so opening it for whichever
   * step was clicked last would show the wrong settings.
   *
   * Both the highlight and the un-highlight stream run this, because each carries only the ids that
   * changed rather than the selection that resulted: dropping one of two selected steps leaves
   * exactly one and so has to OPEN the panel, yet only the un-highlight stream fires for it.
   */
  private syncSelectionFromHighlight(): void {
    const highlighted = this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedOperatorIDs();
    // A highlighted id can already be gone from the graph -- a co-editor deleting the step emits the
    // un-highlight, and reading it back would open a panel on nothing.
    const graph = this.workflowActionService.getTexeraGraph();
    this.selectedOperatorId =
      highlighted.length === 1 && graph.hasOperator(highlighted[0]) ? highlighted[0] : undefined;
    // The selected step's result leads the Results section while it is selected (resultIdsToShow),
    // so the reader can see what a step produced without scrolling past the others; deselecting
    // (empty canvas, a multi-select, the panel's close button) puts the cards back in their order.
    this.cdr.detectChanges();
  }

  /** Dismiss the panel: the selection is what holds it open, so drop the highlight and the selection. */
  public closeOperatorPanel(): void {
    const wrapper = this.workflowActionService.getJointGraphWrapper();
    // Through the action service rather than the joint wrapper: only the service also publishes the
    // resulting highlight set on the shared awareness channel, so co-editors stop seeing this
    // reader's selection ringed on their own canvas.
    this.workflowActionService.unhighlightOperators(...wrapper.getCurrentHighlightedOperatorIDs());
    // Cleared here too, not left to the un-highlight stream: the wrapper emits nothing for an
    // operator that was not highlighted, and a dismiss has to close the panel regardless.
    this.selectedOperatorId = undefined;
    this.cdr.detectChanges();
  }

  /** Open or close the workflow preview; opening it builds the canvas the first time. */
  public toggleWorkflow(): void {
    this.workflowOpen = !this.workflowOpen;
    if (this.workflowOpen) {
      this.openWorkflowStrip();
    }
  }

  /**
   * Reveal the strip, then build the canvas a frame later (so JointJS measures the strip's
   * real size, not a zero-sized frame that misroutes links), then centre the graph a frame
   * after that so the fit runs against a canvas that exists. The editor keeps its own paper
   * sized via its container ResizeObserver, so nothing more is needed here.
   *
   * Each deferred step rechecks `workflowOpen`: a reader who opens then immediately collapses
   * the strip must not have the children mounted into a now-hidden (0-sized) body -- the
   * embedded mini-map is a fixed-size widget with no resize observer, so mounting it collapsed
   * would leave it blank on the next open.
   */
  private openWorkflowStrip(): void {
    this.later(() => {
      if (!this.workflowOpen) {
        return;
      }
      this.workflowEverOpened = true;
      this.cdr.detectChanges();
      this.later(() => {
        if (this.workflowOpen) {
          this.workflowActionService.getTexeraGraph().triggerCenterEvent();
        }
      });
    });
  }

  /**
   * Size the name field to its text, the way the operator canvas does, so what follows
   * it starts at the same place in both views instead of after a fixed-width box.
   */
  private adjustWorkflowNameWidth(): void {
    const input = this.host.nativeElement.querySelector<HTMLInputElement>("input.wf-name");
    if (!input) {
      return;
    }
    /* v8 ignore start -- font-metrics DOM measuring; jsdom has no layout */
    const probe = document.createElement("span");
    probe.style.visibility = "hidden";
    probe.style.position = "absolute";
    probe.style.whiteSpace = "pre";
    probe.style.font = getComputedStyle(input).font;
    probe.textContent = input.value || input.placeholder;
    document.body.appendChild(probe);
    input.style.width = `${Math.min(probe.offsetWidth + 20, 800)}px`;
    document.body.removeChild(probe);
    /* v8 ignore stop */
  }

  private refreshSavedState(): void {
    const lastModified = this.workflowActionService.getWorkflowMetadata()?.lastModifiedTime;
    this.autoSaveState =
      lastModified === undefined
        ? ""
        : "Saved at " +
          (this.datePipe.transform(
            lastModified,
            "MM/dd/yyyy HH:mm:ss",
            Intl.DateTimeFormat().resolvedOptions().timeZone,
            "en"
          ) ?? "");
  }

  /**
   * Renaming here is the same edit as renaming on the operator canvas: commit the name and
   * save. The title bar itself -- the read-back (normalised) name and its width -- is
   * refreshed from the metadata subscription below, the single place this page's own rename
   * and a co-editor's both flow through.
   */
  public onRenameWorkflow(): void {
    this.workflowActionService.setWorkflowName(this.workflowName);
    this.save();
  }

  /**
   * Keep the title bar in step with the workflow's metadata, exactly as the operator canvas
   * does: a rename or a save -- this page's own or a co-editor's -- refreshes the name, its
   * width, and the "Saved at ..." state from one place, so the two views never drift apart.
   */
  private registerMetadataRefresh(): void {
    this.workflowActionService
      .workflowMetaDataChanged()
      // The same 100ms the operator canvas debounces its title-bar refresh by.
      .pipe(debounceTime(100), untilDestroyed(this))
      .subscribe(() => {
        this.workflowName = this.workflowActionService.getWorkflowMetadata()?.name ?? "";
        this.later(() => this.adjustWorkflowNameWidth(), 0);
        this.refreshSavedState();
      });
  }

  /** Switch to the operator canvas. */
  public openRegularCanvas(): void {
    // Save first and hand over only once the save has completed, so an edit made here cannot be
    // left behind by the view that replaces this one. A save that fails keeps the author here
    // with the error shown, rather than leaving with changes that were never stored. A reader,
    // who has nothing to save, goes straight over.
    this.save(() => this.openCanvasPage());
  }

  /**
   * The hand-over to the operator canvas, apart from the save so the order is testable.
   *
   * A route, not a page load: the two views are views of one open workflow, and reloading threw
   * away everything that made the workflow live -- the shared document, the computing unit
   * connection, the execution state -- only to rebuild it on the other side. This page keeps the
   * session on its way out (see ngOnDestroy) and the canvas attaches to it.
   */
  private openCanvasPage(): void {
    // Reachable without an id: save() runs its callback even for a workflow it declined to save,
    // and this page keeps none when the route carried no usable one (ngOnInit redirects instead).
    // There is no canvas to go to then, and "/user/workflow/undefined" is not a place.
    if (this.wid === undefined) {
      return;
    }
    void this.router.navigateByUrl(workspaceCanvasUrl(this.wid));
  }

  /**
   * Save the same way the operator canvas does. Both views edit one workflow, so the
   * form has to write through the same debounced persist -- otherwise an author's
   * setup, or a value someone filled in, would be gone on the next visit.
   *
   * Saves go out one at a time, in order (persistQueue). Two persists in flight at once can reach
   * the backend out of order, and then the older content wins; with the queue, the save behind the
   * Canvas switch is sent only after an autosave already on its way has completed, and the last
   * one enqueued carries the latest content. The drain is deliberately NOT tied to this component's
   * lifetime: the final save on the way out (ngOnDestroy) has to line up behind an autosave still in
   * flight too, or the older snapshot could commit after it. ngOnDestroy completes the queue, so the
   * drain ends by itself once the last save has gone out; every request is a one-shot HTTP call.
   */
  private registerAutoPersist(): void {
    this.persistQueue
      .pipe(
        concatMap(workflow =>
          this.persistNow(workflow).pipe(
            // A failed save has reported itself; it must not let anyone navigate away from changes
            // that were never stored, so whatever was waiting for the drain is dropped.
            tap({ error: () => (this.afterDrain = []) }),
            // A failed save must not take the queue down with it: the next one still goes out.
            catchError(() => EMPTY),
            // Complete or failed, this save is done. Once nothing is left in the queue, run what was
            // waiting for the drain: by then every save asked for so far, this one and any enqueued
            // behind it while it was in flight, has gone out and come back.
            finalize(() => {
              this.queuedSaves--;
              if (this.queuedSaves === 0) {
                // Hand-over is waiting, but an edit arrived after the last snapshot and its debounced
                // autosave has not fired yet: store it here rather than leave it to fire under the
                // other view. Flush it into
                // the queue first; this drain check runs again once the flush has gone out. (When the
                // flush cannot be enqueued -- save()'s own guards -- fall through as save() itself
                // would: there is nothing left this page can store.)
                if (this.afterDrain.length > 0 && this.dirtySinceLastEnqueue) {
                  this.save();
                }
                if (this.queuedSaves > 0) {
                  return;
                }
                const waiting = this.afterDrain;
                this.afterDrain = [];
                waiting.forEach(run => run());
              }
            })
          )
        )
      )
      // Deliberately no untilDestroyed: the drain must outlive the component (see above) and ends
      // when ngOnDestroy completes the queue.
      // eslint-disable-next-line rxjs-angular/prefer-takeuntil
      .subscribe();
    this.workflowActionService
      .workflowChanged()
      .pipe(
        // Mark the edit before the debounce, so the drain can tell an edit is still waiting in it.
        tap(() => (this.dirtySinceLastEnqueue = true)),
        debounceTime(SAVE_DEBOUNCE_TIME_IN_MS),
        untilDestroyed(this)
      )
      .subscribe(() => this.save());
  }

  /**
   * Save the workflow this page opened, and only that one. The persist endpoint creates a
   * workflow when the payload has no id, so saving whatever the graph holds would spawn
   * stray "Untitled workflow" rows when the page is left before its workflow loaded.
   */
  private save(afterwards?: () => void): void {
    // A read-only viewer can open and run the form (execution is gated on computing-unit access,
    // not workflow access) but must never persist: every such save is a guaranteed 403 that would
    // spam "Could not save" on each debounce. Their inputs are non-editable, so nothing is lost.
    // `afterwards` runs once every queued save has completed -- this one and any asked for while it
    // was in flight -- or at once when there is nothing to save; it does not run when a save fails,
    // so a caller that navigates on it stays put instead.
    if (!this.canEdit) {
      afterwards?.();
      return;
    }
    if (!this.userService.isLogin() || !this.workflowPersistService.isWorkflowPersistEnabled()) {
      afterwards?.();
      return;
    }
    const workflow = this.workflowActionService.getWorkflow();
    if (workflow.wid === undefined || workflow.wid !== this.wid) {
      afterwards?.();
      return;
    }
    // Snapshot now, not when the request's turn comes: on the way out ngOnDestroy clears the graph
    // right after asking for this save, and the queue may only reach it after that.
    const preserved: Workflow = {
      ...workflow,
      content: { ...workflow.content, operatorPositions: this.positionsToSave(workflow.content) },
    };
    if (afterwards) {
      this.afterDrain.push(afterwards);
    }
    // The snapshot above carries everything reported up to now, the debounce included.
    this.dirtySinceLastEnqueue = false;
    this.queuedSaves++;
    this.persistQueue.next(preserved);
  }

  /** One persist of the given snapshot, reporting its outcome; the queue orders them. */
  private persistNow(preserved: Workflow): Observable<Workflow> {
    return this.workflowPersistService.persistWorkflow(preserved).pipe(
      tap({
        // Feed the saved workflow back, exactly as the operator canvas does: this advances
        // lastModifiedTime (and the normalised name), and the metadata subscription then repaints
        // the title bar -- so "Saved at ..." moves past the moment the page opened.
        next: updatedWorkflow => {
          // The page may be gone by the time a queued save returns (the drain outlives it): the graph
          // has been cleared, so there is nothing to repaint and the singleton must not be refilled.
          if (this.destroyed) {
            return;
          }
          // Fed back as it arrives: WorkflowPersistService already relays every response with the
          // page's current name and description, so an edit made while this save was out is not
          // undone here. What is left to apply is the server-owned part, the timestamp above all.
          this.workflowActionService.setWorkflowMetadata(updatedWorkflow);
        },
        // A save that fails silently is the worst thing this page can do: the author walks
        // away believing the form they just built is stored.
        error: () => this.notificationService.error("Could not save. Your latest changes are not stored yet."),
      })
    );
  }

  /**
   * A position for every operator: the live one from the shared model (what a co-editor's drag
   * has set), else the load-time snapshot, else origin. Preferring live saves what is current
   * rather than overwriting moves with a stale copy; the fallbacks keep the guarantee that every
   * operator has a position, since loading throws on one that does not.
   */
  private positionsToSave(content: WorkflowContent): { [operatorID: string]: Point } {
    const positions: { [operatorID: string]: Point } = {};
    for (const operator of content.operators) {
      positions[operator.operatorID] = content.operatorPositions?.[operator.operatorID] ??
        this.storedPositions[operator.operatorID] ?? { x: 0, y: 0 };
    }
    return positions;
  }

  /**
   * Run after the current frame (or a delay), unless the page is gone by then: these callbacks
   * touch the view, and detectChanges on a destroyed view throws -- reachable by navigating away
   * while the name field is waiting to be measured, or the preview canvas to be built.
   */
  private later(fn: () => void, delayMs?: number): void {
    const run = () => {
      if (!this.destroyed) {
        fn();
      }
    };
    if (delayMs === undefined) {
      requestAnimationFrame(run);
    } else {
      setTimeout(run, delayMs);
    }
  }

  /**
   * The browser is leaving this document: save, and change nothing else.
   *
   * Leaving the document -- a refresh, a closed tab, a URL typed over this one; the canvas switch
   * used to be one, and routes now -- fires this, and the browser may keep this document in its
   * back/forward cache rather than discarding it. Coming back restores the JavaScript state as it
   * was left, and nothing re-runs, so anything torn down here would stay torn down on a page that
   * looks live. A document that really is discarded takes its websockets and its graph with it, so
   * there is nothing to tear down on the way out either way.
   */
  @HostListener("window:beforeunload")
  onBeforeUnload(): void {
    // The queue is deliberately left open: a document restored from the cache goes on using it.
    this.save();
  }

  /**
   * Tear down exactly what the operator canvas tears down: both views drive the same
   * singleton services, so anything left bound here follows the user to the next page
   * (the symptom was a frozen canvas after a visit -- the old shared model still attached).
   * On the way out, save once more so a last edit is not lost.
   */
  ngOnDestroy(): void {
    this.destroyed = true;
    // The final save joins the queue behind anything still in flight, then the queue is closed: the
    // drain (not tied to this component) sends what is left in order and ends by itself.
    this.save();
    this.persistQueue.complete();
    // Kept when this workflow's own operator canvas is taking over: that is a hand-over, not a
    // departure, and rebuilding all of it on the other side is the cost this avoids.
    if (isLeavingWorkspace(this.router, this.workflowActionService.getOpenWorkflowId())) {
      this.workflowActionService.clearWorkflow();
      this.computingUnitStatusService.disconnect();
      this.executeWorkflowService.resetExecutionAndWorkers();
      this.workflowConsoleService.clearConsoleMessages();
      this.workflowResultService.clearResults();
      // As the canvas does: the heat-map view goes with the metrics behind it, and only on a
      // real departure -- on a hand-over the arriving view has already restored the overlay.
      this.workflowActionService.getJointGraphWrapper().setHeatmapView(null);
    }
  }
}
