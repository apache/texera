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

import { AfterViewInit, ChangeDetectorRef, Component, ElementRef, Input, OnDestroy, OnInit } from "@angular/core";
import { combineLatest, fromEvent, merge, of, Subject } from "rxjs";
import { NzModalCommentBoxComponent } from "./comment-box-modal/nz-modal-comment-box.component";
import { NzModalRef, NzModalService } from "ng-zorro-antd/modal";
import { DragDropService } from "../../service/drag-drop/drag-drop.service";
import { DynamicSchemaService } from "../../service/dynamic-schema/dynamic-schema.service";
import { ExecuteWorkflowService } from "../../service/execute-workflow/execute-workflow.service";
import {
  fromJointGraphCellEvent,
  fromJointPaperEvent,
  JointUIService,
  linkPathStrokeColor,
} from "../../service/joint-ui/joint-ui.service";
import { Validation, ValidationWorkflowService } from "../../service/validation/validation-workflow.service";
import { WorkflowActionService } from "../../service/workflow-graph/model/workflow-action.service";
import { WorkflowStatusService } from "../../service/workflow-status/workflow-status.service";
import {
  formatMetricForView,
  HeatmapView,
  heatmapViewTitle,
  normalizeScores,
  rawMetricForView,
} from "../../service/heatmap/heatmap-scoring";
import { ExecutionState, OperatorState } from "../../types/execute-workflow.interface";
import { LogicalPort, OperatorLink, OperatorPredicate, Point } from "../../types/workflow-common.interface";
import { isDefined } from "../../../common/util/predicate";
import { auditTime, filter, map, switchMap, takeUntil, withLatestFrom } from "rxjs/operators";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { UndoRedoService } from "../../service/undo-redo/undo-redo.service";
import { WorkflowVersionService } from "../../../dashboard/service/user/workflow-version/workflow-version.service";
import { OperatorMenuService } from "../../service/operator-menu/operator-menu.service";
import { NzContextMenuService, NzDropdownMenuComponent } from "ng-zorro-antd/dropdown";
import { ActivatedRoute, Router } from "@angular/router";
import * as _ from "lodash";
import * as joint from "jointjs";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { line, curveCatmullRomClosed } from "d3-shape";
import concaveman from "concaveman";
import { AgentService, IndexedTuple, OperatorExecutionSummary } from "../../service/agent/agent.service";
import type { WebOutputMode } from "../../types/execute-workflow.interface";
import {
  OperatorRecommendation,
  OperatorRecommendationService,
} from "../../service/operator-recommendation/operator-recommendation.service";
import { NzNoAnimationDirective } from "ng-zorro-antd/core/animation";
import { ContextMenuComponent } from "./context-menu/context-menu/context-menu.component";
import { NgFor, NgIf } from "@angular/common";
import { AgentInteractionComponent } from "../agent/agent-interaction/agent-interaction.component";
import { HeatmapLegendComponent } from "../heatmap-legend/heatmap-legend.component";
import { OperatorResultPreviewComponent } from "./operator-result-preview/operator-result-preview.component";
import { PinnedResultWindowComponent } from "./pinned-result-window/pinned-result-window.component";
import { JupyterPanelService } from "../../service/jupyter-panel/jupyter-panel.service";

// jointjs interactive options for enabling and disabling interactivity
// https://resources.jointjs.com/docs/jointjs/v3.2/joint.html#dia.Paper.prototype.options.interactive
const defaultInteractiveOption = { vertexAdd: false, labelMove: false };
const disableInteractiveOption = {
  linkMove: false,
  labelMove: false,
  arrowheadMove: false,
  vertexMove: false,
  vertexAdd: false,
  vertexRemove: false,
  elementMove: false, // TODO: This is only a temporary change, will introduce another level of disable option.
  addLinkFromMagnet: false,
};

export const MAIN_CANVAS = {
  xMin: -960,
  xMax: 2688, // xMin * 2.8
  yMin: -540,
  yMax: 1512, // yMin * 2.8
};

/** How long the pointer rests on an operator before its result card opens. */
export const RESULT_PREVIEW_DELAY_MS = 500;
/** How long the card stays after the pointer leaves, so the pointer can move into it. */
export const RESULT_PREVIEW_HIDE_MS = 200;
/** The height of a pinned window's header, where the line from its operator comes in. */
export const PINNED_HEADER_HEIGHT = 30;

/** Whether a mouse button is down. JointJS hands over a jQuery event, which keeps the DOM one inside. */
function isButtonHeld(evt: unknown): boolean {
  const event = evt as { buttons?: number; originalEvent?: { buttons?: number } };
  return (event.originalEvent?.buttons ?? event.buttons ?? 0) !== 0;
}

/**
 * WorkflowEditorComponent is the component for the main workflow editor part of the UI.
 *
 * This component is bound with the JointJS paper. JointJS handles the operations of the main workflow.
 * The JointJS UI events are wrapped into observables and exposed to other components / services.
 *
 * See JointJS documentation for the list of events that can be captured on the JointJS paper view.
 * https://resources.jointjs.com/docs/jointjs/v2.0/joint.html#dia.Paper.events
 *
 * @author Zuozhi Wang
 * @author Henry Chen
 *
 */
@UntilDestroy()
@Component({
  selector: "texera-workflow-editor",
  templateUrl: "workflow-editor.component.html",
  styleUrls: ["workflow-editor.component.scss"],
  imports: [
    NzDropdownMenuComponent,
    NzNoAnimationDirective,
    ContextMenuComponent,
    NgIf,
    AgentInteractionComponent,
    HeatmapLegendComponent,
    OperatorResultPreviewComponent,
    PinnedResultWindowComponent,
    NgFor,
  ],
})
export class WorkflowEditorComponent implements OnInit, AfterViewInit, OnDestroy {
  editor!: HTMLElement;
  editorWrapper!: HTMLElement;
  paper!: joint.dia.Paper;
  /** One bound reference, so the listener that is added is the one that can be removed. */
  private readonly keyboardActionListener = (event: KeyboardEvent) => this._handleKeyboardAction(event);
  // Heat-map hover tooltip (shown while the Performance overlay is on). Null when hidden.
  public heatmapTooltip: {
    x: number;
    y: number;
    title: string;
    metricLabel: string;
    heatLabel: string;
  } | null = null;
  // The hovered operator's result preview, and where to show it. Null when hidden.
  public resultPreview: { operatorId: string; x: number; y: number } | null = null;
  // Results pinned beside their operators, each with how far it was dragged from its spot.
  public pinnedResults: { operatorId: string; dx: number; dy: number }[] = [];
  private previewShowTimer?: ReturnType<typeof setTimeout>;
  // The operator previewShowTimer opens the card for.
  private previewPendingOperatorId?: string;
  private previewHideTimer?: ReturnType<typeof setTimeout>;
  private paperInteractive: boolean = true;
  // Keeps the paper sized to its OWN container (not just the window) and rebuilds cell geometry
  // when the container goes 0 -> real size. Needed by embedded previews like the Form View strip,
  // which toggles this editor's container via display:none.
  private paperResizeObserver?: ResizeObserver;

  /**
   * Set by a view that shows the graph but must never re-shape it. Separate from the
   * workflow-modification lock (which also gates property editing, so reusing that alone would
   * disable the property panel a later authoring mode needs). It locks the paper's own
   * interactions -- dragging, linking, and the keyboard delete/cut/port commands -- and is passed on
   * to the right-click menu, whose re-shaping commands otherwise follow the modification lock alone:
   * the Form View's edit mode re-enables modification for the property panel, and without the
   * hand-off the preview's menu would cut, paste and delete again.
   */
  @Input() structureLocked = false;

  private get interactive(): boolean {
    return this.paperInteractive && !this.structureLocked;
  }
  private _onProcessKeyboardActionObservable: Subject<void> = new Subject();
  private wrapper;
  private currentOpenedOperatorID: string | null = null;
  private removeButton!: new () => joint.linkTools.Button;
  private breakpointButton!: new () => joint.linkTools.Button;

  // Chat popover state (operator chat button)
  public chatPopoverOperator: {
    operatorId: string;
    displayName: string;
    position: { x: number; y: number };
  } | null = null;

  // Ambient operator recommender state (apache/texera#5240). Holds the faded
  // next-operator suggestions anchored beside the free output port they were
  // requested for; null when nothing is being suggested.
  public nextOperatorSuggestion: {
    operatorId: string;
    sourceOutputPortID: string;
    position: { x: number; y: number };
    recommendations: OperatorRecommendation[];
  } | null = null;
  private readonly repositionNextOperatorSuggestion$ = new Subject<void>();
  // Drives every suggestion request; `null` cancels whatever is in flight.
  private readonly nextOperatorSuggestionRequest$ = new Subject<{
    operator: OperatorPredicate;
    sourceOutputPortID: string;
  } | null>();

  // Screen-pixel gap between the operator's right edge and the suggestion chips.
  private static readonly NEXT_OPERATOR_SUGGESTION_GAP_X = 20;
  // Screen-pixel drop below the operator box, clearing the display-name text.
  private static readonly CHAT_POPOVER_GAP_Y = 40;

  // Cached agent result summaries for port label display

  constructor(
    private workflowActionService: WorkflowActionService,
    private dynamicSchemaService: DynamicSchemaService,
    private dragDropService: DragDropService,
    private validationWorkflowService: ValidationWorkflowService,
    private jointUIService: JointUIService,
    private workflowStatusService: WorkflowStatusService,
    private executeWorkflowService: ExecuteWorkflowService,
    private nzModalService: NzModalService,
    private changeDetectorRef: ChangeDetectorRef,
    private undoRedoService: UndoRedoService,
    private workflowVersionService: WorkflowVersionService,
    private operatorMenu: OperatorMenuService,
    private route: ActivatedRoute,
    private router: Router,
    public nzContextMenu: NzContextMenuService,
    private elementRef: ElementRef,
    private config: GuiConfigService,
    private agentService: AgentService,
    private jupyterPanelService: JupyterPanelService,
    private operatorRecommendationService: OperatorRecommendationService
  ) {
    this.wrapper = this.workflowActionService.getJointGraphWrapper();
  }

  private operatorSummaries: Map<string, OperatorExecutionSummary> = new Map();

  ngOnInit(): void {
    // Cache the tool constructors
    this.removeButton = WorkflowEditorComponent.getRemoveButton();
    this.breakpointButton = WorkflowEditorComponent.getBreakpointButton();

    this.agentService.operatorExecutionSummaries$.pipe(untilDestroyed(this)).subscribe(summaries => {
      this.operatorSummaries = summaries;
      if (this.chatPopoverOperator) {
        this.changeDetectorRef.detectChanges();
      }
    });
  }

  /**
   * This function is provided to JointJS to disallow links starting from an in port.
   *
   * https://resources.jointjs.com/docs/jointjs/v2.0/joint.html#dia.Paper.prototype.options.validateMagnet
   */
  private static validateOperatorMagnet(
    cellView: joint.dia.CellView,
    magnet: SVGElement,
    event: joint.dia.Event
  ): boolean {
    return magnet && magnet.getAttribute("port-group") === "out";
  }

  ngAfterViewInit() {
    // This component's own elements, not whichever the document happens to hold first. Two of
    // these editors are briefly in the page at once when the two views of a workflow hand over:
    // the arriving one initialises while the departing one is still being removed. Searching the
    // document returned the departing view's container, so the paper was built into a div about
    // to disappear and the arriving canvas stayed blank, with nothing to pan and nothing to click.
    const host = this.elementRef.nativeElement as HTMLElement;
    this.editor = host.querySelector("#workflow-editor")!;
    this.editorWrapper = host.querySelector("#workflow-editor-wrapper")!;
    document.addEventListener("keydown", this.keyboardActionListener);
    this.initializeJointPaper();
    // A new paper starts at scale 1, but the zoom ratio lives in the root-provided wrapper and
    // outlives this component. With the switch between a workflow's two views routed, this paper
    // is new while the ratio is whatever the user last chose, and the two disagreed: the zoom
    // buttons stepped from the wrapper's ratio, so the first "zoom in" after a switch could shrink
    // the canvas. The paper adopts the wrapper's ratio, which also carries the user's zoom across.
    const zoom = this.wrapper.getZoomRatio();
    this.paper.scale(zoom, zoom);
    this.handleDisableJointPaperInteractiveness();
    this.handleOperatorValidation();
    this.handlePaperRestoreDefaultOffset();
    this.handlePaperZoom();
    this.handleWindowResize();
    this.handleContainerResize();
    this.handleViewDeleteOperator();
    if (this.workflowActionService.getHighlightingEnabled()) {
      this.handleCellHighlight();
    }
    this.handleDisableOperator();
    this.handleViewOperatorResult();
    this.handleReuseCacheOperator();
    this.registerOperatorDisplayNameChangeHandler();
    this.handleViewDeleteLink();
    this.handleViewAddPort();
    this.handleViewRemovePort();
    this.handlePortClick();
    this.handlePaperPan();
    this.handleOperatorSelectionEvents();
    this.handleCommentBoxDragToAnchor();
    this.handlePortHighlightEvent();
    this.registerPortDisplayNameChangeHandler();
    this.handleOperatorStatusUpdate();
    this.handleHeatmapOverlay();
    this.handleHeatmapHover();
    this.handleResultPreviewHover();
    this.handleRegionEvents();
    this.handleOperatorSuggestionHighlightEvent();
    this.handleAgentHoverHighlight();
    this.handleElementDelete();
    this.handleElementSelectAll();
    this.handleElementCopy();
    this.handleElementCut();
    this.handleElementPaste();
    this.handleLinkCursorHover();
    if (this.config.env.linkBreakpointEnabled && this.workflowActionService.getHighlightingEnabled()) {
      this.handleLinkBreakpoint();
    }
    this.handlePointerEvents();
    this.handleURLFragment();
    this.invokeResize();
    this.handleCenterEvent();
    this.handleOperatorChatButton();
    this.handleNextOperatorSuggestions();
  }

  ngOnDestroy(): void {
    this.paperResizeObserver?.disconnect();
    // A card timer left running would reach for the removed paper and this destroyed view.
    clearTimeout(this.previewShowTimer);
    clearTimeout(this.previewHideTimer);
    // The paper is bound to the joint graph, which is root-provided and outlives this component,
    // so an undisposed one goes on listening to that graph from a DOM node no longer on the page.
    // Harmless while every mount followed a page load; the switch between a workflow's two views
    // routes now, so a mount happens on every switch and the papers pile up. Whether the
    // undraggable operators recorded in #8580 follow from that is not settled -- #8582 tracks it.
    // The context keeps a static reference to the attached paper for async rendering; it must not
    // outlive the paper it points at, or a context exit would update the views of a removed one.
    this.wrapper.detachMainJointPaper(this.paper);
    this.paper?.remove();
    // The same bound reference that was registered: `.bind()` returns a new function every call,
    // so removing a freshly bound one never matched and left the listener behind. One stale
    // listener per mount meant one Ctrl/Cmd-Z undoing several entries after a few switches.
    document.removeEventListener("keydown", this.keyboardActionListener);
    // The heat-map view is deliberately not reset here any more. It used to be, so that a
    // re-entered workspace started with the overlay off; but this component is destroyed on every
    // hand-over between a workflow's two views, and destroyed after the arriving view has mounted
    // and restored the persisted overlay (#8552), so a reset here switched it off again on every
    // switch. The reset belongs to leaving the workspace, and lives with the rest of that teardown
    // in the two views' ngOnDestroy.
  }

  private _handleKeyboardAction(event: any) {
    this._onProcessKeyboardActionObservable = new Subject();
    this.workflowVersionService
      .getDisplayParticularVersionStream()
      .pipe(takeUntil(this._onProcessKeyboardActionObservable))
      .subscribe(displayParticularWorkflowVersion => {
        if (!displayParticularWorkflowVersion) {
          // cmd/ctrl+z undo ; ctrl+y or cmd/ctrl + shift+z for redo
          if ((event.metaKey || event.ctrlKey) && !event.shiftKey && event.key.toLowerCase() === "z") {
            // UNDO
            if (this.undoRedoService.canUndo()) {
              this.undoRedoService.undoAction();
            }
          } else if (
            ((event.metaKey || event.ctrlKey) && !event.shiftKey && event.key.toLowerCase() === "y") ||
            ((event.metaKey || event.ctrlKey) && event.shiftKey && event.key.toLowerCase() === "z")
          ) {
            // redo
            if (this.undoRedoService.canRedo()) {
              this.undoRedoService.redoAction();
            }
          }
          // below for future hotkeys
        }
        this._onProcessKeyboardActionObservable.complete();
      });
  }

  private initializeJointPaper(): void {
    // attach the JointJS graph (model) to the paper (view)
    this.paper = this.wrapper.attachMainJointPaper({
      el: this.editor,
      background: { color: "#F6F6F6" },
      // enable jointjs feature that automatically snaps a link to the closest port with a radius of 30px
      snapLinks: { radius: 40 },
      // disable jointjs default action that can make a link not connect to an operator
      linkPinning: false,
      // provide a validation to determine if two ports could be connected (only output connect to input is allowed)
      validateConnection: (...args) => this.validateJointOperatorConnection(...args),
      // provide a validation to determine if the port where link starts from is an out port
      validateMagnet: (...args) => WorkflowEditorComponent.validateOperatorMagnet(...args),
      // marks all the available magnets or elements when a link is dragged
      markAvailable: true,
      // disable jointjs default action of adding vertexes to the link
      interactive: this.interactive ? defaultInteractiveOption : disableInteractiveOption,
      // set a default link element used by jointjs when user creates a link on UI
      defaultLink: JointUIService.getDefaultLinkCell(),
      // disable jointjs default action that stops propagate click events on jointjs paper
      preventDefaultBlankAction: false,
      // prevents normal right click menu showing up on jointjs paper
      preventContextMenu: true,
      // draw dots in the background of the paper
      drawGrid: {
        name: "fixedDot",
        args: { color: "black", scaleFactor: 8, thickness: 1.2 },
      },
      gridSize: 1,
      // use approximate z-index sorting, this is a workaround of a bug in async rendering mode
      // see https://github.com/clientIO/joint/issues/1320
      sorting: joint.dia.Paper.sorting.APPROX,
      width: this.editor.offsetWidth,
      height: this.editor.offsetHeight,
    });
    this.editor.classList.add("hide-worker-count");
    this.editor.classList.add("hide-operator-status");
  }

  private handleDisableJointPaperInteractiveness(): void {
    this.workflowActionService
      .getWorkflowModificationEnabledStream()
      .pipe(untilDestroyed(this))
      .subscribe(enabled => {
        this.paperInteractive = enabled;
        this.paper.setInteractivity(this.interactive ? defaultInteractiveOption : disableInteractiveOption);
        this.changeDetectorRef.detectChanges();
      });
  }

  /**
   * Renders WorkflowStatusService's two separate sub-concepts on the paper:
   *    - the state stream drives each operator's execution-state rendering
   *      (see {@link effectiveOperatorState} for the fallback/override rules)
   *    - the statistics stream drives each operator's port row-count labels
   *      and worker count.
   */
  private handleOperatorStatusUpdate(): void {
    this.workflowStatusService
      .getStateUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(state => {
        this.workflowActionService
          .getTexeraGraph()
          .getAllOperatorIDs()
          .forEach(operatorID => {
            this.jointUIService.changeOperatorState(
              this.paper,
              operatorID,
              this.effectiveOperatorState(state[operatorID])
            );
          });
      });

    this.workflowStatusService
      .getStatisticsUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(statistics => {
        this.workflowActionService
          .getTexeraGraph()
          .getAllOperatorIDs()
          .forEach(operatorID => {
            this.jointUIService.changeOperatorStatistics(this.paper, operatorID, statistics[operatorID]);
          });
      });

    this.executeWorkflowService
      .getExecutionStateStream()
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        if (event.previous.state === ExecutionState.Recovering) {
          let operatorState: OperatorState;
          if (event.current.state === ExecutionState.Paused) {
            operatorState = OperatorState.Paused;
          } else if (event.current.state === ExecutionState.Completed) {
            operatorState = OperatorState.Completed;
          } else if (event.current.state === ExecutionState.Running) {
            operatorState = OperatorState.Running;
          } else {
            throw new Error("unknown state transition from recovering state: " + event.current.state);
          }
          this.workflowActionService
            .getTexeraGraph()
            .getAllOperatorIDs()
            .forEach(operatorID => {
              this.jointUIService.changeOperatorState(this.paper, operatorID, operatorState);
            });
        }
      });

    // When operators are (re)added to the graph — e.g. after navigating back to
    // the workflow page, where WorkspaceComponent calls reloadWorkflow and
    // operators are recreated from the workflow JSON — restore their visual
    // state from the cached status so completed runs don't appear to reset.
    // Restores port labels / worker count via changeOperatorStatistics, then
    // delegates the execution-state rendering and the final border color to
    // applyOperatorStateAndBorder so the same priority rules apply as for the
    // validation pass.
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorAddStream()
      .pipe(untilDestroyed(this))
      .subscribe(operator => {
        const statistics = this.workflowStatusService.getCurrentStatistics()[operator.operatorID];
        if (statistics) {
          this.jointUIService.changeOperatorStatistics(this.paper, operator.operatorID, statistics);
        }
        this.applyOperatorStateAndBorder(
          operator.operatorID,
          this.validationWorkflowService.validateOperator(operator.operatorID)
        );
      });
  }

  /**
   * Drives the performance heat-map overlay (Layers > Performance). The overlay colors only the
   * operator body fill, so it coexists with the execution-status border. Colors are derived from
   * the WorkflowStatusService performance metrics via the pure heatmap-scoring helpers, so both the
   * main canvas and the mini-map (shared model) update.
   */
  private handleHeatmapOverlay(): void {
    // Repaint whenever the active view or the metrics change (only while a view is active).
    combineLatest([this.wrapper.getHeatmapViewStream(), this.workflowStatusService.getPerformanceMetricsStream()])
      .pipe(untilDestroyed(this))
      .subscribe(([view]) => {
        if (view !== null) {
          this.repaintHeatmapColors(view);
        }
      });

    // Restore default fills when the overlay is turned off, and toggle the .heatmap-active
    // class that scopes the body-fill transition, so the animation only applies while the
    // overlay is on (not to the disable/enable or validation fill paths).
    this.wrapper
      .getHeatmapViewStream()
      .pipe(untilDestroyed(this))
      .subscribe(view => {
        this.editor.classList.toggle("heatmap-active", view !== null);
        if (view === null) {
          this.restoreAllOperatorFills();
          this.heatmapTooltip = null;
        }
      });

    // Paint newly (re)added operators when the overlay is active (e.g. after reload).
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorAddStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        const view = this.wrapper.getHeatmapView();
        if (view !== null) {
          this.repaintHeatmapColors(view);
        }
      });

    // Enabling/disabling an operator rewrites its body fill via changeOperatorDisableStatus
    // (#FFFFFF / #E0E0E0) — colors this overlay owns. Repaint so the heat-map survives a
    // disable/enable while active, even on an otherwise idle workflow. This subscription is
    // registered after handleDisableOperator (called earlier in ngAfterViewInit), so the
    // repaint runs last and wins the fill.
    this.workflowActionService
      .getTexeraGraph()
      .getDisabledOperatorsChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        const view = this.wrapper.getHeatmapView();
        if (view !== null) {
          this.repaintHeatmapColors(view);
        }
      });
  }

  private heatmapScores(view: HeatmapView): Record<string, number> {
    const metrics = this.workflowStatusService.getCurrentPerformanceMetrics();
    const rawById: Record<string, number> = {};
    for (const operatorId of Object.keys(metrics)) {
      const raw = rawMetricForView(metrics[operatorId], view);
      // Not measurable for this view: leave the operator out so it gets an
      // undefined score (painted as no-data) instead of anchoring the scale
      // minimum as the coldest operator.
      if (raw !== undefined) {
        rawById[operatorId] = raw;
      }
    }
    return normalizeScores(rawById);
  }

  private repaintHeatmapColors(view: HeatmapView): void {
    const scores = this.heatmapScores(view);
    this.workflowActionService
      .getTexeraGraph()
      .getAllOperators()
      .forEach(op => this.jointUIService.applyHeatmapColor(this.paper, op.operatorID, scores[op.operatorID]));
  }

  private restoreAllOperatorFills(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getAllOperators()
      .forEach(op => this.jointUIService.restoreOperatorFill(this.paper, op));
  }

  /**
   * Shows a small tooltip with the hovered operator's metric value and heat score for the active
   * view. Only active while the heat-map overlay is on.
   */
  private handleHeatmapHover(): void {
    fromJointPaperEvent(this.paper, "element:mouseenter")
      .pipe(untilDestroyed(this))
      .subscribe(([elementView, evt]) => {
        const view = this.wrapper.getHeatmapView();
        if (view === null) {
          return;
        }
        const operatorId = elementView.model.id.toString();
        if (!this.workflowActionService.getTexeraGraph().hasOperator(operatorId)) {
          return;
        }
        const metrics = this.workflowStatusService.getCurrentPerformanceMetrics()[operatorId];
        const score = this.heatmapScores(view)[operatorId];
        const rect = this.editor.getBoundingClientRect();
        const mouseEvent = evt as unknown as MouseEvent;
        // "—" marks the absence of a value — missing metrics for both fields, or a
        // view that is not measurable for the operator (metricLabel) — so neither is
        // confused with a genuine zero value.
        this.heatmapTooltip = {
          x: mouseEvent.clientX - rect.left + 12,
          y: mouseEvent.clientY - rect.top + 12,
          title: heatmapViewTitle(view),
          metricLabel: metrics ? formatMetricForView(rawMetricForView(metrics, view), view) : "—",
          heatLabel: score === undefined ? "—" : `${Math.round(score * 100)}%`,
        };
        // JointJS paper events fire outside Angular's zone, so trigger change detection
        // for the tooltip to render (mirrors the chat-popover handling).
        this.changeDetectorRef.detectChanges();
      });

    fromJointPaperEvent(this.paper, "element:mouseleave")
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        // Stay inert when the overlay is off (no tooltip is ever shown then), and skip the
        // change-detection pass when there is nothing to clear.
        if (this.wrapper.getHeatmapView() === null || this.heatmapTooltip === null) {
          return;
        }
        this.heatmapTooltip = null;
        this.changeDetectorRef.detectChanges();
      });
  }

  /**
   * Shows the hovered operator's result preview beside it; its Pin button keeps the whole result
   * there. Off when Layers > Result preview is unchecked, and while the heat-map overlay is on,
   * whose own tooltip answers the hover then.
   */
  private handleResultPreviewHover(): void {
    fromJointPaperEvent(this.paper, "element:mouseenter")
      .pipe(untilDestroyed(this))
      .subscribe(([elementView, evt]) => {
        clearTimeout(this.previewHideTimer);
        clearTimeout(this.previewShowTimer);
        if (this.wrapper.getHeatmapView() !== null || !this.wrapper.isResultPreviewEnabled()) {
          return;
        }
        const operatorId = elementView.model.id.toString();
        // no preview while a button is held: the pointer is dragging an operator or a link
        if (
          !this.workflowActionService.getTexeraGraph().hasOperator(operatorId) ||
          isButtonHeld(evt) ||
          this.pinnedResults.some(pinned => pinned.operatorId === operatorId)
        ) {
          return;
        }
        // Only a pointer that rests on the operator opens the card, so passing over one does not.
        this.previewPendingOperatorId = operatorId;
        this.previewShowTimer = setTimeout(() => {
          this.resultPreview = { operatorId, ...this.operatorAnchor(operatorId) };
          // JointJS paper events fire outside Angular's zone (see handleHeatmapHover).
          this.changeDetectorRef.detectChanges();
        }, RESULT_PREVIEW_DELAY_MS);
      });

    fromJointPaperEvent(this.paper, "element:mouseleave")
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        clearTimeout(this.previewShowTimer);
        this.hideResultPreviewSoon();
      });

    // A click or a drag on the canvas closes the card at once. A native capture listener, because
    // pressing a port to drag a link stops JointJS before it emits element:pointerdown.
    fromEvent(this.paper.el, "pointerdown", { capture: true })
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        clearTimeout(this.previewShowTimer);
        if (this.resultPreview === null) return;
        this.resultPreview = null;
        this.changeDetectorRef.detectChanges();
      });

    // Pinned windows sit beside their operators, so they move when an operator or the canvas does.
    merge(
      fromJointPaperEvent(this.paper, "translate"),
      fromJointPaperEvent(this.paper, "scale"),
      fromEvent(this.paper.model as any, "change:position")
    )
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        if (this.pinnedResults.length > 0) this.changeDetectorRef.detectChanges();
      });

    // A deleted operator takes its window and its card along, and a card still waiting to open for it.
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorDeleteStream()
      .pipe(untilDestroyed(this))
      .subscribe(({ deletedOperatorID }) => {
        if (this.previewPendingOperatorId === deletedOperatorID) clearTimeout(this.previewShowTimer);
        if (this.resultPreview?.operatorId === deletedOperatorID) this.resultPreview = null;
        // detects changes for both
        this.unpinResult(deletedOperatorID);
      });
  }

  /** Close the card after a moment, so the pointer can cross from the operator into it. */
  public hideResultPreviewSoon(): void {
    clearTimeout(this.previewHideTimer);
    this.previewHideTimer = setTimeout(() => {
      this.resultPreview = null;
      this.changeDetectorRef.detectChanges();
    }, RESULT_PREVIEW_HIDE_MS);
  }

  /** The pointer reached the card, so it stays open. */
  public keepResultPreview(): void {
    clearTimeout(this.previewHideTimer);
  }

  public pinResultPreview(): void {
    if (this.resultPreview === null) return;
    this.pinResult(this.resultPreview.operatorId);
  }

  /** Pins an operator's result window. The right-click menu calls this too, so it works with the hover card off. */
  public pinResult(operatorId: string): void {
    if (!this.pinnedResults.some(pinned => pinned.operatorId === operatorId)) {
      this.pinnedResults = [...this.pinnedResults, { operatorId, dx: 0, dy: 0 }];
    }
    this.resultPreview = null;
  }

  public unpinResult(operatorId: string): void {
    this.pinnedResults = this.pinnedResults.filter(pinned => pinned.operatorId !== operatorId);
    this.changeDetectorRef.detectChanges();
  }

  // A window is its operator's, so a move keeps the window being dragged instead of rebuilding it.
  public trackPinnedResult(_index: number, pinned: { operatorId: string }): string {
    return pinned.operatorId;
  }

  public movePinnedResult(operatorId: string, delta: { dx: number; dy: number }): void {
    this.pinnedResults = this.pinnedResults.map(pinned =>
      pinned.operatorId === operatorId ? { ...pinned, dx: pinned.dx + delta.dx, dy: pinned.dy + delta.dy } : pinned
    );
  }

  /** Where a pinned window goes: beside its operator, plus however far it was dragged from there. */
  public pinnedResultPosition(pinned: { operatorId: string; dx: number; dy: number }): { x: number; y: number } {
    const anchor = this.operatorAnchor(pinned.operatorId);
    return { x: anchor.x + pinned.dx, y: anchor.y + pinned.dy };
  }

  /**
   * The line from an operator to its pinned window, a curve like the links between operators.
   * Beside the operator, it runs side to side into the window's header; above or below, it runs
   * from the operator's top or bottom to the window's nearest edge.
   */
  public pinnedConnectorPath(pinned: { operatorId: string; dx: number; dy: number }): string {
    const topLeft = this.getOperatorAnchorPosition(pinned.operatorId, { anchorX: 0, anchorY: 0 });
    const bottomRight = this.getOperatorAnchorPosition(pinned.operatorId, { anchorX: 1, anchorY: 1 });
    if (!topLeft || !bottomRight) return "";
    const op = { left: topLeft.x, right: bottomRight.x, top: topLeft.y, bottom: bottomRight.y };
    const midX = (op.left + op.right) / 2;
    const midY = (op.top + op.bottom) / 2;

    const corner = this.pinnedResultPosition(pinned);
    const size = this.pinnedWindowSize(pinned.operatorId);
    const win = { left: corner.x, right: corner.x + size.width, top: corner.y, bottom: corner.y + size.height };
    const headerY = win.top + PINNED_HEADER_HEIGHT / 2;

    const curve = (x1: number, y1: number, x2: number, y2: number, horizontal: boolean) => {
      const bend = Math.max(30, (horizontal ? Math.abs(x2 - x1) : Math.abs(y2 - y1)) / 2);
      const [bx, by] = horizontal ? [Math.sign(x2 - x1) * bend, 0] : [0, Math.sign(y2 - y1) * bend];
      return `M ${x1} ${y1} C ${x1 + bx} ${y1 + by}, ${x2 - bx} ${y2 - by}, ${x2} ${y2}`;
    };
    if (win.left >= op.right) return curve(op.right, midY, win.left, headerY, true);
    if (win.right <= op.left) return curve(op.left, midY, win.right, headerY, true);
    // the window overlaps the operator's column: join the facing edges, at the point under the operator
    const x = Math.min(Math.max(midX, win.left + 12), win.right - 12);
    return win.top >= op.bottom ? curve(midX, op.bottom, x, win.top, false) : curve(midX, op.top, x, win.bottom, false);
  }

  /** A pinned window's size as drawn: the user can resize it, so it is read from the page. */
  private pinnedWindowSize(operatorId: string): { width: number; height: number } {
    const host = this.elementRef.nativeElement as HTMLElement;
    const box = host.querySelector<HTMLElement>(`[data-operator-id="${operatorId}"] .pinned-result`);
    return { width: box?.offsetWidth ?? 0, height: box?.offsetHeight ?? 0 };
  }

  /** Just right of the operator's box, level with its top, in the editor's coordinates. */
  private operatorAnchor(operatorId: string): { x: number; y: number } {
    return this.getOperatorAnchorPosition(operatorId, { anchorX: 1, anchorY: 0, offsetX: 12 }) ?? { x: 0, y: 0 };
  }

  /**
   * Resolves the execution state to render for an operator: an operator the
   * state map does not know falls back to Uninitialized, and a reported state
   * is masked to Recovering while the workflow execution is recovering.
   */
  private effectiveOperatorState(reportedState?: OperatorState): OperatorState {
    if (reportedState === undefined) {
      return OperatorState.Uninitialized;
    }
    if (this.executeWorkflowService.getExecutionState().state === ExecutionState.Recovering) {
      return OperatorState.Recovering;
    }
    return reportedState;
  }

  /**
   * Single source of truth for the operator's state rendering and border
   * color. Both the validation stream and the operator-add stream route
   * through here so the priority order is consistent regardless of which
   * event fires last:
   *   1. A cached execution state repaints the full state rendering first
   *      (state label, fills), so it survives navigating away and back.
   *   2. Invalid operator → red stroke on top (validation takes priority).
   *   3. Valid operator with a cached execution state keeps its state stroke.
   *   4. Valid operator with no cached state → default valid (gray).
   *
   * Centralizing this here avoids the race where the validation pass
   * overwrites a state-derived stroke (or vice versa) for an operator that
   * is both invalid and has a cached execution state.
   *
   * Both callers obtain the Validation themselves and pass it in: the
   * validation-stream subscriber forwards the result the stream just emitted,
   * and the operator-add subscriber computes it via validateOperator. Keeping
   * the parameter required means the color decision never silently depends on
   * a recompute hidden inside this helper.
   */
  private applyOperatorStateAndBorder(operatorID: string, validation: Validation): void {
    const operatorState = this.workflowStatusService.getCurrentState()[operatorID];
    if (operatorState) {
      this.jointUIService.changeOperatorState(this.paper, operatorID, this.effectiveOperatorState(operatorState));
    }
    if (!validation.isValid) {
      this.jointUIService.changeOperatorColor(this.paper, operatorID, false);
      return;
    }
    if (!operatorState) {
      this.jointUIService.changeOperatorColor(this.paper, operatorID, true);
    }
  }

  private handleRegionEvents(): void {
    const Region = joint.dia.Element.define(
      "region",
      {
        attrs: {
          body: {
            fill: "rgba(158,158,158,0.2)",
            pointerEvents: "none",
            // Regions start hidden and are revealed via the View > Regions toggle. Driving visibility
            // through this model attribute keeps the main canvas and the mini-map in sync (see #4027).
            visibility: "hidden",
          },
        },
      },
      {
        markup: [{ tagName: "path", selector: "body" }],
      }
    );

    let regionMap: { regionElement: joint.dia.Element; operators: joint.dia.Cell[] }[] = [];
    // update region elements on execution
    this.executeWorkflowService
      .getRegionUpdateStream()
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        this.paper.model
          .getCells()
          .filter(element => element instanceof Region)
          .forEach(element => element.remove());

        regionMap = event.regions.map(([id, region]) => {
          const element = new Region({ id: "region-" + id });
          const ops = region.map(id => this.paper.getModelById(id));
          this.paper.model.addCell(element);
          this.updateRegionElement(element, ops);
          return { regionElement: element, operators: ops };
        });
        // regions are recreated on every update, so reapply the current toggle state to the new elements
        this.setRegionsVisibility(this.wrapper.getRegionsDisplayed());
      });

    // apply the View > Regions toggle to all existing region elements (canvas and mini-map share the model)
    this.wrapper
      .getRegionsDisplayedStream()
      .pipe(untilDestroyed(this))
      .subscribe(displayed => this.setRegionsVisibility(displayed));

    this.paper.model.on("change:position", operator => {
      regionMap
        .filter(region => region.operators.includes(operator))
        .forEach(region => this.updateRegionElement(region.regionElement, region.operators));
    });

    // update region element colors on execution
    this.executeWorkflowService
      .getRegionStateStream()
      .pipe(untilDestroyed(this))
      .subscribe(region => {
        const colorMap: Record<string, string> = {
          ExecutingDependeePortsPhase: "rgba(33,150,243,0.2)",
          ExecutingNonDependeePortsPhase: "rgba(255,213,79,0.2)",
          Completed: "rgba(76,175,80,0.2)",
        };
        this.paper.getModelById("region-" + region.id).attr("body/fill", colorMap[region.state]);
      });
  }

  private setRegionsVisibility(displayed: boolean): void {
    this.paper.model
      .getElements()
      .filter(element => element.get("type") === "region")
      .forEach(element => element.attr("body/visibility", displayed ? "visible" : "hidden"));
  }

  private updateRegionElement(regionElement: joint.dia.Element, operators: joint.dia.Cell[]) {
    const points = operators.flatMap(op => {
      const { x, y, width, height } = op.getBBox(),
        padding = 15;
      return [
        [x - padding, y - padding],
        [x + width + padding, y - padding],
        [x - padding, y + height + padding + 10],
        [x + width + padding, y + height + padding + 10],
      ];
    });
    regionElement.attr("body/d", line().curve(curveCatmullRomClosed)(concaveman(points, 2, 0) as [number, number][]));
  }

  /**
   * Handles restore offset default event by translating jointJS paper
   *  back to original position
   */
  private handlePaperRestoreDefaultOffset(): void {
    this.wrapper
      .getRestorePaperOffsetStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.wrapper.setZoomProperty(1);
        this.paper.translate(0, 0);
      });
  }

  /**
   * Handles zoom events to make the jointJS paper larger or smaller.
   */
  private handlePaperZoom(): void {
    this.wrapper
      .getWorkflowEditorZoomStream()
      .pipe(untilDestroyed(this))
      .subscribe(newRatio => this.paper.scale(newRatio, newRatio));
  }

  private handlePaperPan(): void {
    fromJointPaperEvent(this.paper, "blank:pointerdown")
      .pipe(untilDestroyed(this))
      .subscribe(() =>
        fromEvent<MouseEvent>(document, "mousemove")
          .pipe(takeUntil(fromEvent(document, "mouseup")))
          .subscribe(event =>
            this.paper.translate(
              this.paper.translate().tx + event.movementX / this.paper.scale().sx,
              this.paper.translate().ty + event.movementY / this.paper.scale().sy
            )
          )
      );
  }

  /**
   * This is the handler for window resize event
   * When the window is resized, trigger an event to set papaer offset and dimension
   *  and limit the event to at most one every 30ms.
   *
   * When user open the result panel and resize, the paper will resize to the size relative
   *  to the result panel, therefore we also need to listen to the event from opening
   *  and closing of the result panel.
   */
  private handleWindowResize(): void {
    // when the window is resized (limit to at most one event every 30ms).
    merge(fromEvent(window, "resize").pipe(auditTime(30)))
      .pipe(untilDestroyed(this))
      .subscribe(() => this.paper.setDimensions(this.editorWrapper.offsetWidth, this.editorWrapper.offsetHeight));
  }

  /**
   * The window:resize handler reacts only to the window. When this editor is embedded in a
   * self-resizing container -- e.g. the Form View's "Workflow" strip toggled via display:none --
   * the window never fires, so the paper is mis-sized and cells that repainted while 0-sized cache
   * their port anchors at the origin (links tangle across boxes). A ResizeObserver on the editor's
   * own container fixes both when the real size lands, instead of guessing with timers.
   */
  /* v8 ignore start -- ResizeObserver + JointJS paper geometry; jsdom has no layout to observe or measure */
  private handleContainerResize(): void {
    // Only an embedded, structure-locked preview needs this: its container is toggled by a parent
    // (display:none) without any window resize. The operator canvas keeps its window:resize
    // handling untouched -- observing its container would rebuild cell geometry on every panel drag.
    if (!this.structureLocked) {
      return;
    }
    this.paperResizeObserver = new ResizeObserver(() => this.resizePaperToContainer());
    this.paperResizeObserver.observe(this.editorWrapper);
  }

  private resizePaperToContainer(): void {
    if (!this.paper) {
      return;
    }
    const width = this.editorWrapper.offsetWidth;
    const height = this.editorWrapper.offsetHeight;
    // Collapsed/hidden container: do NOT measure or rebuild against zero -- that is exactly what
    // caches the broken geometry in the first place.
    if (width === 0 || height === 0) {
      return;
    }
    this.paper.setDimensions(width, height);
    // Rebuild cell geometry against the now-real DOM. Re-rendering each element recomputes its
    // port anchors; re-routing each link then draws it between the real ports. A plain
    // setDimensions (or a viewport zoom-to-fit) cannot undo anchors already cached at 0,0.
    this.paper.model.getElements().forEach(element => this.paper.findViewByModel(element)?.update());
    this.paper.model.getLinks().forEach(link => {
      const linkView = this.paper.findViewByModel(link) as joint.dia.LinkView | undefined;
      linkView?.requestConnectionUpdate();
    });
  }
  /* v8 ignore stop */

  private handleCellHighlight(): void {
    this.handleHighlightMouseDBClickInput();
    this.handleHighlightMouseInput();
    this.handleElementHightlightEvent();
  }

  private handleDisableOperator(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getDisabledOperatorsChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        event.newDisabled.concat(event.newEnabled).forEach(opID => {
          const op = this.workflowActionService.getTexeraGraph().getOperator(opID);
          this.jointUIService.changeOperatorDisableStatus(this.paper, op);
        });
      });
  }

  private handleViewOperatorResult(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getViewResultOperatorsChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        event.newViewResultOps.concat(event.newUnviewResultOps).forEach(opID => {
          const op = this.workflowActionService.getTexeraGraph().getOperator(opID);
          this.jointUIService.changeOperatorViewResultStatus(this.paper, op, op.viewResult);
        });
      });
  }

  private handleReuseCacheOperator(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getReuseCacheOperatorsChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        event.newReuseCacheOps.concat(event.newUnreuseCacheOps).forEach(opID => {
          const op = this.workflowActionService.getTexeraGraph().getOperator(opID);
          this.jointUIService.changeOperatorReuseCacheStatus(this.paper, op);
        });
      });
  }

  private registerOperatorDisplayNameChangeHandler(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorDisplayNameChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(({ operatorID, newDisplayName }) => {
        const op = this.workflowActionService.getTexeraGraph().getOperator(operatorID);
        this.jointUIService.changeOperatorJointDisplayName(op, this.paper, newDisplayName);
      });
  }

  private registerPortDisplayNameChangeHandler(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getPortDisplayNameChangedSubject()
      .pipe(untilDestroyed(this))
      .subscribe(({ operatorID, portID, newDisplayName }) => {
        const operatorJointElement = <joint.dia.Element>this.workflowActionService.getJointGraph().getCell(operatorID);
        operatorJointElement.portProp(portID, "attrs/.port-label", {
          text: newDisplayName,
        });
      });
  }

  private handleHighlightMouseDBClickInput(): void {
    // on user mouse double-clicks a comment box, open that comment box
    // on user mouse double-clicks an operator, pin its result window
    fromJointPaperEvent(this.paper, "cell:pointerdblclick")
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        const clickedElement = event[0].model;
        if (clickedElement.isElement()) {
          const elementID = clickedElement.id.toString();
          this.wrapper.setMultiSelectMode(<boolean>event[1].shiftKey);

          if (this.workflowActionService.getTexeraGraph().hasCommentBox(elementID)) {
            this.openCommentBox(elementID);
          } else if (this.workflowActionService.getTexeraGraph().hasOperator(elementID)) {
            this.pinResult(elementID);
            // JointJS paper events fire outside Angular's zone (see handleHeatmapHover).
            this.changeDetectorRef.detectChanges();
          }
        }
      });
  }

  /**
   * Handles user mouse down events to trigger logically highlight and unhighlight an operator or group.
   * If user clicks the operator/group while pressing the shift key, multiselect mode is turned on.
   * When pressing the shift key, user can unhighlight a highlighted operator/group by clicking on it.
   * User can also unhighlight all operators and groups by clicking on the blank area of the graph.
   */
  private handleHighlightMouseInput(): void {
    // on user mouse clicks an operator/group cell, highlight that operator/group
    // operator status tooltips should never be highlighted
    merge(fromJointPaperEvent(this.paper, "cell:pointerdown"), fromJointPaperEvent(this.paper, "cell:contextmenu"))
      // event[0] is the JointJS CellView; event[1] is the original JQuery Event
      .pipe(
        filter(event => event[0].model.isElement()),
        filter(
          event =>
            this.workflowActionService.getTexeraGraph().hasOperator(event[0].model.id.toString()) ||
            this.workflowActionService.getTexeraGraph().hasCommentBox(event[0].model.id.toString())
        )
      )
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        // multiselect mode on if holding shift
        this.wrapper.setMultiSelectMode(<boolean>event[1].shiftKey);

        const elementID = event[0].model.id.toString();
        const highlightedOperatorIDs = this.wrapper.getCurrentHighlightedOperatorIDs();
        const highlightedCommentBoxIDs = this.wrapper.getCurrentHighlightedCommentBoxIDs();
        if (this.workflowActionService.getTexeraGraph().hasOperator(elementID)) {
          this.jupyterPanelService.onWorkflowComponentClick(elementID); // highlight corresponding Jupyter notebook cell
        }
        if (event[1].shiftKey) {
          // if in multiselect toggle highlights on click
          if (highlightedOperatorIDs.includes(elementID)) {
            this.workflowActionService.unhighlightOperators(elementID);
          } else if (this.workflowActionService.getTexeraGraph().hasOperator(elementID)) {
            this.workflowActionService.highlightOperators(<boolean>event[1].shiftKey, elementID);
          }
          if (highlightedCommentBoxIDs.includes(elementID)) {
            this.wrapper.unhighlightCommentBoxes(elementID);
          } else if (this.workflowActionService.getTexeraGraph().hasCommentBox(elementID)) {
            this.workflowActionService.highlightCommentBoxes(<boolean>event[1].shiftKey, elementID);
          }
          // if in the multiselect mode, also highlight the links in between two highlighted operators
          const allLinks: OperatorLink[] = this.workflowActionService.getTexeraGraph().getAllLinks();
          const linksToBeHighlighted: string[] = allLinks
            .filter(link => {
              const currentHighlightedOperatorIDs = this.wrapper.getCurrentHighlightedOperatorIDs();
              for (let sourceOperatorID of currentHighlightedOperatorIDs) {
                // first make sure the link is not already highlighted
                if (!(link.linkID in this.wrapper.getCurrentHighlightedLinkIDs)) {
                  if (sourceOperatorID === link.source.operatorID) {
                    // iterate through all the other highlighted operators
                    for (let targetOperatorID of currentHighlightedOperatorIDs.filter(
                      each => each != sourceOperatorID
                    )) {
                      if (targetOperatorID === link.target.operatorID) {
                        return true;
                      }
                    }
                  }
                }
              }
            })
            .map(link => link.linkID);
          this.workflowActionService.highlightLinks(<boolean>event[1].shiftKey, ...linksToBeHighlighted);
        } else {
          // else only highlight a single operator or group
          if (this.workflowActionService.getTexeraGraph().hasOperator(elementID)) {
            this.workflowActionService.highlightOperators(<boolean>event[1].shiftKey, elementID);
          } else if (this.workflowActionService.getTexeraGraph().hasCommentBox(elementID)) {
            this.wrapper.highlightCommentBoxes(elementID);
          }
        }
      });

    // on user mouse clicks on blank area, unhighlight all operators and groups
    merge(fromJointPaperEvent(this.paper, "blank:pointerdown"), fromJointPaperEvent(this.paper, "blank:contextmenu"))
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.wrapper.unhighlightElements(this.wrapper.getCurrentHighlights());
      });
  }

  private handleElementHightlightEvent(): void {
    // handle logical operator and group highlight / unhighlight events to let JointJS
    //  use our own custom highlighter
    const highlightOptions = {
      name: "stroke",
      options: {
        attrs: {
          "stroke-width": 2,
          stroke: "#4A95FF",
        },
      },
    };

    const ring = (elementID: string) =>
      this.paper.findViewByModel(elementID)?.highlight("rect.body", { highlighter: highlightOptions });

    // The selection outlives this paper: it lives in the wrapper, which both views of a workflow
    // share and hand over between them, while the paper is new on every switch. Ring what is
    // selected now, or the view arriving at a selection would show its panel for a step drawn as
    // not selected; then follow the changes.
    [...this.wrapper.getCurrentHighlightedOperatorIDs(), ...this.wrapper.getCurrentHighlightedCommentBoxIDs()].forEach(
      ring
    );

    // highlight on OperatorHighlightStream or CommentBoxHighlightStream
    merge(this.wrapper.getJointOperatorHighlightStream(), this.wrapper.getJointCommentBoxHighlightStream())
      .pipe(untilDestroyed(this))
      .subscribe(elementIDs => elementIDs.forEach(ring));

    // unhighlight on OperatorUnhighlightStream or CommentBoxUnhighlightStream
    merge(this.wrapper.getJointOperatorUnhighlightStream(), this.wrapper.getJointCommentBoxUnhighlightStream())
      .pipe(untilDestroyed(this))
      .subscribe(elementIDs =>
        elementIDs.forEach(elementID => {
          const elem = this.paper.findViewByModel(elementID);
          if (elem !== undefined) {
            elem.unhighlight("rect.body", { highlighter: highlightOptions });
          }
        })
      );
  }

  private handlePortHighlightEvent(): void {
    this.wrapper
      .getJointPortHighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(operatorPortIDs => {
        operatorPortIDs.forEach(operatorPortID => {
          const operatorJointElement = <joint.dia.Element>(
            this.workflowActionService.getJointGraph().getCell(operatorPortID.operatorID)
          );
          operatorJointElement.portProp(operatorPortID.portID, "attrs/.port-body", {
            r: 8,
            stroke: "#4A95FF",
            "stroke-width": 3,
          });
        });
      });

    this.wrapper
      .getJointPortUnhighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(operatorPortIDs => {
        operatorPortIDs.forEach(operatorPortID => {
          const operatorJointElement = <joint.dia.Element>(
            this.workflowActionService.getJointGraph().getCell(operatorPortID.operatorID)
          );
          operatorJointElement.portProp(operatorPortID.portID, "attrs/.port-body", {
            r: 5,
            stroke: "none",
          });
        });
      });
  }

  private openCommentBox(commentBoxID: string): void {
    const commentBox = this.workflowActionService.getTexeraGraph().getSharedCommentBoxType(commentBoxID);
    const modalRef: NzModalRef = this.nzModalService.create({
      // modal title
      nzTitle: "Comments",
      nzContent: NzModalCommentBoxComponent,
      // set component @Input attributes
      nzData: { commentBox: commentBox }, // set the index value and page size to the modal for navigation
      // prevent browser focusing close button (ugly square highlight)
      nzAutofocus: null,
      // modal footer buttons
      nzFooter: null,
    });
    modalRef.afterClose.pipe(untilDestroyed(this)).subscribe(() => {
      this.wrapper.unhighlightCommentBoxes(commentBoxID);
      this.setURLFragment(null);
    });
  }

  private handleOperatorSuggestionHighlightEvent(): void {
    const highlightOptions = {
      name: "stroke",
      options: {
        attrs: {
          "stroke-width": 5,
          stroke: "#551A8B70",
        },
      },
    };

    this.dragDropService
      .getOperatorSuggestionHighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(value => this.paper.findViewByModel(value).highlight("rect.body", { highlighter: highlightOptions }));

    this.dragDropService
      .getOperatorSuggestionUnhighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(value =>
        this.paper.findViewByModel(value).unhighlight("rect.body", { highlighter: highlightOptions })
      );
  }

  /**
   * Handles the event where the Delete button is clicked for an Operator,
   *  and call workflowAction to delete the corresponding operator.
   *
   * JointJS doesn't have delete button built-in with an operator element,
   *  the delete button is Texera's own customized element.
   * Therefore JointJS doesn't come with default handler for delete an operator,
   *  we need to handle the callback event `element:delete`.
   * The name of this callback event is registered in `JointUIService.getCustomOperatorStyleAttrs`
   */
  private handleViewDeleteOperator(): void {
    // bind the delete button event to call the delete operator function in joint model action
    fromJointPaperEvent(this.paper, "element:delete")
      .pipe(
        filter(() => this.interactive),
        map(value => value[0])
      )
      .pipe(untilDestroyed(this))
      .subscribe(elementView => {
        if (this.workflowActionService.getTexeraGraph().hasOperator(elementView.model.id.toString())) {
          this.workflowActionService.deleteOperator(elementView.model.id.toString());
        }
        if (this.workflowActionService.getTexeraGraph().hasCommentBox(elementView.model.id.toString())) {
          this.workflowActionService.deleteCommentBox(elementView.model.id.toString());
        }
      });
  }

  private handleViewAddPort(): void {
    fromJointPaperEvent(this.paper, "element:add-input-port")
      .pipe(
        filter(() => this.interactive),
        map(value => value[0])
      )
      .pipe(untilDestroyed(this))
      .subscribe(elementView => {
        if (this.workflowActionService.getTexeraGraph().hasOperator(elementView.model.id.toString())) {
          this.workflowActionService.addPort(elementView.model.id.toString(), true, false);
        }
      });
    fromJointPaperEvent(this.paper, "element:add-output-port")
      .pipe(
        filter(() => this.interactive),
        map(value => value[0])
      )
      .pipe(untilDestroyed(this))
      .subscribe(elementView => {
        if (this.workflowActionService.getTexeraGraph().hasOperator(elementView.model.id.toString())) {
          this.workflowActionService.addPort(elementView.model.id.toString(), false);
        }
      });
  }

  private handleViewRemovePort(): void {
    fromJointPaperEvent(this.paper, "element:remove-input-port")
      .pipe(
        filter(() => this.interactive),
        map(value => value[0])
      )
      .pipe(untilDestroyed(this))
      .subscribe(elementView => {
        if (this.workflowActionService.getTexeraGraph().hasOperator(elementView.model.id.toString())) {
          this.workflowActionService.removePort(elementView.model.id.toString(), true);
        }
      });
    fromJointPaperEvent(this.paper, "element:remove-output-port")
      .pipe(
        filter(() => this.interactive),
        map(value => value[0])
      )
      .pipe(untilDestroyed(this))
      .subscribe(elementView => {
        if (this.workflowActionService.getTexeraGraph().hasOperator(elementView.model.id.toString())) {
          this.workflowActionService.removePort(elementView.model.id.toString(), false);
        }
      });
  }

  private handlePortClick(): void {
    fromJointPaperEvent(this.paper, "element:magnet:pointerclick")
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        // set the multi-select mode
        this.wrapper.setMultiSelectMode(<boolean>event[1].shiftKey);

        const clickedPortID: LogicalPort = {
          operatorID: event[0].model.id as string,
          portID: event[2].getAttribute("port") as string,
        };

        if (event[1].shiftKey) {
          if (_.find(this.wrapper.getCurrentHighlightedPortIDs(), clickedPortID) !== undefined) {
            // if the link being clicked is already highlighted, unhighlight it
            this.workflowActionService.unhighlightPorts(clickedPortID);
          } else if (this.workflowActionService.getTexeraGraph().hasOperator(clickedPortID.operatorID)) {
            // highlight the link if the link has not already been highlighted
            this.workflowActionService.highlightPorts(<boolean>event[1].shiftKey, clickedPortID);
          }
        } else {
          // if user doesn't click on the shift key, highlight only a single port
          if (this.workflowActionService.getTexeraGraph().hasOperator(clickedPortID.operatorID)) {
            this.workflowActionService.highlightPorts(<boolean>event[1].shiftKey, clickedPortID);
          }
        }
      });
  }

  private handleOperatorSelectionEvents(): void {
    fromJointPaperEvent(this.paper, "element:pointerdown")
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        const operatorID = event[0].model.id.toString();

        if (this.currentOpenedOperatorID !== null && this.paper.getModelById(this.currentOpenedOperatorID)) {
          this.jointUIService.foldOperatorDetails(this.paper, this.currentOpenedOperatorID);
        }

        this.currentOpenedOperatorID = operatorID;
        // A structure-locked preview (the Form View's) unfolds the state and port counts only: its
        // delete, chat and port buttons could not act there, and would only suggest it can be edited.
        this.jointUIService.unfoldOperatorDetails(this.paper, operatorID, !this.structureLocked);
      });

    fromJointPaperEvent(this.paper, "element:contextmenu")
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        const operatorID = event[0].model.id.toString();

        if (this.currentOpenedOperatorID !== null && this.paper.getModelById(this.currentOpenedOperatorID)) {
          this.jointUIService.foldOperatorDetails(this.paper, this.currentOpenedOperatorID);
        }

        this.currentOpenedOperatorID = operatorID;
        this.jointUIService.unfoldOperatorDetails(this.paper, operatorID, !this.structureLocked);
      });

    // Handle right-click on links
    fromJointPaperEvent(this.paper, "link:contextmenu")
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        const linkID = event[0].model.id.toString();
        // Highlight the link when right-clicked
        this.workflowActionService.highlightLinks(false, linkID);
      });

    fromJointPaperEvent(this.paper, "blank:pointerdown")
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        if (this.currentOpenedOperatorID !== null && this.paper.getModelById(this.currentOpenedOperatorID)) {
          this.jointUIService.foldOperatorDetails(this.paper, this.currentOpenedOperatorID);
          this.currentOpenedOperatorID = null;
        }
      });
  }

  /**
   * Anchors comment boxes by dragging them: while comment boxes are dragged without any operator, the
   * operators they would anchor to are outlined, and on drop each dragged box settles its own anchor
   * by where it landed (see anchorCommentBoxOnDrop, which also detaches a box dropped far from its
   * operator). Dragging them along with operators changes nothing.
   */
  private handleCommentBoxDragToAnchor(): void {
    const TARGET_HIGHLIGHT_ID = "commentBoxAnchorTarget";
    const texeraGraph = this.workflowActionService.getTexeraGraph();
    // The comment box under the pointer and, for each comment box the drag may move (the pressed one and
    // the rest of the selection), where it started and whether it was then within reach of its operator.
    // A selected box can stay put: shift-pressing a selected box deselects it, and it is then dragged alone.
    let drag: { pressedID: string; starts: Map<string, { position: Point; withinReach: boolean }> } | undefined;
    let targetOperatorIDs: string[] = [];
    const setTargets = (operatorIDs: string[]) => {
      targetOperatorIDs
        .filter(operatorID => !operatorIDs.includes(operatorID))
        .map(operatorID => this.paper.findViewByModel(operatorID))
        .forEach(view => view && joint.highlighters.mask.remove(view, TARGET_HIGHLIGHT_ID));
      operatorIDs
        .filter(operatorID => !targetOperatorIDs.includes(operatorID))
        .map(operatorID => this.paper.findViewByModel(operatorID))
        .forEach(
          view =>
            view &&
            joint.highlighters.mask.add(view, "rect.body", TARGET_HIGHLIGHT_ID, {
              padding: 6,
              rx: 5,
              ry: 5,
              attrs: { "stroke-width": 2, stroke: "#1890FF", "stroke-dasharray": "4 2" },
            })
        );
      targetOperatorIDs = operatorIDs;
    };
    // The boxes the drag moved and saved. A box deselected by its shift-press still moves on the canvas,
    // but the drag syncs only selected elements, so settling it would save its anchor without its move.
    const movedCommentBoxIDs = () =>
      Array.from(drag!.starts)
        .filter(
          ([commentBoxID, start]) =>
            texeraGraph.hasCommentBox(commentBoxID) &&
            this.wrapper.getCurrentHighlightedCommentBoxIDs().includes(commentBoxID) &&
            !_.isEqual(this.wrapper.getElementPosition(commentBoxID), start.position)
        )
        .map(([commentBoxID]) => commentBoxID);

    fromJointPaperEvent(this.paper, "element:pointerdown")
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        const pressedID = event[0].model.id.toString();
        drag =
          this.interactive &&
          texeraGraph.hasCommentBox(pressedID) &&
          this.wrapper.getCurrentHighlightedOperatorIDs().length === 0
            ? {
                pressedID,
                starts: new Map(
                  _.union([pressedID], this.wrapper.getCurrentHighlightedCommentBoxIDs()).map(commentBoxID => {
                    const anchoredOperatorID = texeraGraph.getCommentBoxAnchor(commentBoxID);
                    return [
                      commentBoxID,
                      {
                        position: this.wrapper.getElementPosition(commentBoxID),
                        withinReach:
                          anchoredOperatorID === undefined ||
                          this.workflowActionService.isCommentBoxWithinAnchorReach(commentBoxID, anchoredOperatorID),
                      },
                    ];
                  })
                ),
              }
            : undefined;
      });

    fromJointPaperEvent(this.paper, "element:pointermove")
      .pipe(
        filter(() => drag !== undefined),
        untilDestroyed(this)
      )
      .subscribe(() =>
        setTargets(
          _.uniq(
            movedCommentBoxIDs()
              .map(commentBoxID => this.workflowActionService.findCommentBoxAnchorTarget(commentBoxID))
              .filter(isDefined)
          )
        )
      );

    fromJointPaperEvent(this.paper, "element:pointerup")
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        setTargets([]);
        if (drag === undefined || !this.interactive || !movedCommentBoxIDs().includes(drag.pressedID)) {
          // Not a comment box drag, or a click that moved nothing: leave the anchors alone.
          drag = undefined;
          return;
        }
        const starts = drag.starts;
        const commentBoxIDs = movedCommentBoxIDs();
        drag = undefined;
        texeraGraph.bundleActions(() =>
          commentBoxIDs.forEach(commentBoxID =>
            this.workflowActionService.anchorCommentBoxOnDrop(commentBoxID, starts.get(commentBoxID)!.withinReach)
          )
        );
      });
  }

  /**
   * Handles the event where the Delete button is clicked for a Link,
   *  and call workflowAction to delete the corresponding link.
   *
   * We handle link deletion on our own by defining a custom markup.
   * Therefore JointJS doesn't come with default handler for delete an operator,
   *  we need to handle the callback event `tool:remove`.
   */
  private handleViewDeleteLink(): void {
    fromJointPaperEvent(this.paper, "tool:remove")
      .pipe(
        filter(() => this.interactive),
        map(value => value[0])
      )
      .pipe(untilDestroyed(this))
      .subscribe(elementView => {
        this.workflowActionService.deleteLinkWithID(elementView.model.id.toString());
      });
  }

  /**
   * Applies the validation result to the operator's border. Delegates to
   * applyOperatorStateAndBorder so validation, cached-execution-state, and the
   * default-valid case are decided in one place.
   */
  private handleOperatorValidation(): void {
    this.validationWorkflowService
      .getOperatorValidationStream()
      .pipe(untilDestroyed(this))
      .subscribe(value => this.applyOperatorStateAndBorder(value.operatorID, value.validation));

    // Operators already in the graph when this editor mounts produced no add event and won't hit
    // the validation stream until they change, so nothing corrects the border they were drawn
    // with. The operator canvas mounts before the workflow loads and hears every event, so it
    // already looks right; the Form View builds its preview only once opened, leaving operators in
    // unvalidated red with a completed run's colours missing. Repaint only there -- a view that
    // locks the structure is exactly the one that mounts its editor late.
    /* v8 ignore start -- JointJS repaint on a paper that only exists once rendered */
    if (this.structureLocked) {
      this.paintCurrentOperatorState();
    }
    /* v8 ignore stop */
  }

  /* v8 ignore start -- JointJS paper repaint; needs a rendered paper jsdom cannot provide */
  private paintCurrentOperatorState(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getAllOperatorIDs()
      .forEach(operatorID => {
        const statistics = this.workflowStatusService.getCurrentStatistics()[operatorID];
        if (statistics) {
          this.jointUIService.changeOperatorStatistics(this.paper, operatorID, statistics);
        }
        this.applyOperatorStateAndBorder(operatorID, this.validationWorkflowService.validateOperator(operatorID));
      });
  }
  /* v8 ignore stop */

  /**
   * This function is provided to JointJS to disable some invalid connections on the UI.
   * If the connection is invalid, users are not able to connect the links on the UI.
   *
   * https://resources.jointjs.com/docs/jointjs/v2.0/joint.html#dia.Paper.prototype.options.validateConnection
   */
  private validateJointOperatorConnection(
    sourceView: joint.dia.CellView,
    sourceMagnet: SVGElement | undefined,
    targetView: joint.dia.CellView,
    targetMagnet: SVGElement | undefined,
    end: joint.dia.LinkEnd,
    linkView: joint.dia.LinkView
  ): boolean {
    // user cannot draw connection starting from the input port (left side)
    if (sourceMagnet && sourceMagnet.getAttribute("port-group") === "in") {
      return false;
    }

    // user cannot connect to the output port (right side)
    if (targetMagnet && targetMagnet.getAttribute("port-group") === "out") {
      return false;
    }

    const sourceCellID = sourceView.model.id.toString();
    const sourcePortID = sourceMagnet?.getAttribute("port");
    const targetCellID = targetView.model.id.toString();
    const targetPortID = targetMagnet?.getAttribute("port");

    return this.validateOperatorConnection(sourceCellID, sourcePortID, targetCellID, targetPortID);
  }

  private validateOperatorConnection(
    sourceCellID: string,
    sourcePortID: string | null | undefined,
    targetCellID: string,
    targetPortID: string | null | undefined
  ): boolean {
    // cannot connect to itself
    if (sourceCellID === targetCellID) {
      return false;
    }

    // must connect to ports
    if (!sourcePortID || !targetPortID) {
      return false;
    }

    // must connect to operators
    if (
      !this.workflowActionService.getTexeraGraph().hasOperator(sourceCellID) ||
      !this.workflowActionService.getTexeraGraph().hasOperator(targetCellID)
    ) {
      return false;
    }

    // find all the links that are connected to the target operator and port
    const connectedLinksToTargetPort = this.workflowActionService
      .getTexeraGraph()
      .getAllLinks()
      .filter(link => link.target.operatorID === targetCellID && link.target.portID === targetPortID);

    // check if this link already exists, duplicate links are not allowed
    const isDuplicateLink =
      connectedLinksToTargetPort.filter(
        link => link.source.operatorID === sourceCellID && link.source.portID === sourcePortID
      ).length > 0;
    if (isDuplicateLink) {
      return false;
    }

    let disallowMultiInput = false;
    if (this.workflowActionService.getTexeraGraph().hasOperator(targetCellID)) {
      const portIndex = this.workflowActionService
        .getTexeraGraph()
        .getOperator(targetCellID)
        .inputPorts.findIndex(p => p.portID === targetPortID);
      if (portIndex >= 0) {
        const portInfo =
          this.dynamicSchemaService.getDynamicSchema(targetCellID).additionalMetadata.inputPorts[portIndex];
        disallowMultiInput = portInfo?.disallowMultiLinks ?? false;
      }
    }
    return !(connectedLinksToTargetPort.length > 0 && disallowMultiInput);
  }

  /**
   * Deletes currently highlighted operators and groups when user presses the delete key.
   * When the focus is not on root document body, operator should not be deleted
   */
  private handleElementDelete(): void {
    fromEvent<KeyboardEvent>(document, "keydown")
      .pipe(
        filter(() => document.activeElement === document.body),
        filter(() => this.interactive),
        filter(event => event.key === "Backspace" || event.key === "Delete")
      )
      .pipe(untilDestroyed(this))
      .subscribe(() => this.deleteElements());
  }

  private deleteElements(): void {
    // Capture all highlighted IDs before starting deletion to avoid modification during iteration
    const highlightedOperatorIDs = Array.from(this.wrapper.getCurrentHighlightedOperatorIDs());
    const highlightedCommentBoxIDs = Array.from(this.wrapper.getCurrentHighlightedCommentBoxIDs());
    const highlightedLinkIDs = Array.from(this.wrapper.getCurrentHighlightedLinkIDs());

    // Bundle all deletions together for proper undo/redo support
    this.workflowActionService.getTexeraGraph().bundleActions(() => {
      // Delete operators and their connected links
      this.workflowActionService.deleteOperatorsAndLinks(highlightedOperatorIDs);

      // Delete standalone selected links
      highlightedLinkIDs.forEach(highlightedLinkID => {
        // Only delete if the link still exists (might have been deleted with operators)
        if (this.workflowActionService.getTexeraGraph().hasLinkWithID(highlightedLinkID)) {
          this.workflowActionService.deleteLinkWithID(highlightedLinkID);
        }
      });

      // Delete comment boxes
      highlightedCommentBoxIDs.forEach(highlightedCommentBoxID =>
        this.workflowActionService.deleteCommentBox(highlightedCommentBoxID)
      );
    });
  }

  /**
   * Highlight all operators and groups on the graph when user presses command/ctrl + A.
   */
  private handleElementSelectAll(): void {
    fromEvent<KeyboardEvent>(document, "keydown")
      .pipe(
        filter(() => document.activeElement === document.body),
        filter(event => (event.metaKey || event.ctrlKey) && event.key === "a")
      )
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        event.preventDefault();
        const allOperators = this.workflowActionService
          .getTexeraGraph()
          .getAllOperators()
          .map(operator => operator.operatorID);
        const allLinks = this.workflowActionService
          .getTexeraGraph()
          .getAllLinks()
          .map(link => link.linkID);
        const allCommentBoxes = this.workflowActionService
          .getTexeraGraph()
          .getAllCommentBoxes()
          .map(CommentBox => CommentBox.commentBoxID);
        this.wrapper.setMultiSelectMode(allOperators.length + allCommentBoxes.length > 1);
        this.workflowActionService.highlightLinks(allLinks.length > 1, ...allLinks);
        this.workflowActionService.highlightOperators(allOperators.length > 1, ...allOperators);
        this.workflowActionService.highlightCommentBoxes(
          allOperators.length + allCommentBoxes.length > 1,
          ...allCommentBoxes
        );
      });
  }

  /**
   * Caches the currently highlighted operators' info when user
   * triggers the copy event (i.e. presses command/ctrl + c on
   * keyboard or selects copy option from the browser menu).
   */
  private handleElementCopy(): void {
    fromEvent<ClipboardEvent>(document, "copy")
      .pipe(
        filter(_ => document.activeElement === document.body),
        withLatestFrom(this.operatorMenu.highlightedOperators$, this.operatorMenu.highlightedCommentBoxes$),
        untilDestroyed(this)
      )
      .subscribe(([_, highlightedOperators, highlightedCommentBoxes]) => {
        if (highlightedOperators.length > 0 || highlightedCommentBoxes.length > 0) {
          this.operatorMenu.saveHighlightedElements();
        }
      });
  }

  /**
   * Caches the currently highlighted operators' info and deletes it
   * when user triggers the cut event (i.e. presses command/ctrl + x
   * on keyboard or selects cut option from the browser menu).
   */
  private handleElementCut(): void {
    fromEvent<ClipboardEvent>(document, "cut")
      .pipe(
        filter(() => document.activeElement === document.body),
        filter(() => this.interactive),
        withLatestFrom(this.operatorMenu.highlightedOperators$, this.operatorMenu.highlightedCommentBoxes$),
        untilDestroyed(this)
      )
      .subscribe(([_, highlightedOperators, highlightedCommentBoxes]) => {
        if (highlightedOperators.length > 0 || highlightedCommentBoxes.length > 0) {
          this.operatorMenu.saveHighlightedElements();
          this.deleteElements();
        }
      });
  }

  /**
   * Pastes the cached operators onto the workflow graph and highlights them
   * when user triggers the paste event (i.e. presses command/ctrl + v on
   * keyboard or selects paste option from the browser menu).
   */
  private handleElementPaste(): void {
    fromEvent<ClipboardEvent>(document, "paste")
      .pipe(
        filter(() => document.activeElement === document.body),
        filter(() => this.interactive),
        untilDestroyed(this)
      )
      .subscribe(() => this.operatorMenu.performPasteOperation());
  }

  /**
   * handle the events of the cursor enter/leave a jointJS link cell
   *
   * Originally, such "hover -> appear" feature came as a default setting with JointJS library
   * However, in order to achieve conditional disappearance for the breakpoint button,
   * every interaction between the cursor and the link tools, including the delete button,
   * need to be handled manually
   */
  private handleLinkCursorHover(): void {
    // When the cursor hovers over a link, the delete button and the breakpoint button appear
    fromJointPaperEvent(this.paper, "link:mouseenter")
      .pipe(map(value => value[0]))
      .pipe(untilDestroyed(this))
      .subscribe(linkView => {
        // A structure-locked preview (the Form View's) offers neither: the link cannot be removed
        // there, and a breakpoint is a canvas debugging tool. Buttons that do nothing would only
        // suggest the preview can be edited.
        if (this.structureLocked) {
          return;
        }
        // Create an array to hold the tools
        const tools: joint.dia.ToolView[] = [new this.removeButton()];

        // If breakpoints are enabled, also add the breakpoint button
        if (this.config.env.linkBreakpointEnabled) {
          tools.push(new this.breakpointButton());
        }

        const toolsView = new joint.dia.ToolsView({ tools });
        linkView.addTools(toolsView);
      });

    /**
     * When the cursor leaves a link, the delete button disappears.
     */
    fromJointPaperEvent(this.paper, "link:mouseleave")
      .pipe(map(value => value[0]))
      .pipe(untilDestroyed(this))
      .subscribe(elementView => {
        // ensure that the link element exists
        if (this.paper.getModelById(elementView.model.id)) {
          this.paper.getModelById(elementView.model.id).findView(this.paper).hideTools();
          this.paper.getModelById(elementView.model.id).attr({
            ".tool-remove": { display: "none" },
          });
        }
      });
  }

  /**
   * handles events/observables related to the breakpoint
   */
  private handleLinkBreakpoint(): void {
    this.handleLinkBreakpointToolAttachment();
    this.handleLinkBreakpointButtonClick();
    this.handleLinkBreakpointHighlightEvents();
  }

  // when a link is added, append a breakpoint link-tool to its LinkView
  private handleLinkBreakpointToolAttachment(): void {
    this.wrapper
      .getJointLinkCellAddStream()
      .pipe(this.wrapper.jointGraphContext.bufferWhileAsync, untilDestroyed(this))
      .subscribe(link => {
        // No breakpoint tool on a structure-locked preview either (see handleLinkCursorHover).
        if (this.structureLocked) {
          return;
        }
        const linkView = link.findView(this.paper);
        const breakpointButtonTool = this.breakpointButton;
        const breakpointButton = new breakpointButtonTool();
        const toolsView = new joint.dia.ToolsView({
          name: "basic-tools",
          tools: [breakpointButton],
        });
        linkView.addTools(toolsView);
        // tools remain hidden until the cursor hovers over it or a break point is added
        linkView.hideTools();
      });
  }

  /**
   * handles the events of the breakpoint button is clicked for a link
   * and converts that event to a workflow action
   */
  private handleLinkBreakpointButtonClick(): void {
    fromJointPaperEvent(this.paper, "tool:breakpoint")
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        // set the multi-select mode
        this.wrapper.setMultiSelectMode(<boolean>event[1].shiftKey);
        const clickedLinkID = event[0].model.id.toString();
        if (event[1].shiftKey) {
          if (this.wrapper.getCurrentHighlightedLinkIDs().includes(clickedLinkID)) {
            // if the link being clicked is already highlighted, unhighlight it
            this.workflowActionService.unhighlightLinks(clickedLinkID);
          } else if (this.workflowActionService.getTexeraGraph().hasLinkWithID(clickedLinkID)) {
            // highlight the link if the link has not already been highlighted
            this.workflowActionService.highlightLinks(<boolean>event[1].shiftKey, clickedLinkID);
          }
        } else {
          // if user doesn't click on the shift key, highlight only a single link
          if (this.workflowActionService.getTexeraGraph().hasLinkWithID(clickedLinkID)) {
            this.workflowActionService.highlightLinks(<boolean>event[1].shiftKey, clickedLinkID);
          }
        }
      });
  }

  /**
   * Highlight/unhighlight the link according to the observable value received.
   */
  private handleLinkBreakpointHighlightEvents(): void {
    this.wrapper
      .getLinkHighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(linkIDs => {
        linkIDs.forEach(linkID => {
          this.paper.getModelById(linkID).attr({
            ".connection": { stroke: "orange" },
            ".marker-source": { fill: "orange" },
            ".marker-target": { fill: "orange" },
          });
        });
      });

    this.wrapper
      .getLinkUnhighlightStream()
      .pipe(untilDestroyed(this))
      .subscribe(linkIDs => {
        linkIDs.forEach(linkID => {
          if (this.paper.getModelById(linkID)) {
            // ensure that the link still exist
            this.paper.getModelById(linkID).attr({
              ".connection": { stroke: linkPathStrokeColor },
              ".marker-source": { fill: "none" },
              ".marker-target": { fill: "none" },
            });
          }
        });
      });
  }

  /**
   * Handles mouse events to enable shared cursor.
   */
  private handlePointerEvents(): void {
    // A shared cursor is for co-editing the graph; a read-only view shouldn't broadcast one. The
    // Form View otherwise left a stranded dot with the reader's name on the operator canvas, its
    // last mouse position lingering in awareness state after the page was gone.
    /* v8 ignore start -- read-only preview guard; the locked view only mounts once rendered */
    if (this.structureLocked) {
      return;
    }
    /* v8 ignore stop */
    fromEvent<MouseEvent>(this.editor, "mousemove")
      .pipe(untilDestroyed(this))
      .subscribe(e => {
        const jointPoint = this.paper.clientToLocalPoint({ x: e.clientX, y: e.clientY });
        this.workflowActionService.getTexeraGraph().updateSharedModelAwareness("userCursor", jointPoint);
      });
    fromEvent<MouseEvent>(this.editor, "mouseleave")
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.workflowActionService.getTexeraGraph().updateSharedModelAwareness("isActive", false);
      });
    fromEvent<MouseEvent>(this.editor, "mouseenter")
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.workflowActionService.getTexeraGraph().updateSharedModelAwareness("isActive", true);
      });
  }

  private setURLFragment(fragment: string | null): void {
    this.router.navigate([], {
      relativeTo: this.route,
      fragment: fragment !== null ? fragment : undefined,
      preserveFragment: false,
    });
  }

  private handleURLFragment(): void {
    // when operator/link/comment box is highlighted/unhighlighted, update URL fragment
    merge(
      this.wrapper.getJointOperatorHighlightStream(),
      this.wrapper.getJointOperatorUnhighlightStream(),
      this.wrapper.getLinkHighlightStream(),
      this.wrapper.getLinkUnhighlightStream(),
      this.wrapper.getJointCommentBoxHighlightStream(),
      this.wrapper.getJointCommentBoxUnhighlightStream()
    )
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        // add element ID to URL fragment when only one element is highlighted
        // clear URL fragment when no element or multiple elements are highlighted
        //          from state      -> to state
        // case 1a: no highlighted  -> highlight one element
        // case 1b: more than one elements highlighted -> unhighlight some elements so that only one element is highlighted
        // for case 1: set URL fragment to the highlighted element
        // case 2a: one element highlighted -> unhighlight the element
        // case 2b: one element highlighted -> highlight another element
        // for case 2: clear URL fragment
        // other cases, do nothing
        const highlightedIds = this.wrapper.getCurrentHighlightedIDs();
        if (highlightedIds.length === 1) {
          this.setURLFragment(highlightedIds[0]);
        } else {
          this.setURLFragment(null);
        }
      });

    // special case: open comment box when URL fragment is set
    this.workflowActionService
      .getTexeraGraph()
      .getCommentBoxAddStream()
      .pipe(untilDestroyed(this))
      .subscribe(box => {
        if (this.route.snapshot.fragment === box.commentBoxID) {
          this.openCommentBox(box.commentBoxID);
        }
      });
  }
  invokeResize() {
    const resizeEvent = new Event("resize");
    setTimeout(() => {
      window.dispatchEvent(resizeEvent);
    }, 175);
  }

  /**
   * Handles the center event triggered from the group
   */
  private handleCenterEvent(): void {
    const CENTER_OFFSET_RATIO = 0.15; // Offset ratio used to leave margin when centering
    this.workflowActionService
      .getTexeraGraph()
      .getCenterEventStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.workflowActionService.calculateTopLeftOperatorPosition();

        const centerCoord = this.workflowActionService.getCenterPoint();
        const offsetX = this.editor.offsetWidth * CENTER_OFFSET_RATIO;
        const offsetY = this.editor.offsetHeight * CENTER_OFFSET_RATIO;

        const targetCoord = {
          x: centerCoord.x - offsetX,
          y: centerCoord.y - offsetY,
        };

        this.paper.translate(-targetCoord.x, -targetCoord.y);
      });
  }

  /**
   * Handle agent hover highlighting to show "viewed", "added", and "modified" labels on operators
   */
  private handleAgentHoverHighlight(): void {
    const setupAgentHoverSubscription = () => {
      this.agentService
        .getAllAgents()
        .pipe(untilDestroyed(this))
        .subscribe(agents => {
          agents.forEach(agent => {
            // Subscribe to each agent's hover operators stream
            this.agentService
              .getHoveredMessageOperatorsObservable(agent.id)
              .pipe(untilDestroyed(this))
              .subscribe(({ viewedOperatorIds, addedOperatorIds, modifiedOperatorIds }) => {
                // Clear all previous labels first
                this.clearAllAgentActionLabels();

                // Show "viewed" labels on viewed operators
                viewedOperatorIds.forEach(operatorId => {
                  if (this.workflowActionService.getTexeraGraph().hasOperator(operatorId)) {
                    this.jointUIService.showAgentActionLabel(this.paper, operatorId, "viewed", agent.name);
                  }
                });

                // Show "added" labels on added operators
                addedOperatorIds.forEach(operatorId => {
                  if (this.workflowActionService.getTexeraGraph().hasOperator(operatorId)) {
                    this.jointUIService.showAgentActionLabel(this.paper, operatorId, "added", agent.name);
                  }
                });

                // Show "modified" labels on modified operators
                modifiedOperatorIds.forEach(operatorId => {
                  if (this.workflowActionService.getTexeraGraph().hasOperator(operatorId)) {
                    this.jointUIService.showAgentActionLabel(this.paper, operatorId, "modified", agent.name);
                  }
                });
              });
          });
        });
    };

    // Subscribe to agent changes to set up hover subscriptions
    this.agentService.agentChange$.pipe(untilDestroyed(this)).subscribe(() => {
      setupAgentHoverSubscription();
    });

    // Initial setup
    setupAgentHoverSubscription();
  }

  /**
   * Clear all agent action labels from all operators
   */
  private clearAllAgentActionLabels(): void {
    this.workflowActionService
      .getTexeraGraph()
      .getAllOperators()
      .forEach(op => {
        this.jointUIService.hideAgentActionLabel(this.paper, op.operatorID);
      });
  }

  /**
   * Handle the chat button click on operators.
   * Opens a chat popover for the operator to interact with agents.
   */
  private handleOperatorChatButton(): void {
    fromJointPaperEvent(this.paper, "element:chat")
      .pipe(
        map(value => value[0]),
        untilDestroyed(this)
      )
      .subscribe(elementView => {
        const operatorId = elementView.model.id.toString();
        if (!this.workflowActionService.getTexeraGraph().hasOperator(operatorId)) {
          return;
        }

        // Toggle chat popover for this operator
        if (this.chatPopoverOperator?.operatorId === operatorId) {
          // Close if clicking the same operator
          this.chatPopoverOperator = null;
        } else {
          // Open chat popover for this operator
          const operator = this.workflowActionService.getTexeraGraph().getOperator(operatorId);
          const operatorSchema = this.dynamicSchemaService.getDynamicSchema(operatorId);
          const displayName =
            operator.customDisplayName ?? operatorSchema?.additionalMetadata.userFriendlyName ?? operator.operatorType;

          const position = this.getOperatorChatPopoverPosition(operatorId);
          if (position) {
            this.chatPopoverOperator = {
              operatorId,
              displayName,
              position,
            };
            // Results are pulled on demand (not pushed over the socket); refresh
            // the active agent's summaries so the popover shows current data.
            const activeAgentId = this.agentService.getActivelyConnectedAgentIds()[0];
            if (activeAgentId) {
              this.agentService.fetchOperatorResults(activeAgentId);
            }
          }
        }
        this.changeDetectorRef.detectChanges();
      });

    // Close chat popover when clicking on blank area
    fromJointPaperEvent(this.paper, "blank:pointerdown")
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        if (this.chatPopoverOperator) {
          this.closeChatPopover();
        }
      });

    // Update chat popover and context positions when operator moves
    this.paper.model.on("change:position", (cell: joint.dia.Cell) => {
      const cellId = cell.id.toString();

      // Update popover position if the chat operator moves
      if (this.chatPopoverOperator && cellId === this.chatPopoverOperator.operatorId) {
        const position = this.getOperatorChatPopoverPosition(this.chatPopoverOperator.operatorId);
        if (position) {
          this.chatPopoverOperator = { ...this.chatPopoverOperator, position };
        }
      }

      this.changeDetectorRef.detectChanges();
    });

    // Update position on zoom/pan
    this.wrapper
      .getWorkflowEditorZoomStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        if (this.chatPopoverOperator) {
          const position = this.getOperatorChatPopoverPosition(this.chatPopoverOperator.operatorId);
          if (position) {
            this.chatPopoverOperator = { ...this.chatPopoverOperator, position };
          }
        }

        this.changeDetectorRef.detectChanges();
      });
  }

  /**
   * Screen position of a point on an operator's bounding box, applying the
   * paper's current zoom and pan.
   *
   * `anchorX` / `anchorY` pick the point in box-relative fractions (0 is the
   * left/top edge, 0.5 the center, 1 the right/bottom edge), and `offsetX` /
   * `offsetY` nudge it afterwards in screen pixels. Every floating overlay
   * anchored to an operator (chat popover, next-operator suggestions, result
   * preview card and pinned result windows) goes through here, so the
   * paper-to-screen transform is defined once rather than re-derived per overlay.
   *
   * Returns null when the operator has no cell on the paper.
   */
  private getOperatorAnchorPosition(
    operatorId: string,
    anchor: { anchorX: number; anchorY: number; offsetX?: number; offsetY?: number }
  ): { x: number; y: number } | null {
    const jointCell = this.paper.getModelById(operatorId);
    if (!jointCell) {
      return null;
    }

    const bbox = jointCell.getBBox();
    const scale = this.paper.scale();
    const translate = this.paper.translate();

    return {
      x: (bbox.x + bbox.width * anchor.anchorX) * scale.sx + translate.tx + (anchor.offsetX ?? 0),
      y: (bbox.y + bbox.height * anchor.anchorY) * scale.sy + translate.ty + (anchor.offsetY ?? 0),
    };
  }

  /**
   * Get the screen position for the chat popover relative to an operator:
   * below the operator, centered horizontally, dropped far enough to clear the
   * display-name text under the operator box.
   */
  private getOperatorChatPopoverPosition(operatorId: string): { x: number; y: number } | null {
    return this.getOperatorAnchorPosition(operatorId, {
      anchorX: 0.5,
      anchorY: 1,
      offsetY: WorkflowEditorComponent.CHAT_POPOVER_GAP_Y,
    });
  }

  /**
   * Close the chat popover.
   */
  closeChatPopover(): void {
    this.chatPopoverOperator = null;
    this.changeDetectorRef.detectChanges();
  }

  getOperatorSampleTuples(operatorId: string): ReadonlyArray<IndexedTuple> | undefined {
    return this.operatorSummaries.get(operatorId)?.resultSummary?.sampleTuples;
  }

  getOperatorResultMode(operatorId: string): WebOutputMode | undefined {
    return this.operatorSummaries.get(operatorId)?.resultSummary?.resultMode;
  }

  isOperatorVisualization(operatorId: string): boolean {
    return this.getOperatorResultMode(operatorId)?.type === "SetSnapshotMode";
  }

  /**
   * Ambient operator recommender (apache/texera#5240). When the user drops an
   * operator onto the canvas, ask the recommender for likely next operators and
   * float them as suggestion chips on the operator's output port; clicking one
   * materializes it. The whole feature is opt-in and self-effacing: if it is
   * disabled or the backend returns nothing, the canvas is untouched.
   */
  private handleNextOperatorSuggestions(): void {
    if (!this.operatorRecommendationService.isEnabled()) {
      return;
    }

    // Repositioning is throttled: change:position fires once per drag frame.
    this.repositionNextOperatorSuggestion$
      .pipe(auditTime(100), untilDestroyed(this))
      .subscribe(() => this.repositionNextOperatorSuggestions());

    // Every suggestion request (from a drop or from chaining after a click)
    // goes through this one pipeline. switchMap unsubscribes the previous
    // request, so a slow response can neither overwrite newer suggestions nor
    // re-open the overlay after the user dismissed it; `null` means "cancel".
    this.nextOperatorSuggestionRequest$
      .pipe(
        switchMap(request =>
          request === null
            ? of(null)
            : this.operatorRecommendationService
                .getRecommendations(request.operator, request.sourceOutputPortID)
                .pipe(map(recommendations => ({ ...request, recommendations })))
        ),
        untilDestroyed(this)
      )
      .subscribe(result => this.showNextOperatorSuggestions(result));

    // Trigger: the user interactively dropped an operator onto the canvas.
    // Deliberately not the graph's operator-add stream, which also fires on
    // workflow load, undo/redo, paste, and remote co-editor edits (none of
    // which are a user authoring a next step).
    this.dragDropService.operatorDropStream
      .pipe(untilDestroyed(this))
      .subscribe(operator => this.requestNextOperatorSuggestionsFor(operator));

    // Dismiss when the user clicks on blank canvas.
    fromJointPaperEvent(this.paper, "blank:pointerdown")
      .pipe(untilDestroyed(this))
      .subscribe(() => this.closeNextOperatorSuggestions());

    // Dismiss when the canvas is frozen: during execution, version preview, or a
    // read-only view. Materializing writes to the shared model, and undo refuses
    // while the lock is on, so a click here could not be undone; the chips must
    // not stay on screen looking clickable either.
    this.workflowActionService
      .getWorkflowModificationEnabledStream()
      .pipe(untilDestroyed(this))
      .subscribe(enabled => {
        if (!enabled) {
          this.closeNextOperatorSuggestions();
        }
      });

    // Dismiss if the anchor operator is deleted out from under the suggestions.
    this.workflowActionService
      .getTexeraGraph()
      .getOperatorDeleteStream()
      .pipe(untilDestroyed(this))
      .subscribe(({ deletedOperatorID }) => {
        if (this.nextOperatorSuggestion?.operatorId === deletedOperatorID) {
          this.closeNextOperatorSuggestions();
        }
      });

    // Dismiss when a link leaves the anchor port. Hand-drawing one starts as a
    // magnet drag on the port, which never fires blank:pointerdown, and a
    // co-editor's link arrives with no local gesture at all.
    this.workflowActionService
      .getTexeraGraph()
      .getLinkAddStream()
      .pipe(untilDestroyed(this))
      .subscribe(link => {
        const suggestion = this.nextOperatorSuggestion;
        if (
          suggestion &&
          link.source.operatorID === suggestion.operatorId &&
          link.source.portID === suggestion.sourceOutputPortID
        ) {
          this.closeNextOperatorSuggestions();
        }
      });

    // Keep the suggestions anchored to the operator's output port as it moves.
    fromJointGraphCellEvent(this.paper.model, "change:position")
      .pipe(untilDestroyed(this))
      .subscribe(cell => {
        if (this.nextOperatorSuggestion && cell.id.toString() === this.nextOperatorSuggestion.operatorId) {
          this.repositionNextOperatorSuggestion$.next();
        }
      });

    // Keep the suggestions anchored when the canvas zooms or pans, whatever
    // moved it: zoom buttons, blank-canvas drag, Center View, the mini-map, or
    // resetting zoom and offset all go through paper.scale / paper.translate.
    merge(fromJointPaperEvent(this.paper, "translate"), fromJointPaperEvent(this.paper, "scale"))
      .pipe(untilDestroyed(this))
      .subscribe(() => this.repositionNextOperatorSuggestions());
  }

  /** Ask for suggestions on `operator`, cancelling whatever was in flight. */
  private requestNextOperatorSuggestionsFor(operator: OperatorPredicate): void {
    this.closeNextOperatorSuggestions();
    // Suggest for the first output port that has nothing leaving it. A drop can
    // arrive already wired (onto an existing edge, or auto-linked to a nearby
    // operator), and a wired port already has its next step, so suggesting
    // there would be noise and could land on top of that successor. A
    // multi-output operator such as Split still gets suggestions for its free
    // port. No ports, or all of them wired, means nothing to ask for.
    const sourceOutputPortID = operator.outputPorts.find(
      port => !this.isOutputPortLinked(operator.operatorID, port.portID)
    )?.portID;
    if (sourceOutputPortID === undefined) {
      return;
    }
    this.nextOperatorSuggestionRequest$.next({ operator, sourceOutputPortID });
  }

  /** Whether `portID` on `operatorID` already has a link leaving it. */
  private isOutputPortLinked(operatorID: string, portID: string): boolean {
    return this.workflowActionService
      .getTexeraGraph()
      .getAllLinks()
      .some(link => link.source.operatorID === operatorID && link.source.portID === portID);
  }

  /** Render the result of the most recent, uncancelled suggestion request. */
  private showNextOperatorSuggestions(
    result: {
      operator: OperatorPredicate;
      sourceOutputPortID: string;
      recommendations: OperatorRecommendation[];
    } | null
  ): void {
    if (result === null || result.recommendations.length === 0) {
      return;
    }
    const { operator, sourceOutputPortID, recommendations } = result;
    // While the request was in flight the operator may have been deleted, or a
    // link may have left the port (the link-add listener only dismisses chips
    // that are already showing).
    if (
      !this.workflowActionService.getTexeraGraph().hasOperator(operator.operatorID) ||
      this.isOutputPortLinked(operator.operatorID, sourceOutputPortID)
    ) {
      return;
    }
    const position = this.getNextOperatorSuggestionPosition(operator.operatorID, sourceOutputPortID);
    if (!position) {
      return;
    }
    this.nextOperatorSuggestion = {
      operatorId: operator.operatorID,
      sourceOutputPortID,
      position,
      recommendations,
    };
    this.changeDetectorRef.detectChanges();
  }

  /**
   * Materialize a clicked suggestion into a real operator wired onto the
   * source operator's output port, then suggest what could follow that new
   * operator in turn: accepting a suggestion leaves the canvas ready for the
   * next one, the way accepting a code completion does.
   */
  materializeNextOperatorSuggestion(recommendation: OperatorRecommendation): void {
    if (!this.nextOperatorSuggestion) {
      return;
    }
    const graph = this.workflowActionService.getTexeraGraph();
    let newOperatorID: string | undefined;
    // Re-check state the chips cannot see: the lock can engage between render
    // and click. The operator and port checks are belt-and-braces, since the
    // delete and link-add listeners above already dismiss the chips; without
    // the port check a stray click would add a second successor on that port.
    if (
      this.workflowActionService.checkWorkflowModificationEnabled() &&
      graph.hasOperator(this.nextOperatorSuggestion.operatorId) &&
      !this.isOutputPortLinked(this.nextOperatorSuggestion.operatorId, this.nextOperatorSuggestion.sourceOutputPortID)
    ) {
      const sourceOperator = graph.getOperator(this.nextOperatorSuggestion.operatorId);
      newOperatorID = this.operatorRecommendationService.materialize(
        sourceOperator,
        this.nextOperatorSuggestion.sourceOutputPortID,
        recommendation
      );
    }
    this.closeNextOperatorSuggestions();

    // Chaining has to be explicit: a materialized operator reaches the graph
    // through addOperatorsAndLinks, not through a drop, so the drop-gated
    // trigger above will never fire for it.
    if (newOperatorID !== undefined && graph.hasOperator(newOperatorID)) {
      this.requestNextOperatorSuggestionsFor(graph.getOperator(newOperatorID));
    }
  }

  private closeNextOperatorSuggestions(): void {
    // Cancel any in-flight request too: nulling the state alone would let a
    // late response re-open the overlay the user just dismissed.
    this.nextOperatorSuggestionRequest$.next(null);
    if (this.nextOperatorSuggestion) {
      this.nextOperatorSuggestion = null;
      this.changeDetectorRef.detectChanges();
    }
  }

  private repositionNextOperatorSuggestions(): void {
    if (!this.nextOperatorSuggestion) {
      return;
    }
    const position = this.getNextOperatorSuggestionPosition(
      this.nextOperatorSuggestion.operatorId,
      this.nextOperatorSuggestion.sourceOutputPortID
    );
    const prev = this.nextOperatorSuggestion.position;
    if (!position || (position.x === prev.x && position.y === prev.y)) {
      return;
    }
    this.nextOperatorSuggestion = { ...this.nextOperatorSuggestion, position };
    this.changeDetectorRef.detectChanges();
  }

  /**
   * Screen position for the suggestions: just off the right edge of the
   * operator (the direction output ports face), level with the given output
   * port. Falls back to the vertical center if the port has no position.
   */
  private getNextOperatorSuggestionPosition(
    operatorId: string,
    sourceOutputPortID: string
  ): { x: number; y: number } | null {
    const cell = this.paper.getModelById(operatorId);
    let anchorY = 0.5;
    if (cell?.isElement()) {
      const element = cell as joint.dia.Element;
      const portY = element.getPortsPositions("out")[sourceOutputPortID]?.y;
      const height = element.size().height;
      if (portY !== undefined && height > 0) {
        anchorY = portY / height;
      }
    }
    return this.getOperatorAnchorPosition(operatorId, {
      anchorX: 1,
      anchorY,
      offsetX: WorkflowEditorComponent.NEXT_OPERATOR_SUGGESTION_GAP_X,
    });
  }

  /**
   * Info button on link between operator shown when user hovers over links
   */
  private static getBreakpointButton(): new () => joint.linkTools.Button {
    return joint.linkTools.Button.extend({
      name: "info-button",
      options: {
        markup: [
          {
            tagName: "circle",
            selector: "info-button",
            attributes: {
              r: 10,
              fill: "#001DFF",
              cursor: "pointer",
            },
          },
          {
            tagName: "path",
            selector: "icon",
            attributes: {
              d: "M -2 4 2 4 M 0 3 0 0 M -2 -1 1 -1 M -1 -4 1 -4",
              fill: "none",
              stroke: "#FFFFFF",
              "stroke-width": 2,
              "pointer-events": "none",
            },
          },
        ],
        distance: -60,
        offset: 0,
        action: function (event: JQuery.Event, linkView: joint.dia.LinkView) {
          // when this button is clicked, it triggers an joint paper event
          if (linkView.paper) {
            linkView.paper.trigger("tool:breakpoint", linkView, event);
          }
        },
      },
    });
  }

  /**
   * Remove button on link between operator shown when user hovers over links
   */
  private static RemoveButton: new () => joint.linkTools.Button;

  private static getRemoveButton(): new () => joint.linkTools.Button {
    if (!WorkflowEditorComponent.RemoveButton) {
      WorkflowEditorComponent.RemoveButton = joint.linkTools.Button.extend({
        name: "remove-button",
        options: {
          markup: [
            {
              tagName: "circle",
              selector: "button",
              attributes: {
                r: 9,
                fill: "none",
                stroke: "#D8656A",
                "stroke-width": 2,
                "pointer-events": "visibleFill",
                cursor: "pointer",
              },
            },
            {
              tagName: "path",
              selector: "icon",
              attributes: {
                d: "M -4 -4 L 4 4 M 4 -4 L -4 4",
                fill: "none",
                stroke: "#D8656A",
                "stroke-width": 2,
                "stroke-linecap": "round",
                "pointer-events": "none",
              },
            },
          ],
          distance: -90,
          offset: 0,
          action: function (evt: JQuery.Event, linkView: joint.dia.LinkView) {
            if (linkView.paper) {
              linkView.paper.trigger("tool:remove", linkView, evt);
            }
          },
        },
      });
    }

    return WorkflowEditorComponent.RemoveButton;
  }
}
