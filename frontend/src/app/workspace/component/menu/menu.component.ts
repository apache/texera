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

import { DatePipe, Location, NgIf, NgFor, NgTemplateOutlet, AsyncPipe } from "@angular/common";
import { Component, ElementRef, Input, OnDestroy, OnInit, TemplateRef, ViewChild } from "@angular/core";
import { Router, RouterLink } from "@angular/router";
import { UserService } from "../../../common/service/user/user.service";
import { WorkflowPersistService } from "../../../common/service/workflow-persist/workflow-persist.service";
import { exportedWorkflow, Workflow, WorkflowContent } from "../../../common/type/workflow";
import { ExecuteWorkflowService } from "../../service/execute-workflow/execute-workflow.service";
import { UndoRedoService } from "../../service/undo-redo/undo-redo.service";
import { ValidationWorkflowService } from "../../service/validation/validation-workflow.service";
import { WorkflowActionService } from "../../service/workflow-graph/model/workflow-action.service";
import { ExecutionState } from "../../types/execute-workflow.interface";
import { HeatmapView } from "../../service/heatmap/heatmap-scoring";
import { loadPersistedHeatmapView, savePersistedHeatmapView } from "../../service/heatmap/heatmap-overlay-persistence";
import { WorkflowWebsocketService } from "../../service/workflow-websocket/workflow-websocket.service";
import { WorkflowResultExportService } from "../../service/workflow-result-export/workflow-result-export.service";
import { catchError, debounceTime, tap, timeout } from "rxjs/operators";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { WorkflowUtilService } from "../../service/workflow-graph/util/workflow-util.service";
import { WorkflowVersionService } from "../../../dashboard/service/user/workflow-version/workflow-version.service";
import { FileSaverService } from "../../../dashboard/service/user/file/file-saver.service";
import { NotificationService } from "src/app/common/service/notification/notification.service";
import { OperatorMenuService } from "../../service/operator-menu/operator-menu.service";
import { CoeditorPresenceService } from "../../service/workflow-graph/model/coeditor-presence.service";
import { firstValueFrom, of } from "rxjs";
import { NzModalService } from "ng-zorro-antd/modal";
import { ResultExportationComponent } from "../result-exportation/result-exportation.component";
import { ReportGenerationService } from "../../service/report-generation/report-generation.service";
import { WorkflowToPythonService } from "../../../dashboard/service/user/workflow-to-python/workflow-to-python.service";
import { ShareAccessComponent } from "src/app/dashboard/component/user/share-access/share-access.component";
import { PanelService } from "../../service/panel/panel.service";
import { USER_WORKFLOW, workspaceFormUrl } from "../../../app-routing.constant";
import { ComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { WarehouseService } from "../../../common/service/warehouse/warehouse.service";
import { ComputingUnitState } from "../../../common/type/computing-unit-connection.interface";
import { unavailableComputingUnitReason } from "../../../common/util/computing-unit.util";
import { ComputingUnitSelectionComponent } from "../power-button/computing-unit-selection.component";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { DashboardWorkflowComputingUnit } from "../../../common/type/workflow-computing-unit";
import { Privilege } from "../../../dashboard/type/share-access.interface";
import { MarkdownDescriptionComponent } from "../../../dashboard/component/user/markdown-description/markdown-description.component";
import { NzSpaceCompactItemDirective, NzSpaceCompactComponent } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzAvatarComponent } from "ng-zorro-antd/avatar";
import { FormsModule } from "@angular/forms";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { CoeditorUserIconComponent } from "./coeditor-user-icon/coeditor-user-icon.component";
import { UserIconComponent } from "../../../dashboard/component/user/user-icon/user-icon.component";
import { NzDropdownDirective, NzDropdownMenuComponent } from "ng-zorro-antd/dropdown";
import { NzMenuDirective, NzMenuItemComponent } from "ng-zorro-antd/menu";
import { NzCheckboxComponent } from "ng-zorro-antd/checkbox";
import { NzRadioComponent, NzRadioGroupComponent } from "ng-zorro-antd/radio";
import { NzPopoverDirective } from "ng-zorro-antd/popover";
import { NzSwitchComponent } from "ng-zorro-antd/switch";
import { NzBadgeComponent } from "ng-zorro-antd/badge";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { JupyterPanelService } from "../../service/jupyter-panel/jupyter-panel.service";
import { WorkflowCompilingService } from "../../service/compile-workflow/workflow-compiling.service";
import { CompilationState } from "../../types/workflow-compiling.interface";
import JSZip from "jszip";

/**
 * MenuComponent is the top level menu bar that shows
 *  the Texera title and workflow execution button
 *
 * This Component will be the only Component capable of executing
 *  the workflow in the WorkflowEditor Component.
 *
 * Clicking the run button on the top-right hand corner will begin
 *  the execution. During execution, the run button will be replaced
 *  with a pause/resume button to show that graph is under execution.
 *
 * @author Zuozhi Wang
 * @author Henry Chen
 *
 */
/**
 * How long the Form View hand-over waits for the save queue to drain after its own save has
 * completed (see saveThenOpenFormView). Long enough for a slow save queued behind it to land,
 * short enough that a request which never answers does not read as a hang.
 */
export const HANDOVER_DRAIN_TIMEOUT_MS = 10_000;
/** What the bounded wait yields past the bound, in place of the drain. */
const DRAIN_TIMED_OUT = "drain timed out" as const;

@UntilDestroy()
@Component({
  selector: "texera-menu",
  templateUrl: "menu.component.html",
  styleUrls: ["menu.component.scss"],
  imports: [
    NgIf,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    ɵNzTransitionPatchDirective,
    NzIconDirective,
    NzAvatarComponent,
    FormsModule,
    NzWaveDirective,
    NgFor,
    CoeditorUserIconComponent,
    UserIconComponent,
    RouterLink,
    NzDropdownDirective,
    NzDropdownMenuComponent,
    NzMenuDirective,
    NzMenuItemComponent,
    NzCheckboxComponent,
    NzRadioComponent,
    NzRadioGroupComponent,
    NgTemplateOutlet,
    ComputingUnitSelectionComponent,
    NzPopoverDirective,
    NzSwitchComponent,
    NzBadgeComponent,
    NzTooltipDirective,
    DatePipe,
    NzSpaceCompactComponent,
    AsyncPipe,
  ],
})
export class MenuComponent implements OnInit, OnDestroy {
  public executionState: ExecutionState; // set this to true when the workflow is started
  public ExecutionState = ExecutionState; // make Angular HTML access enum definition
  public ComputingUnitState = ComputingUnitState; // make Angular HTML access enum definition
  public isWorkflowValid: boolean = true; // this will check whether the workflow error or not
  public isWorkflowEmpty: boolean = false;
  // whether the last compilation of the workflow failed. A workflow that cannot compile cannot be executed,
  // so it is treated the same way as one that fails the schema / port validation.
  public isWorkflowCompilable: boolean = true;
  public isSaving: boolean = false;
  /** A Form View hand-over is in progress (saving, then the route); a second click is a no-op. */
  private handingOverToFormView = false;
  /** An edit has been reported since the hand-over's last save snapshot (see onClickOpenFormView). */
  private editedSinceSwitchSnapshot = false;
  public isWorkflowModifiable: boolean = false;
  public workflowId?: number;
  public isExportDeactivate: boolean = false;
  public showRegion: boolean = false;
  public showGrid: boolean = false;
  public showNumWorkers: boolean = false;
  public showStatus: boolean = false;
  public showHeatmap: boolean = false;
  public showResultPreview: boolean = true;
  public heatmapView: HeatmapView = HeatmapView.Runtime;
  public HeatmapView = HeatmapView; // make Angular HTML access enum definition
  protected readonly USER_WORKFLOW = USER_WORKFLOW;

  @Input() public writeAccess: boolean = false;
  @Input() public autoSaveState: string = "";
  @Input() public currentWorkflowName: string = ""; // reset workflowName
  @Input() public currentExecutionName: string = ""; // reset executionName
  @Input() public particularVersionDate: string = ""; // placeholder for the metadata information of a particular workflow version
  @ViewChild("workflowNameInput") workflowNameInput: ElementRef<HTMLInputElement> | undefined;
  @ViewChild("workflowPythonScriptModal", { static: true }) workflowPythonScriptModal?: TemplateRef<void>;

  // variable bound with HTML to decide if the running spinner should show
  public runButtonText = "Run";
  public runIcon = "play-circle";
  public runDisable = false;

  public executionDuration = 0;

  // flag to display a particular version in the current canvas
  public displayParticularWorkflowVersion: boolean = false;
  public onClickRunHandler: () => void;

  // Computing unit status variables
  public selectedComputingUnit: DashboardWorkflowComputingUnit | null = null;
  public computingUnitStatus: ComputingUnitState = ComputingUnitState.NoComputingUnit;

  @ViewChild(ComputingUnitSelectionComponent) computingUnitSelectionComponent!: ComputingUnitSelectionComponent;

  constructor(
    public executeWorkflowService: ExecuteWorkflowService,
    public workflowActionService: WorkflowActionService,
    public workflowWebsocketService: WorkflowWebsocketService,
    private location: Location,
    public undoRedoService: UndoRedoService,
    public validationWorkflowService: ValidationWorkflowService,
    private workflowCompilingService: WorkflowCompilingService,
    public workflowPersistService: WorkflowPersistService,
    public workflowVersionService: WorkflowVersionService,
    public userService: UserService,
    private datePipe: DatePipe,
    public workflowResultExportService: WorkflowResultExportService,
    public workflowUtilService: WorkflowUtilService,
    private notificationService: NotificationService,
    public operatorMenu: OperatorMenuService,
    public coeditorPresenceService: CoeditorPresenceService,
    private modalService: NzModalService,
    private reportGenerationService: ReportGenerationService,
    private panelService: PanelService,
    private computingUnitStatusService: ComputingUnitStatusService,
    private warehouseService: WarehouseService,
    protected config: GuiConfigService,
    private router: Router,
    private workflowToPythonService: WorkflowToPythonService,
    private jupyterPanelService: JupyterPanelService,
    private fileSaverService: FileSaverService
  ) {
    // From the service, not from the engine's event directly: that event arrives twice in a whole
    // run, so a timer hung off it never started for a menu that mounted in between -- which is what
    // a routed switch between the canvas and the Form View makes. The service anchors the clock and
    // ticks it, and replays the current value to whoever subscribes.
    executeWorkflowService
      .getExecutionDurationStream()
      .pipe(untilDestroyed(this))
      .subscribe(duration => (this.executionDuration = duration));
    this.executionState = executeWorkflowService.getExecutionState().state;
    // return the run button after the execution is finished, either
    //  when the value is valid or invalid
    const initBehavior = this.getRunButtonBehavior();
    this.runButtonText = initBehavior.text;
    this.runIcon = initBehavior.icon;
    this.runDisable = initBehavior.disable;
    this.onClickRunHandler = initBehavior.onClick;
    this.registerWorkflowModifiableChangedHandler();
    this.registerWorkflowIdUpdateHandler();

    // Subscribe to computing unit
    this.subscribeToComputingUnitSelection();
    this.subscribeToComputingUnitStatus();
  }

  public ngOnInit(): void {
    this.restorePersistedHeatmapOverlay();
    this.showResultPreview = this.workflowActionService.getJointGraphWrapper().isResultPreviewEnabled();
    // The export flags are reset when a menu is destroyed, which is right when the workspace is
    // left and wrong when a workflow's two views hand over and the results are kept. Recompute
    // from what is in hand, so a menu arriving on retained results does not offer a dead button.
    this.workflowResultExportService.refreshExportAvailability();
    // Marks an edit for the Form View hand-over (see onClickOpenFormView): set the moment an edit is
    // reported, before the autosave debounce, cleared when the switch's save snapshots the workflow.
    this.workflowActionService
      .workflowChanged()
      .pipe(untilDestroyed(this))
      .subscribe(() => (this.editedSinceSwitchSnapshot = true));

    this.executeWorkflowService
      .getExecutionStateStream()
      .pipe(untilDestroyed(this))
      .subscribe(event => {
        this.executionState = event.current.state;
        this.applyRunButtonBehavior(this.getRunButtonBehavior());
      });

    // set the map of operatorStatusMap
    this.validationWorkflowService
      .getWorkflowValidationErrorStream()
      .pipe(untilDestroyed(this))
      .subscribe(value => {
        this.isWorkflowEmpty = value.workflowEmpty;
        this.isWorkflowValid = Object.keys(value.errors).length === 0;
        this.applyRunButtonBehavior(this.getRunButtonBehavior());
      });

    // the compilation errors are reported per operator on the canvas and in the result panel, but a workflow
    // that cannot compile cannot be executed either, so the run button has to reflect the compilation state too
    this.workflowCompilingService
      .getCompilationStateInfoChangedStream()
      .pipe(untilDestroyed(this))
      .subscribe(state => {
        this.isWorkflowCompilable = state !== CompilationState.Failed;
        this.applyRunButtonBehavior(this.getRunButtonBehavior());
      });

    // Subscribe to WorkflowResultExportService observable
    this.workflowResultExportService
      .getExportOnAllOperatorsStatusStream()
      .pipe(untilDestroyed(this))
      .subscribe(hasResultToExport => {
        this.isExportDeactivate = !this.config.env.exportExecutionResultEnabled || !hasResultToExport;
      });

    this.registerWorkflowMetadataDisplayRefresh();
    this.handleWorkflowVersionDisplay();
  }

  ngOnDestroy(): void {
    this.workflowResultExportService.resetFlags();
  }

  private subscribeToComputingUnitSelection(): void {
    this.computingUnitStatusService
      .getSelectedComputingUnit()
      .pipe(untilDestroyed(this))
      .subscribe(unit => {
        this.selectedComputingUnit = unit;
      });
  }

  /**
   * Subscribe to computing unit status changes from the ComputingUnitStatusService
   */
  private subscribeToComputingUnitStatus(): void {
    // Subscribe to get the computing unit status
    this.computingUnitStatusService
      .getStatus()
      .pipe(untilDestroyed(this))
      .subscribe(status => {
        this.computingUnitStatus = status;
        this.applyRunButtonBehavior(this.getRunButtonBehavior());
      });

    // The warehouse pick also feeds getRunButtonBehavior (#7817); without this
    // the snapshot keeps saying "Run" after the load leaves no warehouse, and
    // "Create Warehouse" after one is created. Every relevant transition ends
    // in a selectWarehouse call, so the pick stream covers them all.
    this.warehouseService
      .getSelectedWarehouseId()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.applyRunButtonBehavior(this.getRunButtonBehavior());
      });
  }

  /**
   * Dynamically adjusts the width of the workflow name input field
   * by creating a hidden span element to measure the text width.
   */
  public adjustWorkflowNameWidth(): void {
    const input = this.workflowNameInput?.nativeElement;
    if (!input) return;

    const tempSpan = document.createElement("span");
    tempSpan.style.visibility = "hidden";
    tempSpan.style.position = "absolute";
    tempSpan.style.whiteSpace = "pre";
    tempSpan.style.font = getComputedStyle(input).font;
    tempSpan.textContent = input.value || input.placeholder;

    document.body.appendChild(tempSpan);
    const width = Math.min(tempSpan.offsetWidth + 20, 800); // +20 for padding
    input.style.width = `${width}px`;
    document.body.removeChild(tempSpan);
  }

  toggleResultPreview() {
    this.workflowActionService.getJointGraphWrapper().setResultPreviewEnabled(this.showResultPreview);
  }

  toggleNumWorkers() {
    this.workflowActionService
      .getJointGraphWrapper()
      .mainPaper.el.classList.toggle("hide-worker-count", !this.showNumWorkers);
    this.applyOperatorStatusPosition();
  }

  toggleStatus() {
    this.workflowActionService
      .getJointGraphWrapper()
      .mainPaper.el.classList.toggle("hide-operator-status", !this.showStatus);
    this.applyOperatorStatusPosition();
  }

  private applyOperatorStatusPosition(): void {
    const refY = this.showNumWorkers ? -55 : -35;
    const paperModel = this.workflowActionService.getJointGraphWrapper().mainPaper.model as any;
    paperModel.getElements().forEach((el: any) => {
      el.attr(".texera-operator-state/ref-x", -10);
      el.attr(".texera-operator-state/ref-y", refY);
    });
  }

  /**
   * The workflow id only arrives with the workflow: the canvas resets to `DEFAULT_WORKFLOW` (wid 0)
   * on every load, so until the fetch lands there is nothing to share. Opening the dialog in that
   * window asked the backend about workflow 0 and came back without a Private/Public choice, which
   * is the gesture issue #8599 reports. The button is disabled for the same window.
   */
  public async onClickOpenShareAccess(): Promise<void> {
    if (!this.workflowId) {
      return;
    }
    const modalRef = this.modalService.create({
      nzContent: ShareAccessComponent,
      nzData: {
        writeAccess: this.writeAccess,
        type: "workflow",
        id: this.workflowId,
        allOwners: await firstValueFrom(this.workflowPersistService.retrieveOwners()),
        inWorkspace: true,
      },
      nzFooter: null,
      nzTitle: "Share this workflow with others",
      nzCentered: true,
      nzWidth: "800px",
    });

    modalRef.afterClose.pipe(untilDestroyed(this)).subscribe(result => {
      if (result?.userRevokedOwnAccess) {
        this.router.navigate([USER_WORKFLOW]);
      }
    });
  }

  // apply a behavior to the run button via bound variables
  public applyRunButtonBehavior(behavior: { text: string; icon: string; disable: boolean; onClick: () => void }) {
    this.runButtonText = behavior.text;
    this.runIcon = behavior.icon;
    this.runDisable = behavior.disable;
    this.onClickRunHandler = behavior.onClick;
  }

  // the execution states in which the run button starts a new run rather than controlling one
  private buttonStartsRun(): boolean {
    return [
      ExecutionState.Uninitialized,
      ExecutionState.Completed,
      ExecutionState.Terminated,
      ExecutionState.Killed,
      ExecutionState.Failed,
    ].includes(this.executionState);
  }

  public getRunButtonBehavior(): {
    text: string;
    icon: string;
    disable: boolean;
    onClick: () => void;
  } {
    // If workflow is invalid, always disable and show "Invalid Workflow". A failed compile
    // does the same, but only where the button would start a run: a compile can answer
    // after the run started, and it must not take Pause/Resume away from that run.
    if (!this.isWorkflowValid || (!this.isWorkflowCompilable && this.buttonStartsRun())) {
      return {
        text: "Invalid Workflow",
        icon: "warning",
        disable: true,
        onClick: () => {},
      };
    }

    // If workflow is empty, always disable and show "Empty Workflow"
    if (this.isWorkflowEmpty) {
      return {
        text: "Empty Workflow",
        icon: "info-circle",
        disable: true,
        onClick: () => {},
      };
    }

    // Checked before the "Connecting" branch below, which would otherwise spin forever:
    // these units are not coming back.
    const unavailableReason = unavailableComputingUnitReason(this.computingUnitStatus);
    if (unavailableReason === "terminating") {
      return {
        text: "Shutting Down",
        icon: "loading",
        disable: true,
        onClick: () => {},
      };
    }
    if (unavailableReason === "unavailable") {
      return {
        text: "Unit Unavailable",
        icon: "warning",
        disable: true,
        onClick: () => {},
      };
    }

    // This handles the case where a unit exists but we're not connected to it
    if (this.computingUnitStatus !== ComputingUnitState.NoComputingUnit && !this.workflowWebsocketService.isConnected) {
      return {
        text: "Connecting",
        icon: "loading",
        disable: true,
        onClick: () => {},
      };
    }

    // No computing unit: name the thing that is missing, the way the warehouse
    // gate below does, and let the click open the create dialog.
    if (this.computingUnitStatus === ComputingUnitState.NoComputingUnit) {
      return {
        text: "Computing Unit",
        icon: "plus-circle",
        disable: false,
        onClick: () => this.runWorkflow(),
      };
    }

    // Per-user warehouses enabled but none to write to (#7817): mirror the
    // Connect state above — same word as the picker's own empty state, and
    // runWorkflow() routes
    // the click into the create-warehouse modal. Only in the states whose
    // button would start a run: mid-execution the button is Pause/Resume/Kill,
    // and losing the last warehouse must not take that control away.
    if (this.computingUnitSelectionComponent?.warehouseRequiredButMissing && this.buttonStartsRun()) {
      return {
        text: "Warehouse",
        icon: "plus-circle",
        disable: false,
        onClick: () => this.runWorkflow(),
      };
    }

    // Handle execution states when connected to a running computing unit
    switch (this.executionState) {
      case ExecutionState.Uninitialized:
      case ExecutionState.Completed:
      case ExecutionState.Terminated:
      case ExecutionState.Killed:
      case ExecutionState.Failed:
        return {
          text: "Run",
          icon: "play-circle",
          disable: false,
          onClick: () => this.runWorkflow(),
        };
      case ExecutionState.Queued:
        return {
          text: "Queued",
          icon: "clock-circle",
          disable: true,
          onClick: () => {},
        };
      case ExecutionState.Initializing:
        return {
          text: "Submitting",
          icon: "loading",
          disable: true,
          onClick: () => {},
        };
      case ExecutionState.Running:
        return {
          text: "Pause",
          icon: "loading",
          disable: false,
          onClick: () => this.executeWorkflowService.pauseWorkflow(),
        };
      case ExecutionState.Paused:
        return {
          text: "Resume",
          icon: "pause-circle",
          disable: false,
          onClick: () => this.executeWorkflowService.resumeWorkflow(),
        };
      case ExecutionState.Pausing:
        return {
          text: "Pausing",
          icon: "loading",
          disable: true,
          onClick: () => {},
        };
      case ExecutionState.Resuming:
        return {
          text: "Resuming",
          icon: "loading",
          disable: true,
          onClick: () => {},
        };
      case ExecutionState.Recovering:
        return {
          text: "Recovering",
          icon: "loading",
          disable: true,
          onClick: () => {},
        };
      default:
        return {
          text: "Run",
          icon: "play-circle",
          disable: false,
          onClick: () => this.runWorkflow(),
        };
    }
  }

  public onClickAddCommentBox(): void {
    this.workflowActionService.addCommentBox(this.workflowUtilService.getNewCommentBox());
  }

  /** Hover text for the run button: why a queued run waits, and that it starts by itself. */
  public get runButtonTitle(): string | null {
    return this.executionState === ExecutionState.Queued
      ? "Waiting for a free slot on this computing unit. It starts on its own when another run finishes."
      : null;
  }

  public get killButtonTitle(): string {
    return this.executionState === ExecutionState.Queued
      ? "Stop this run. It leaves the queue and won't start."
      : "Stop this run. A stopped run can't be resumed.";
  }

  public handleKill(): void {
    this.executeWorkflowService.killWorkflow();
  }

  public handleCheckpoint(): void {
    this.executeWorkflowService.takeGlobalCheckpoint();
  }

  public onClickClosePanels(): void {
    this.panelService.closePanels();
  }

  public onClickResetPanels(): void {
    this.panelService.resetPanels();
  }

  /**
   * get the html to export all results.
   */
  public onClickGenerateReport(): void {
    // Get notification and set nzDuration to 0 to prevent it from auto-closing
    this.notificationService.blank("", "The report is being generated...", { nzDuration: 0 });

    const workflowName = this.currentWorkflowName;
    const WorkflowContent: WorkflowContent = this.workflowActionService.getWorkflowContent();

    // Extract operatorIDs from the parsed payload
    const operatorIds = WorkflowContent.operators.map((operator: { operatorID: string }) => operator.operatorID);

    // Invokes the method of the report printing service
    this.reportGenerationService
      .generateWorkflowSnapshot(workflowName)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: (workflowSnapshotURL: string) => {
          this.reportGenerationService
            .getAllOperatorResults(operatorIds)
            .pipe(untilDestroyed(this))
            .subscribe({
              next: (allResults: { operatorId: string; html: string }[]) => {
                const sortedResults = operatorIds.map(
                  id => allResults.find(result => result.operatorId === id)?.html || ""
                );
                // Generate the final report as HTML after all results are retrieved
                this.reportGenerationService.generateReportAsHtml(workflowSnapshotURL, sortedResults, workflowName);

                // Close the notification after the report is generated
                this.notificationService.remove();
                this.notificationService.success("Report successfully generated.");
              },
              error: (error: unknown) => {
                this.notificationService.error("Error in retrieving operator results: " + (error as Error).message);
                // Close the notification on error
                this.notificationService.remove();
              },
            });
        },
        error: (e: unknown) => {
          this.notificationService.error((e as Error).message);
          // Close the notification on error
          this.notificationService.remove();
        },
      });
  }

  public toggleGrid(): void {
    this.workflowActionService.getJointGraphWrapper().mainPaper.setGridSize(this.showGrid ? 2 : 1);
  }

  public toggleRegion(): void {
    // The editor owns applying this to the shared JointJS model (both canvas and mini-map) and
    // reapplies it whenever regions are recreated during execution (see #5120, #4027).
    this.workflowActionService.getJointGraphWrapper().setRegionsDisplayed(this.showRegion);
  }

  public toggleHeatmap(): void {
    // The editor subscribes to this stream and colors operator fills (canvas + mini-map).
    // A null view turns the overlay off; a view enables it.
    const view = this.showHeatmap ? this.heatmapView : null;
    this.workflowActionService.getJointGraphWrapper().setHeatmapView(view);
    savePersistedHeatmapView(view);
  }

  public setHeatmapView(view: HeatmapView): void {
    this.heatmapView = view;
    if (this.showHeatmap) {
      this.workflowActionService.getJointGraphWrapper().setHeatmapView(view);
      savePersistedHeatmapView(view);
    }
  }

  /**
   * Restores the persisted heat-map overlay state (Layers > Performance) on
   * workspace entry. Only the Performance layer persists; the other canvas
   * layers stay session-only.
   */
  public restorePersistedHeatmapOverlay(): void {
    const view = loadPersistedHeatmapView();
    if (view === null) {
      return;
    }
    this.showHeatmap = true;
    this.heatmapView = view;
    this.workflowActionService.getJointGraphWrapper().setHeatmapView(view);
  }

  /**
   * This method will run the autoLayout function
   *
   */
  public onClickAutoLayout(): void {
    if (!this.hasOperators()) {
      return;
    }
    this.workflowActionService.autoLayoutWorkflow();
  }

  /**
   * This is the handler for the execution result export button.
   *
   */
  public onClickExportExecutionResult(): void {
    this.modalService.create({
      nzTitle: "Export All Operators Result",
      nzContent: ResultExportationComponent,
      nzData: {
        workflowName: this.currentWorkflowName,
        sourceTriggered: "menu",
      },
      nzFooter: null,
    });
  }

  /**
   * Restore paper default zoom ratio and paper offset
   */
  public onClickRestoreZoomOffsetDefault(): void {
    this.workflowActionService.getJointGraphWrapper().restoreDefaultZoomAndOffset();
  }

  /**
   * Delete all operators (including hidden ones) on the graph.
   */
  public onClickDeleteAllOperators(): void {
    const allOperatorIDs = this.workflowActionService
      .getTexeraGraph()
      .getAllOperators()
      .map(op => op.operatorID);
    this.workflowActionService.deleteOperatorsAndLinks(allOperatorIDs);
  }

  public get pythonNotebookMigrationEnabled(): boolean {
    return this.config.env.pythonNotebookMigrationEnabled;
  }

  // Emits whether the current workflow has an associated Jupyter notebook, used to
  // show the expand button only when there is a notebook to expand.
  public get jupyterNotebookExists$() {
    return this.jupyterPanelService.jupyterNotebookExists$;
  }

  /**
   * Expand and redisplay the Jupyter notebook panel.
   */
  public onClickExpandJupyterNotebookPanel(): void {
    this.jupyterPanelService.openJupyterNotebookPanel();
  }

  public isTranslatingToPython = false;
  public pythonCodeForModal = "";
  public pythonHelpersModuleForModal?: string;
  public pythonRenamedSourcesForModal: { from: string; to: string }[] = [];

  public onClickExportAsPython(): void {
    // Exporting the valid part of the graph answers a workflow with a required
    // value missing by leaving that operator and its links out, and handing back
    // a script that runs and is not the workflow. The button is disabled in that
    // state; this says the same thing for a click that arrives another way.
    if (this.isWorkflowEmpty || !this.isWorkflowValid) {
      this.notificationService.error("This workflow cannot be exported yet: fix the errors the canvas reports first.");
      return;
    }

    // The whole graph, now that it is known to be whole.
    const logicalPlan = ExecuteWorkflowService.getLogicalPlanRequest(this.workflowActionService.getTexeraGraph());

    this.isTranslatingToPython = true;
    this.workflowToPythonService
      .convertToPython(logicalPlan)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: response => {
          this.isTranslatingToPython = false;
          if (response.type === "success") {
            this.pythonCodeForModal = response.pythonCode ?? "";
            this.pythonHelpersModuleForModal = response.helpersModule;
            this.pythonRenamedSourcesForModal = response.renamedSources ?? [];
            this.modalService.create({
              nzTitle: "Workflow as Python Script",
              nzContent: this.workflowPythonScriptModal ?? "",
              nzFooter: null,
              nzWidth: 800,
            });
          } else {
            this.notificationService.error(response.errorMessage ?? "Failed to translate workflow to Python.");
          }
        },
        error: () => {
          this.isTranslatingToPython = false;
          this.notificationService.error("Request failed while translating workflow to Python.");
        },
      });
  }

  public async copyPythonCodeToClipboard(): Promise<void> {
    if (!this.pythonCodeForModal) {
      return;
    }

    try {
      await navigator.clipboard.writeText(this.pythonCodeForModal);
      // The copied script imports its helpers, so it does not run without the module.
      this.notificationService.success(
        this.pythonHelpersModuleForModal
          ? "Python script copied to clipboard. It needs the texera_helpers.py in the zip download next to it."
          : "Python script copied to clipboard"
      );
    } catch (error) {
      this.notificationService.error("Failed to copy Python script");
    }
  }

  /**
   * The script as a zip, with the `texera_helpers.py` it imports beside it: Python finds a
   * module in the script's own directory, so the unzipped folder runs with nothing installed.
   * WorkflowToPythonTranslator keeps sources off both file names, since they unzip beside them.
   */
  public async downloadPythonZip(): Promise<void> {
    if (!this.pythonCodeForModal) {
      return;
    }
    const zip = new JSZip();
    zip.file("script.py", this.pythonCodeForModal);
    if (this.pythonHelpersModuleForModal) {
      zip.file("texera_helpers.py", this.pythonHelpersModuleForModal);
    }
    const blob = await zip.generateAsync({ type: "blob" });
    this.fileSaverService.saveAs(blob, `${this.currentWorkflowName || "workflow"}.zip`);
  }

  public onClickExportWorkflow(): void {
    // The same shape the dashboard download produces (see exportedWorkflow): the content plus the
    // landing view as a sibling key, so a file exported here uploads as a form-default workflow too.
    const exported = exportedWorkflow(
      this.workflowActionService.getWorkflowContent(),
      this.workflowActionService.getWorkflowMetadata().defaultView
    );
    const workflowContentJson = JSON.stringify(exported, null, 2);
    const fileName = this.currentWorkflowName + ".json";
    // Through the injectable wrapper (as the dashboard downloads already do), so a spec stubs it
    // with TestBed instead of module-mocking the CommonJS file-saver package, which the unit-test
    // builder cannot hoist reliably.
    this.fileSaverService.saveAs(new Blob([workflowContentJson], { type: "text/plain;charset=utf-8" }), fileName);
  }

  /**
   * Open the Form View. A route, not a page load: the two views are views of one open workflow,
   * and this canvas keeps the session -- the shared document and its room, the computing unit,
   * the execution -- for the Form View to attach to (see WorkspaceComponent.ngOnDestroy). A
   * writer's edits are saved first; see below for why the order matters.
   */
  public onClickOpenFormView(): void {
    const wid = this.workflowActionService.getWorkflowMetadata().wid;
    if (wid === undefined || this.handingOverToFormView) {
      return;
    }
    // A reader has nothing to save, and every save of theirs is a guaranteed 403 that would keep
    // them here with an error: straight over, as the form's own switch does for a reader.
    if (!this.writeAccess) {
      this.openFormViewPage(wid);
      return;
    }
    // Save first, and hand over only once the save has completed. A route aborts no request, so
    // this is no longer about losing the edit in flight; it is about where a failure lands. The
    // switch is the moment a writer expects what they typed here to be stored, and a save that
    // fails keeps them here, on the view they edited in, with the error in front of them -- rather
    // than carrying changes that were never stored into a view that has no reason to say so. The
    // form's own switch (openRegularCanvas) does the same.
    //
    // Three more things the hand-over must not lose. An autosave already in flight when the switch
    // is clicked: WorkflowPersistService sends saves one at a time and in order, so ours lands after
    // it and completes after it. A graph edit made while our save is out (the page stays editable
    // until the route): workflowChanged marks it, and saveThenOpenFormView saves once more before
    // handing over, so the switch does not leave that edit to an autosave that would fire under the
    // other view. And a save queued behind ours (a rename's or a description's, which save through
    // the menu itself and do not go through workflowChanged): the route would not abort it, but its
    // outcome answers to this component -- the error shown, the response fed back -- and this
    // component is gone once the route lands. So the hand-over leaves only once the service's save
    // queue has drained.
    this.handingOverToFormView = true;
    this.isSaving = true;
    this.saveThenOpenFormView(wid);
  }

  private saveThenOpenFormView(wid: number): void {
    // The snapshot below carries everything reported up to now.
    this.editedSinceSwitchSnapshot = false;
    // A workflow the canvas holds but has never saved carries the default id (0); the save creates
    // it and answers with the id it was given, which is the one to open -- as the autosave, which
    // moves the URL to the answered id, already does.
    let target = wid;
    this.workflowPersistService
      .persistWorkflow(this.workflowActionService.getWorkflow())
      .pipe(untilDestroyed(this))
      .subscribe({
        next: (updatedWorkflow: Workflow) => {
          target = updatedWorkflow.wid ?? wid;
          this.workflowActionService.setWorkflowMetadata(updatedWorkflow);
        },
        error: () => {
          this.isSaving = false;
          this.handingOverToFormView = false;
          // The same wording as the form's own save, so the two switches read alike.
          this.notificationService.error("Could not save. Your latest changes are not stored yet.");
        },
        complete: () => {
          // A save queued behind ours (a rename's, a description's: those save through the menu
          // itself, not the autosave) answers to this component: its error is shown here, its
          // response fed back here, and neither reaches a component the route has destroyed. Leave
          // once it has answered; a failure of its own is reported by its caller and does not hold
          // the hand-over.
          //
          // Bounded, because this is a wait on requests this component did not make: a save queued
          // behind ours that never answers -- neither completes nor fails, which the queue does
          // count -- would otherwise hold the spinner and the button for good. Past the bound the
          // hand-over leaves as it did before this wait existed, the request going on in the
          // service with nobody left to answer to.
          this.workflowPersistService
            .whenSavesDrained()
            .pipe(timeout({ first: HANDOVER_DRAIN_TIMEOUT_MS, with: () => of(DRAIN_TIMED_OUT) }), untilDestroyed(this))
            .subscribe(outcome => {
              // The page stayed editable while our save was out and while the queue drained. An
              // edit landed in either window is stored here rather than left to an autosave that
              // would fire under the other view -- checked after the drain, so the two windows
              // are one. Not past the bound: a save then would queue behind the request that never
              // answers, and never complete.
              if (outcome !== DRAIN_TIMED_OUT && this.editedSinceSwitchSnapshot) {
                this.saveThenOpenFormView(target);
                return;
              }
              this.isSaving = false;
              this.openFormViewPage(target);
            });
        },
      });
  }

  /**
   * The hand-over to the Form View, apart from the save so the order is testable.
   *
   * A route, not a page load: the two views are views of one open workflow, and reloading threw
   * away everything that made the workflow live -- the shared document, the computing unit
   * connection, the execution state -- only to rebuild it on the other side. The canvas keeps
   * the session on its way out (see its ngOnDestroy) and the Form View attaches to it.
   *
   * A navigation can be refused or cancelled, and unlike a page load that leaves this page in
   * place, with the hand-over flag still raised and the Form View button dead for the rest of the
   * session. So the flag comes down on anything but success -- on success this component is gone.
   */
  private openFormViewPage(wid: number): void {
    this.router.navigateByUrl(workspaceFormUrl(wid)).then(
      navigated => {
        if (!navigated) {
          this.handingOverToFormView = false;
        }
      },
      () => (this.handingOverToFormView = false)
    );
  }

  /**
   * Calls Markdown Description Component
   */
  public onClickEditDescription(): void {
    const currentWorkflow = this.workflowActionService.getWorkflow();
    const currentDescription = currentWorkflow.description ?? "";

    const modalRef = this.modalService.create<MarkdownDescriptionComponent>({
      nzTitle: "Edit Workflow Description",
      nzContent: MarkdownDescriptionComponent,
      nzData: {
        description: currentDescription,
      },
      nzWidth: "900px",
      nzMaskClosable: true,
      nzKeyboard: true,
      nzClosable: true,
      nzFooter: null,
    });

    const comp: MarkdownDescriptionComponent = modalRef.getContentComponent();

    comp.descriptionChange.pipe(untilDestroyed(this)).subscribe((updatedDescription: string) => {
      const updatedWorkflow: Workflow = {
        ...currentWorkflow,
        description: updatedDescription,
      };

      this.workflowActionService.setWorkflowMetadata(updatedWorkflow);

      if (this.userService.isLogin()) {
        this.persistWorkflow();
      }

      modalRef.close();
    });
  }

  /**
   * Returns true if there's any operator on the graph; false otherwise
   */
  public hasOperators(): boolean {
    return this.workflowActionService.getTexeraGraph().getAllOperators().length > 0;
  }

  public persistWorkflow(): void {
    this.isSaving = true;
    this.workflowPersistService
      .persistWorkflow(this.workflowActionService.getWorkflow())
      .pipe(
        tap((updatedWorkflow: Workflow) => {
          this.workflowActionService.setWorkflowMetadata(updatedWorkflow);
        }),
        untilDestroyed(this)
      )
      .subscribe({
        error: (e: unknown) => this.notificationService.error((e as Error).message),
      })
      .add(() => (this.isSaving = false));
  }

  /**
   * Handler for changing workflow name input box, updates the cachedWorkflow and persist to database.
   */
  onWorkflowNameChange() {
    this.workflowActionService.setWorkflowName(this.currentWorkflowName);
    if (this.userService.isLogin()) {
      this.persistWorkflow();
    }
  }

  onClickCreateNewWorkflow() {
    this.workflowActionService.resetAsNewWorkflow();
    this.location.go("/");
  }

  registerWorkflowMetadataDisplayRefresh() {
    this.workflowActionService
      .workflowMetaDataChanged()
      .pipe(debounceTime(100))
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        this.currentWorkflowName = this.workflowActionService.getWorkflowMetadata()?.name;
        // Use timeout to make sure this.adjustWorkflowNameWidth() runs
        // after currentWorkflowName is set. Otherwise, the input width may not match
        // the latest name right after refresh.
        setTimeout(() => this.adjustWorkflowNameWidth(), 0);
        this.autoSaveState =
          this.workflowActionService.getWorkflowMetadata().lastModifiedTime === undefined
            ? ""
            : "Saved at " +
              this.datePipe.transform(
                this.workflowActionService.getWorkflowMetadata().lastModifiedTime,
                "MM/dd/yyyy HH:mm:ss",
                Intl.DateTimeFormat().resolvedOptions().timeZone,
                "en"
              );
      });
  }

  private handleWorkflowVersionDisplay(): void {
    this.workflowVersionService
      .getDisplayParticularVersionStream()
      .pipe(untilDestroyed(this))
      .subscribe(displayVersionFlag => {
        this.particularVersionDate =
          this.workflowActionService.getWorkflowMetadata().creationTime === undefined
            ? ""
            : "" +
              this.datePipe.transform(
                this.workflowActionService.getWorkflowMetadata().creationTime,
                "MM/dd/yyyy HH:mm:ss",
                Intl.DateTimeFormat().resolvedOptions().timeZone,
                "en"
              );
        this.displayParticularWorkflowVersion = displayVersionFlag;
      });
  }

  closeParticularVersionDisplay() {
    this.workflowVersionService.closeParticularVersionDisplay();
  }

  revertToVersion() {
    this.workflowVersionService.revertToVersion();
    // after swapping the workflows to point to the particular version, persist it in DB
    this.persistWorkflow();
  }

  cloneVersion() {
    this.workflowVersionService
      .cloneWorkflowVersion()
      .pipe(
        catchError(() => {
          this.notificationService.error("Failed to clone workflow. Please try again.");
          return of(null);
        }),
        untilDestroyed(this)
      )
      .subscribe(new_wid => {
        if (new_wid) {
          this.notificationService.success("Workflow cloned successfully! New workflow ID: " + new_wid);
          this.closeParticularVersionDisplay();
        }
      });
  }

  private registerWorkflowModifiableChangedHandler(): void {
    this.workflowActionService
      .getWorkflowModificationEnabledStream()
      .pipe(untilDestroyed(this))
      .subscribe(modifiable => (this.isWorkflowModifiable = modifiable));
  }

  private registerWorkflowIdUpdateHandler(): void {
    this.workflowActionService
      .workflowMetaDataChanged()
      .pipe(untilDestroyed(this))
      .subscribe(metadata => {
        this.workflowId = metadata.wid;
        // consider adding the oprerator reconnect
      });
  }

  /**
   * Attempts to run a workflow based on the current state.
   * If no computing unit is selected but the feature is enabled,
   * it will first create and connect to a new computing unit.
   */
  runWorkflow(): void {
    // Use the existing flags that were already updated via subscriptions
    if (!this.isWorkflowValid || !this.isWorkflowCompilable || this.isWorkflowEmpty) {
      return;
    }

    // If computing unit manager is enabled and no computing unit is selected
    if (this.computingUnitStatus === ComputingUnitState.NoComputingUnit) {
      // Create a default name based on the workflow name
      const defaultName = this.currentWorkflowName
        ? `${this.currentWorkflowName}'s Computing Unit`
        : "New Computing Unit";

      // Show the modal in the ComputingUnitSelectionComponent, seeding the name field
      this.computingUnitSelectionComponent.showAddComputeUnitModalVisible(defaultName);
      return;
    }

    // Per-user warehouses enabled but none to write to (#7817): an execution
    // must have a warehouse, so lead to the create-warehouse modal instead of
    // running — the same shape as the Connect flow above.
    if (this.computingUnitSelectionComponent.warehouseRequiredButMissing) {
      this.computingUnitSelectionComponent.showAddWarehouseModalVisible();
      return;
    }

    // Regular workflow execution - already connected
    this.executeWorkflowService.executeWorkflowWithEmailNotification(
      this.currentExecutionName || "Untitled Execution",
      this.config.env.workflowEmailNotificationEnabled
    );
  }

  protected readonly Privilege = Privilege;
}
