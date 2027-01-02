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

import { ChangeDetectorRef, Component, OnInit, NgZone, ViewChild } from "@angular/core";
import { catchError, filter, switchMap, take } from "rxjs/operators";
import { EMPTY, interval, Subject, Subscription } from "rxjs";
import { WorkflowComputingUnitManagingService } from "../../../common/service/computing-unit/workflow-computing-unit/workflow-computing-unit-managing.service";
import { DashboardWorkflowComputingUnit } from "../../../common/type/workflow-computing-unit";
import { NotificationService } from "../../../common/service/notification/notification.service";
import { DEFAULT_WORKFLOW, WorkflowActionService } from "../../service/workflow-graph/model/workflow-action.service";
import { isDefined } from "../../../common/util/predicate";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { extractErrorMessage } from "../../../common/util/error";
import { ComputingUnitStatusService } from "../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { WarehouseService } from "../../../common/service/warehouse/warehouse.service";
import { WarehouseActionsService } from "../../../common/service/warehouse/warehouse-actions.service";
import { DashboardWarehouse } from "../../../common/type/warehouse";
import { NzModalService, NzModalComponent, NzModalContentDirective } from "ng-zorro-antd/modal";
import { WorkflowExecutionsService } from "../../../dashboard/service/user/workflow-executions/workflow-executions.service";
import { ExecuteWorkflowService } from "../../service/execute-workflow/execute-workflow.service";
import { WorkflowExecutionsEntry } from "../../../dashboard/type/workflow-executions-entry";
import { ExecutionState } from "../../types/execute-workflow.interface";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { ComputingUnitActionsService } from "../../../common/service/computing-unit/computing-unit-actions/computing-unit-actions.service";
import {
  canStartComputingUnit,
  canStopComputingUnit,
  ComputingUnitMetadataComponent,
  isComputingUnitSelectable,
  parseResourceUnit,
  parseResourceNumber,
  unitTypeMessageTemplate,
  cpuResourceConversion,
  memoryResourceConversion,
  cpuPercentage,
  memoryPercentage,
  validateName,
  getComputingUnitBadgeColor,
  getComputingUnitRowTooltip,
  getComputingUnitCpuStatus,
  getComputingUnitMemoryStatus,
  getComputingUnitCpuLimitUnit,
} from "../../../common/util/computing-unit.util";
import {
  PvePackageResponse,
  UserPveRecord,
  WorkflowPveService,
} from "../../service/virtual-environment/virtual-environment.service";
import { NgClass, NgIf, NgFor, DecimalPipe } from "@angular/common";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzPopoverDirective } from "ng-zorro-antd/popover";
import { NzProgressComponent } from "ng-zorro-antd/progress";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { NzDropdownDirective, NzDropdownMenuComponent } from "ng-zorro-antd/dropdown";
import { UserAvatarComponent } from "../../../dashboard/component/user/user-avatar/user-avatar.component";
import { NzBadgeComponent } from "ng-zorro-antd/badge";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzMenuDirective, NzMenuItemComponent, NzMenuDividerDirective } from "ng-zorro-antd/menu";
import { NzInputDirective } from "ng-zorro-antd/input";
import { NzSelectComponent, NzOptionComponent } from "ng-zorro-antd/select";
import { FormsModule } from "@angular/forms";
import { NzCollapseComponent, NzCollapsePanelComponent } from "ng-zorro-antd/collapse";
import { ComputingUnitCreateModalComponent } from "../../../common/component/computing-unit-create-modal/computing-unit-create-modal.component";
import { WarehouseCreateModalComponent } from "../../../common/component/warehouse-create-modal/warehouse-create-modal.component";

type PveUserPackageRow = {
  name: string;
  versionOp?: "==" | ">=" | "<=";
  version?: string;
  deleteToggle?: boolean;
};

type PveDraft = {
  name: string;
  userPackages: PveUserPackageRow[];
  newPackages: PveUserPackageRow[];
  deletingPackages: { name: string; version: string }[];
  pipOutput: string;
  prettyPipOutput: string;
  expanded: boolean;
  socket?: WebSocket;
  isInstalling: boolean;
  isLocked: boolean;
};

@UntilDestroy()
@Component({
  selector: "texera-computing-unit-selection",
  templateUrl: "./computing-unit-selection.component.html",
  styleUrls: ["./computing-unit-selection.component.scss"],
  imports: [
    NgClass,
    NgIf,
    ɵNzTransitionPatchDirective,
    NzPopoverDirective,
    NzProgressComponent,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    NzWaveDirective,
    NzDropdownDirective,
    UserAvatarComponent,
    NzBadgeComponent,
    NzTooltipDirective,
    NzIconDirective,
    NzDropdownMenuComponent,
    NzMenuDirective,
    NgFor,
    NzMenuItemComponent,
    NzInputDirective,
    NzMenuDividerDirective,
    NzModalComponent,
    NzSelectComponent,
    FormsModule,
    NzOptionComponent,
    NzModalContentDirective,
    NzCollapseComponent,
    NzCollapsePanelComponent,
    DecimalPipe,
    ComputingUnitCreateModalComponent,
    WarehouseCreateModalComponent,
  ],
})
export class ComputingUnitSelectionComponent implements OnInit {
  readonly getRowTooltip = getComputingUnitRowTooltip;

  // variables for creating a virtual environment
  pves: PveDraft[] = [];
  systemPackages: { name: string; version: string }[] = [];
  // True while an /api/pve/system response is in flight. The server resolves
  // the full pinned set with a `pip freeze` against a throwaway venv,
  // which can take 30–60s on the first request after a server restart.
  systemPackagesLoading = false;
  pveModalVisible = false;
  // The unit the dialog was opened for. selectedComputingUnit is reset by every status poll.
  pveComputingUnit: DashboardWorkflowComputingUnit | null = null;

  // Saved PVE specs (name + packages) the user defined in the Python Venv
  // dashboard. Fetched whenever the CU PVE modal opens so the user can pick
  // one and have its packages installed into the active CU.
  availableDbPves: UserPveRecord[] = [];

  // current workflow's Id, will change with wid in the workflowActionService.metadata
  protected readonly unitTypeMessageTemplate = unitTypeMessageTemplate;
  workflowId: number | undefined;

  lastSelectedCuid?: number;
  private dropdownRefresh?: Subscription;
  selectedComputingUnit: DashboardWorkflowComputingUnit | null = null;
  allComputingUnits: DashboardWorkflowComputingUnit[] = [];

  // Per-user warehouse picker (#7817): shown whenever the deployment reports
  // the feature enabled — with zero warehouses it still offers the create
  // entry, and the Run button leads there too.
  warehouseEnabled: boolean = false;
  warehouses: DashboardWarehouse[] = [];
  selectedWarehouseId?: number;
  // An explicit pick from the dropdown (or a create). Preselection never
  // overrides it: a late latest-execution answer must not undo what the user
  // chose in the meantime. Reset when the workflow changes.
  private manualWarehousePick = false;
  // The latest execution's warehouse; the warehouse list and the latest
  // execution are fetched concurrently, so preselection re-runs after
  // whichever response lands last.
  private lastExecutionWhid?: number;
  // All warehouse refreshes flow through one switchMap'd stream (like
  // UserWarehouseComponent): a new request cancels the in-flight one, so an
  // older response can never restore a deleted row or clobber a newer answer.
  private readonly warehouseRefreshRequested$ = new Subject<void>();

  // visibility of the shared create-computing-unit modal
  addComputeUnitModalVisible = false;

  // visibility of the shared create-warehouse modal
  addWarehouseModalVisible = false;

  @ViewChild(ComputingUnitCreateModalComponent)
  private computingUnitCreateModal?: ComputingUnitCreateModalComponent;

  // variables for renaming a computing unit
  editingNameOfUnit: number | null = null;
  editingUnitName: string = "";

  // GPU limit options, used by the metrics popover's GPU row via showGpuSelection()
  gpuOptions: string[] = [];
  // True when the limit-options fetch failed; showGpuSelection() then falls back
  // to permissive so the metrics popover doesn't silently hide the GPU row.
  private gpuOptionsFetchFailed = false;

  constructor(
    private computingUnitService: WorkflowComputingUnitManagingService,
    private notificationService: NotificationService,
    protected config: GuiConfigService,
    private workflowActionService: WorkflowActionService,
    private computingUnitStatusService: ComputingUnitStatusService,
    private workflowExecutionsService: WorkflowExecutionsService,
    private modalService: NzModalService,
    private cdr: ChangeDetectorRef,
    private computingUnitActionsService: ComputingUnitActionsService,
    private workflowPveService: WorkflowPveService,
    private ngZone: NgZone,
    private warehouseService: WarehouseService,
    private warehouseActionsService: WarehouseActionsService,
    private executeWorkflowService: ExecuteWorkflowService
  ) {}

  ngOnInit(): void {
    // GPU options drive the GPU row in the metrics popover. The shared
    // create modal fetches these options itself and owns the user-facing
    // error toast for this endpoint, so on failure this only logs and falls
    // back to showing GPU metrics based on the unit's own allocation.
    this.computingUnitService
      .getComputingUnitLimitOptions()
      .pipe(untilDestroyed(this))
      .subscribe({
        next: ({ gpuLimitOptions }) => {
          this.gpuOptions = gpuLimitOptions;
          this.gpuOptionsFetchFailed = false;
        },
        error: (err: unknown) => {
          this.gpuOptionsFetchFailed = true;
          console.error("Failed to fetch computing unit limit options for the GPU metric row", err);
        },
      });

    // Subscribe to the current selected unit from the status service
    this.computingUnitStatusService
      .getSelectedComputingUnit()
      .pipe(untilDestroyed(this))
      .subscribe(unit => {
        const wid = this.workflowActionService.getWorkflowMetadata()?.wid;

        // ── compare with the *previous* cuid, not the one we are just about to store ──
        if (isDefined(wid) && unit?.computingUnit.cuid !== this.lastSelectedCuid) {
          this.updateWorkflowModificationStatus(wid);
        }

        // update local caches **after** the comparison
        this.lastSelectedCuid = unit?.computingUnit.cuid;
        this.selectedComputingUnit = unit;
      });

    this.computingUnitStatusService
      .getAllComputingUnits()
      .pipe(untilDestroyed(this))
      .subscribe(units => {
        this.allComputingUnits = units;
      });

    // Warehouse picker state (#7817). The pick itself lives in WarehouseService,
    // where ExecuteWorkflowService reads it at execution time.
    this.warehouseRefreshRequested$
      .pipe(
        switchMap(() =>
          this.warehouseService.getStatus().pipe(
            // Caught inside the switchMap so a failure ends only this request,
            // not the stream.
            catchError((err: unknown) => {
              // A transport failure is not an answer: the last known list and
              // pick stay (clearing them is reserved for an authoritative
              // response — enabled:false, or a list without the pick). The flag
              // only falls back to the boot-time config, never to false: failing
              // open would un-gate Run on an enabled deployment just because one
              // status request failed.
              this.warehouseEnabled = this.config.env.warehouseEnabled;
              this.notificationService.error(`Failed to fetch warehouses: ${extractErrorMessage(err)}`);
              return EMPTY;
            })
          )
        ),
        untilDestroyed(this)
      )
      .subscribe(status => {
        this.warehouseEnabled = status.enabled;
        this.warehouses = [...status.warehouses];
        this.applyWarehousePreselect();
      });
    this.refreshWarehouses();

    this.warehouseService
      .getSelectedWarehouseId()
      .pipe(untilDestroyed(this))
      .subscribe(whid => {
        this.selectedWarehouseId = whid;
      });

    this.registerWorkflowMetadataSubscription();
  }

  /**
   * Helper to query backend and (de)activate modification status.
   */
  private updateWorkflowModificationStatus(wid: number): void {
    this.workflowExecutionsService
      .retrieveWorkflowExecutions(wid, [ExecutionState.Running, ExecutionState.Initializing])
      .pipe(take(1), untilDestroyed(this))
      .subscribe(execList => {
        if (execList.length > 0) {
          this.notificationService.info(
            "There are ongoing executions on this workflow. Modification of the workflow is currently disabled."
          );
          this.workflowActionService.disableWorkflowModification();
        } else {
          // "No execution someone else started" is not "nothing is running here". This asks only
          // about Running and Initializing, and the answer arrives asynchronously, after whatever
          // the page set on arrival, so unlocking outright undid the lock a run in flight had just
          // been given -- a handed-over Paused or Recovering run, say, which this query does not
          // look for. Defer to the state-to-lock rule the execute service owns.
          this.executeWorkflowService.reapplyExecutionLock();
        }
      });
  }

  /**
   * utility function used for displaying the computing unit
   */
  public trackByCuid(_idx: number, unit: DashboardWorkflowComputingUnit): number {
    return unit.computingUnit.cuid;
  }

  /**
   * Registers a subscription to listen for workflow metadata changes;
   * Calls `selectComputingUnit` when the `wid` changes;
   * The wid can change by time because of the workspace rendering;
   */
  private registerWorkflowMetadataSubscription(): void {
    this.workflowActionService
      .workflowMetaDataChanged()
      .pipe(untilDestroyed(this))
      .subscribe(() => {
        const wid = this.workflowActionService.getWorkflowMetadata()?.wid;
        if (wid !== this.workflowId) {
          this.workflowId = wid;
          // The previous workflow's execution — and pick — must not steer this
          // one: with the stale value, a workflow without history would fall
          // back to the OLD workflow's warehouse instead of the first one.
          this.lastExecutionWhid = undefined;
          this.manualWarehousePick = false;
          this.warehouseService.selectWarehouse(undefined);
          if (isDefined(this.workflowId) && this.workflowId !== DEFAULT_WORKFLOW.wid) {
            this.selectInitialUnit(this.workflowId);
          }
        }
      });
  }

  /**
   * Pick the unit for a workflow that has just come into view. An explicit choice remembered for
   * it is newer than its last run, so it wins -- but only once the unit list has arrived and still
   * holds that unit. Deciding on an empty list would either chase a unit that has since been
   * terminated (the status service waits for it to appear, forever, and the fallbacks below never
   * run) or throw the choice away before the list has loaded. A remembered unit that is gone is
   * forgotten, and the fallbacks take over: the last execution's unit, else any running unit the
   * user can run on.
   */
  private selectInitialUnit(wid: number): void {
    const remembered = this.recallComputingUnit(wid);
    if (!isDefined(remembered)) {
      this.selectFromLastExecution(wid);
      return;
    }
    this.onceUnitsLoaded(wid, units => {
      if (units.some(unit => unit.computingUnit.cuid === remembered)) {
        this.selectComputingUnit(wid, remembered);
        // The remembered shortcut skips the execution lookup the warehouse
        // preselect rides on, so run the lookup for the warehouse alone.
        this.selectFromLastExecution(wid, false);
      } else {
        this.forgetComputingUnit(wid);
        this.selectFromLastExecution(wid);
      }
    });
  }

  /**
   * The unit the workflow last ran on if it is still listed, else any running unit the user can run
   * on — and the warehouse it last wrote to, for the preselect (#7817). `selectUnit` is false when
   * the unit was already settled by a remembered choice and only the warehouse still needs the
   * lookup.
   */
  private selectFromLastExecution(wid: number, selectUnit: boolean = true): void {
    // The workflow can change while the lookup is out; that later change decided for itself, so an
    // answer (or a failure) that arrives for the earlier one is stale.
    const stillShown = () => wid === this.workflowId;
    this.workflowExecutionsService
      .retrieveLatestWorkflowExecution(wid)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: (latestWorkflowExecution: WorkflowExecutionsEntry) => {
          if (stillShown()) {
            if (selectUnit) {
              this.selectFromLoadedUnits(wid, latestWorkflowExecution.cuId);
            }
            this.lastExecutionWhid = latestWorkflowExecution.whId ?? undefined;
            this.applyWarehousePreselect();
          }
        },
        error: () => {
          if (selectUnit && stillShown()) {
            this.selectFromLoadedUnits(wid);
          }
          // No execution history: still preselect a warehouse (the first one).
          if (stillShown()) {
            this.applyWarehousePreselect();
          }
        },
      });
  }

  /**
   * Runs `decide` on the first non-empty unit list, unless the workflow has changed meanwhile:
   * that later change made its own decision, so this one is stale.
   */
  private onceUnitsLoaded(wid: number, decide: (units: DashboardWorkflowComputingUnit[]) => void): void {
    this.computingUnitStatusService
      .getAllComputingUnits()
      .pipe(
        filter(units => units.length > 0),
        take(1),
        untilDestroyed(this)
      )
      .subscribe(units => {
        if (wid === this.workflowId) {
          decide(units);
        }
      });
  }

  /**
   * Selects `preferred` once the unit list has loaded and still holds it, else a unit the user can run
   * on: a running one, the selected one if it is starting or stopped, or any stopped one. Otherwise the
   * selected unit is kept and connected to this workflow.
   */
  private selectFromLoadedUnits(wid: number, preferred?: number): void {
    this.onceUnitsLoaded(wid, units => {
      const selected = units.find(u => u.computingUnit.cuid === this.lastSelectedCuid);
      const selectedCanRun =
        selected?.accessPrivilege === "WRITE" && (selected.status === "Pending" || selected.status === "Stopped");
      const unit =
        units.find(u => u.computingUnit.cuid === preferred) ??
        units.find(u => u.status === "Running" && u.accessPrivilege === "WRITE") ??
        (selectedCanRun ? selected : units.find(canStartComputingUnit)) ??
        selected;
      if (unit) {
        this.selectComputingUnit(wid, unit.computingUnit.cuid);
      }
    });
  }

  /**
   * Called whenever the selected computing unit changes.
   */
  selectComputingUnit(wid: number | undefined, cuid: number | undefined): void {
    if (isDefined(cuid) && wid !== DEFAULT_WORKFLOW.wid) {
      this.computingUnitStatusService.selectComputingUnit(wid, cuid);
    }
  }

  /**
   * The user's own pick from the list: select it and remember it for this workflow. Only an explicit
   * choice is remembered -- the units selected on load (the remembered one, the last execution's,
   * a running one) are derived and must not be stored as if chosen, or a derived unit would later
   * outrank a fresher last execution.
   */
  public onPickComputingUnit(unit: DashboardWorkflowComputingUnit): void {
    this.selectedComputingUnit = unit;
    const cuid = unit?.computingUnit?.cuid;
    // The same rule as selectComputingUnit: nothing is selected, or remembered, for a workflow that
    // has not been saved yet or for a unit without an id.
    if (!isDefined(cuid) || this.workflowId === DEFAULT_WORKFLOW.wid) {
      return;
    }
    this.selectComputingUnit(this.workflowId, cuid);
    this.rememberComputingUnit(this.workflowId, cuid);
  }

  /**
   * Click handler for a dropdown row. nzDisabled only greys the row out; it does not stop this
   * (click) on the same <li>, so without this check a disabled unit could still be selected.
   *
   * Not inside onPickComputingUnit on purpose: creating a unit also calls that, and a new unit is
   * Pending, so a guard there would stop new units from being selected.
   */
  public onClickComputingUnitRow(unit: DashboardWorkflowComputingUnit): void {
    if (this.cannotSelectUnit(unit)) {
      return;
    }
    this.onPickComputingUnit(unit);
  }

  /**
   * The live selection lives only in ComputingUnitStatusService, re-derived on load from the
   * last execution -- but that only exists once the workflow has run (pick a unit, reload
   * before running, and it is gone). Canvas<->Form View switches reload, so we remember the
   * last explicit choice per workflow to keep the two views agreeing. One unit per workflow.
   */
  private static computingUnitStorageKey(wid: number): string {
    return `computing-unit-of-workflow-${wid}`;
  }

  private rememberComputingUnit(wid: number | undefined, cuid: number): void {
    if (!isDefined(wid)) {
      return;
    }
    try {
      localStorage.setItem(ComputingUnitSelectionComponent.computingUnitStorageKey(wid), String(cuid));
    } catch {
      // Private browsing or a full quota; remembering is an optimisation, not a
      // requirement -- the last-execution lookup still applies on the next load.
    }
  }

  private recallComputingUnit(wid: number): number | undefined {
    let stored: string | null = null;
    try {
      stored = localStorage.getItem(ComputingUnitSelectionComponent.computingUnitStorageKey(wid));
    } catch {
      return undefined;
    }
    // A cuid is a positive integer. Number() would also accept "0" and "1.5", and handing
    // either on would mean chasing a unit that cannot exist. Whether the unit still exists is
    // not decided here but against the loaded unit list (selectInitialUnit).
    const cuid = Number(stored);
    if (!stored || !Number.isInteger(cuid) || cuid <= 0) {
      return undefined;
    }
    return cuid;
  }

  /** Drop a remembered unit that no longer exists, so the next load goes straight to the fallbacks. */
  private forgetComputingUnit(wid: number): void {
    try {
      localStorage.removeItem(ComputingUnitSelectionComponent.computingUnitStorageKey(wid));
    } catch {
      // Best effort, like remembering: a stale entry only costs the list check on the next load.
    }
  }

  /**
   * Fetches the warehouse list, on init and on every dropdown open (mirroring
   * onDropdownVisibilityChange). Every answer re-runs the preselect, whose
   * manual-pick guard keeps a routine refresh from overriding a user's choice.
   */
  private refreshWarehouses(): void {
    this.warehouseRefreshRequested$.next();
  }

  /**
   * Mirrors the CU preselection for warehouses (#7817): pick the latest
   * execution's warehouse when it still exists, else the user's first
   * warehouse — so a run needs no explicit pick.
   */
  private applyWarehousePreselect(): void {
    if (
      this.manualWarehousePick &&
      this.selectedWarehouseId !== undefined &&
      this.warehouses.some(warehouse => warehouse.whid === this.selectedWarehouseId)
    ) {
      return;
    }
    if (!this.warehouseEnabled || this.warehouses.length === 0) {
      // Nothing selectable: drop any pick the root-scoped service still holds, so a
      // stale id cannot ride the next execution while the picker stays hidden.
      this.warehouseService.selectWarehouse(undefined);
      return;
    }
    const lastUsed = this.warehouses.find(warehouse => warehouse.whid === this.lastExecutionWhid);
    this.warehouseService.selectWarehouse((lastUsed ?? this.warehouses[0]).whid);
  }

  onWarehouseSelected(whid: number): void {
    this.manualWarehousePick = true;
    this.warehouseService.selectWarehouse(whid);
  }

  public trackByWhid(_idx: number, warehouse: DashboardWarehouse): number {
    return warehouse.whid;
  }

  onWarehouseDropdownVisibilityChange(visible: boolean): void {
    if (visible) {
      this.refreshWarehouses();
    }
  }

  get selectedWarehouse(): DashboardWarehouse | undefined {
    return this.warehouses.find(warehouse => warehouse.whid === this.selectedWarehouseId);
  }

  /**
   * True when the deployment enables per-user warehouses but none is selected.
   * The menu's Run button redirects to the create-warehouse modal in this
   * state, mirroring the computing-unit Connect flow: with the feature on,
   * every execution must have a warehouse to write to.
   */
  get warehouseRequiredButMissing(): boolean {
    return this.warehouseEnabled && this.selectedWarehouseId === undefined;
  }

  /**
   * `Warehouse: <name>` — one tooltip that says which picker this is (two of
   * them sit side by side showing nothing but a name) and carries the name in
   * full, which the trigger ellipsises at 220px. Always the same shape, short
   * names included, so there is nothing to learn about when it appears.
   */
  get warehouseButtonTooltip(): string {
    const selected = this.selectedWarehouse;
    return selected ? `Warehouse: ${selected.name}` : "Warehouse";
  }

  getWarehouseButtonText(): string {
    return this.selectedWarehouse?.name ?? "Warehouse";
  }

  showAddWarehouseModalVisible(): void {
    this.addWarehouseModalVisible = true;
  }

  onWarehouseCreated(warehouse: DashboardWarehouse): void {
    // Mirrors onComputingUnitCreated: a warehouse created from the workspace is
    // what the next execution should write to — as explicit a choice as a pick.
    this.manualWarehousePick = true;
    // Appended locally, as the dashboard tab does: the backend lists by
    // created_at ascending, so no round trip is needed to keep the order.
    this.warehouses = [...this.warehouses, warehouse];
    this.warehouseService.selectWarehouse(warehouse.whid);
  }

  confirmDeleteWarehouse(warehouse: DashboardWarehouse): void {
    this.warehouseActionsService.confirmAndDelete(warehouse, () => {
      this.warehouses = this.warehouses.filter(entry => entry.whid !== warehouse.whid);
      // Deleting the picked warehouse leaves the pick dangling; the preselect
      // moves it (its manual-pick guard no longer holds for a gone id).
      if (this.selectedWarehouseId === warehouse.whid) {
        this.applyWarehousePreselect();
      }
    });
  }

  isComputingUnitRunning(): boolean {
    return this.selectedComputingUnit != null && this.selectedComputingUnit.status === "Running";
  }

  /**
   * `Computing Unit: <name>`, the shape the warehouse trigger uses: which picker
   * this is, plus the name it ellipsises. The status stays where it already
   * lives — the badge's colour here, its words in the dropdown rows.
   */
  get computingUnitButtonTooltip(): string {
    const selected = this.selectedComputingUnit;
    return selected ? `Computing Unit: ${selected.computingUnit.name}` : "Computing Unit";
  }

  computeStatus(): string {
    if (!this.selectedComputingUnit) {
      // Nothing is being processed when nothing is selected; "processing" would
      // render a pulsing blue dot claiming work that is not happening.
      return "default";
    }

    const status = this.selectedComputingUnit.status;
    if (status === "Running") {
      return "success";
    } else if (status === "Pending" || status === "Terminating") {
      return "warning";
    } else if (status === "Stopped") {
      return "default";
    } else {
      return "error";
    }
  }

  /**
   * Determines if a unit cannot be selected (disabled in the dropdown)
   */
  cannotSelectUnit(unit: DashboardWorkflowComputingUnit): boolean {
    return !isComputingUnitSelectable(unit.status);
  }

  isSelectedUnit(unit: DashboardWorkflowComputingUnit): boolean {
    return unit.computingUnit.uri === this.selectedComputingUnit?.computingUnit.uri;
  }

  // Determines if the GPU selection dropdown should be shown
  showGpuSelection(): boolean {
    // If the options fetch failed, err on the side of showing the GPU row —
    // the metrics template additionally requires the unit's own GPU limit to
    // be non-zero, so this cannot show a GPU row for a GPU-less unit.
    if (this.gpuOptionsFetchFailed) {
      return true;
    }
    // Don't show GPU selection if there are no options or only "0" option
    return this.gpuOptions.length > 1 || (this.gpuOptions.length === 1 && this.gpuOptions[0] !== "0");
  }

  showAddComputeUnitModalVisible(defaultName?: string): void {
    if (defaultName !== undefined && this.computingUnitCreateModal) {
      this.computingUnitCreateModal.newComputingUnitName = defaultName;
    }
    this.addComputeUnitModalVisible = true;
  }

  onComputingUnitCreated(unit: DashboardWorkflowComputingUnit): void {
    // Creating a unit from here is as explicit a choice as picking one.
    this.onPickComputingUnit(unit);
  }

  openComputingUnitMetadataModal(unit: DashboardWorkflowComputingUnit) {
    this.modalService.create({
      nzTitle: "Computing Unit Information",
      nzContent: ComputingUnitMetadataComponent,
      nzData: unit,
      nzFooter: null,
      nzMaskClosable: true,
      nzWidth: "600px",
    });
  }

  canStart = canStartComputingUnit;
  canStop = canStopComputingUnit;

  startComputingUnit(unit: DashboardWorkflowComputingUnit): void {
    this.computingUnitActionsService.start(unit);
  }

  stopComputingUnit(unit: DashboardWorkflowComputingUnit): void {
    this.computingUnitActionsService.confirmAndStop(unit);
  }

  /**
   * Terminate a computing unit.
   * @param cuid The CUID of the unit to terminate.
   */
  terminateComputingUnit(cuid: number): void {
    const unit = this.allComputingUnits.find(u => u.computingUnit.cuid === cuid);

    if (!unit) {
      this.notificationService.error("Invalid computing unit.");
      return;
    }

    this.computingUnitActionsService.confirmAndTerminate(cuid, unit);

    if (this.selectedComputingUnit?.computingUnit.type === "local") {
      this.workflowPveService
        .deleteEnvironments(cuid)
        .pipe(untilDestroyed(this))
        .subscribe({
          error: (err: unknown) => {
            console.error("Failed to delete PVE environments", err);
          },
        });
    }
  }

  /**
   * Start editing the name of a computing unit.
   */
  startEditingUnitName(unit: DashboardWorkflowComputingUnit): void {
    if (!unit.isOwner) {
      this.notificationService.error("Only owners can rename computing units");
      return;
    }

    this.editingNameOfUnit = unit.computingUnit.cuid;
    this.editingUnitName = unit.computingUnit.name;

    // Force change detection and focus the input
    this.cdr.detectChanges();
    setTimeout(() => {
      const input = document.querySelector(".unit-name-edit-input") as HTMLInputElement;
      if (input) {
        input.focus();
        input.select();
      }
    }, 0);
  }

  /**
   * Confirm the new name and update the computing unit.
   */
  confirmUpdateUnitName(cuid: number, newName: string): void {
    const trimmedName = newName.trim();

    const validationError = validateName(trimmedName);
    if (validationError) {
      this.notificationService.error(validationError);
      this.cancelEditingUnitName();
      return;
    }

    this.computingUnitService
      .renameComputingUnit(cuid, trimmedName)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: () => {
          this.notificationService.success("Successfully renamed computing unit");
          // Update the local unit name immediately for better UX
          const unit = this.allComputingUnits.find(u => u.computingUnit.cuid === cuid);
          if (unit) {
            unit.computingUnit.name = trimmedName;
          }
          // Also update the selected unit if it's the one being renamed
          if (this.selectedComputingUnit?.computingUnit.cuid === cuid) {
            this.selectedComputingUnit.computingUnit.name = trimmedName;
          }
          // Refresh the computing units list
          this.computingUnitStatusService.refreshComputingUnitList();
        },
        error: (err: unknown) => {
          this.notificationService.error(`Failed to rename computing unit: ${extractErrorMessage(err)}`);
        },
      })
      .add(() => {
        this.editingNameOfUnit = null;
        this.editingUnitName = "";
      });
  }

  /**
   * Cancel editing the computing unit name.
   */
  cancelEditingUnitName(): void {
    this.editingNameOfUnit = null;
    this.editingUnitName = "";
  }

  getCurrentComputingUnitCpuUsage(): string {
    return this.selectedComputingUnit ? this.selectedComputingUnit.metrics.cpuUsage : "NaN";
  }

  getCurrentComputingUnitMemoryUsage(): string {
    return this.selectedComputingUnit ? this.selectedComputingUnit.metrics.memoryUsage : "NaN";
  }

  getCurrentComputingUnitCpuLimit(): string {
    return this.selectedComputingUnit ? this.selectedComputingUnit.computingUnit.resource.cpuLimit : "NaN";
  }

  getCurrentComputingUnitMemoryLimit(): string {
    return this.selectedComputingUnit ? this.selectedComputingUnit.computingUnit.resource.memoryLimit : "NaN";
  }

  getCurrentComputingUnitGpuLimit(): string {
    return this.selectedComputingUnit ? this.selectedComputingUnit.computingUnit.resource.gpuLimit : "NaN";
  }

  getCurrentComputingUnitJvmMemorySize(): string {
    return this.selectedComputingUnit ? this.selectedComputingUnit.computingUnit.resource.jvmMemorySize : "NaN";
  }

  getCurrentSharedMemorySize(): string {
    return this.selectedComputingUnit ? this.selectedComputingUnit.computingUnit.resource.shmSize : "NaN";
  }

  /**
   * Returns the badge color based on computing unit status
   */
  getBadgeColor(status: string): string {
    return getComputingUnitBadgeColor(status);
  }

  getCpuLimit(): number {
    return parseResourceNumber(this.getCurrentComputingUnitCpuLimit());
  }

  getGpuLimit(): string {
    return this.getCurrentComputingUnitGpuLimit();
  }

  getJvmMemorySize(): string {
    return this.getCurrentComputingUnitJvmMemorySize();
  }

  getSharedMemorySize(): string {
    return this.getCurrentSharedMemorySize();
  }

  getCpuLimitUnit(): string {
    return getComputingUnitCpuLimitUnit(parseResourceUnit(this.getCurrentComputingUnitCpuLimit()));
  }

  getMemoryLimit(): number {
    return parseResourceNumber(this.getCurrentComputingUnitMemoryLimit());
  }

  getMemoryLimitUnit(): string {
    return parseResourceUnit(this.getCurrentComputingUnitMemoryLimit());
  }

  getCpuValue(): number {
    const usage = this.getCurrentComputingUnitCpuUsage();
    const limit = this.getCurrentComputingUnitCpuLimit();
    if (usage === "N/A" || limit === "N/A") return 0;
    const displayUnit = this.getCpuLimitUnit() === "CPU" ? "" : this.getCpuLimitUnit();
    const usageValue = cpuResourceConversion(usage, displayUnit);
    return parseFloat(usageValue);
  }

  getMemoryValue(): number {
    const usage = this.getCurrentComputingUnitMemoryUsage();
    const limit = this.getCurrentComputingUnitMemoryLimit();
    if (usage === "N/A" || limit === "N/A") return 0;
    const displayUnit = this.getMemoryLimitUnit();
    const usageValue = memoryResourceConversion(usage, displayUnit);
    return parseFloat(usageValue);
  }

  getCpuPercentage(): number {
    return cpuPercentage(this.getCurrentComputingUnitCpuUsage(), this.getCurrentComputingUnitCpuLimit());
  }

  getMemoryPercentage(): number {
    return memoryPercentage(this.getCurrentComputingUnitMemoryUsage(), this.getCurrentComputingUnitMemoryLimit());
  }

  getCpuStatus(): "success" | "exception" | "active" | "normal" {
    return getComputingUnitCpuStatus(this.getCpuPercentage());
  }

  getMemoryStatus(): "success" | "exception" | "active" | "normal" {
    return getComputingUnitMemoryStatus(this.getMemoryPercentage());
  }

  public async onClickOpenShareAccess(cuid: number): Promise<void> {
    this.computingUnitActionsService.openShareAccessModal(cuid, true);
  }

  onDropdownVisibilityChange(visible: boolean): void {
    this.dropdownRefresh?.unsubscribe();
    if (visible) {
      this.computingUnitStatusService.refreshComputingUnitList();
      // The other units can start or stop meanwhile, and only the selected one is polled.
      this.dropdownRefresh = interval(5000)
        .pipe(untilDestroyed(this))
        .subscribe(() => this.computingUnitStatusService.refreshComputingUnitList());
    }
  }

  trackByIndex(index: number): number {
    return index;
  }

  addPackage(index: number): void {
    const env = this.pves[index];
    env.newPackages.push({ name: "", version: "", versionOp: undefined, deleteToggle: false });
  }

  togglePackageDelete(index: number, pkg: PveUserPackageRow): void {
    const env = this.pves[index];

    pkg.deleteToggle = !pkg.deleteToggle;

    const version = pkg.version ?? "";

    env.deletingPackages = env.deletingPackages.filter(p => !(p.name === pkg.name && p.version === version));

    if (pkg.deleteToggle) {
      env.deletingPackages.push({ name: pkg.name, version });
    }
  }

  showPVEmodalVisible(): void {
    this.pveModalVisible = true;
    this.getPVEs();
    this.refreshAvailableDbPves();
  }

  isSavedPveInstalledInCu(name: string): boolean {
    const trimmed = name.trim();
    return this.pves.some(p => p.isLocked && p.name.trim() === trimmed);
  }

  /**
   * Whether the per-environment "OK" (create/install) button should be
   * disabled: true until the environment name has non-whitespace content.
   */
  isCreateDisabled(pve: PveDraft): boolean {
    return !pve.name.trim();
  }

  private refreshAvailableDbPves(): void {
    this.workflowPveService
      .listUserPves()
      .pipe(untilDestroyed(this))
      .subscribe({
        next: records => {
          this.availableDbPves = records;
        },
        error: (err: unknown) => {
          console.error("Failed to fetch saved Python environments", err);
          this.availableDbPves = [];
        },
      });
  }

  // Triggered when the user picks a saved PVE in the picker. Builds a new
  // env card from its name + packages and starts CU install flow
  // (createVirtualEnvironment), so pip output streams into the same panel.
  installFromSavedPve(veid: number): void {
    const saved = this.availableDbPves.find(p => p.veid === veid);
    if (!saved) return;

    const trimmedName = saved.name.trim();
    const dbRows = this.parseDbPackages(saved.packages);

    const existingIndex = this.pves.findIndex(p => p.isLocked && p.name.trim() === trimmedName);
    if (existingIndex !== -1) {
      this.applySavedPveAsUpdate(existingIndex, saved.name, dbRows);
      return;
    }

    this.pves.push({
      name: saved.name,
      userPackages: [],
      newPackages: dbRows,
      deletingPackages: [],
      pipOutput: "",
      prettyPipOutput: "",
      expanded: true,
      isInstalling: false,
      isLocked: false,
    });

    const newIndex = this.pves.length - 1;

    setTimeout(() => this.createVirtualEnvironment(newIndex), 0);
  }

  private parseDbPackages(packages: Record<string, string> | null | undefined): PveUserPackageRow[] {
    return Object.entries(packages ?? {}).map(([name, raw]) => {
      const match = raw?.match?.(/^(==|>=|<=)(.*)$/);
      return {
        name,
        versionOp: (match ? match[1] : "==") as "==" | ">=" | "<=",
        version: match ? match[2] : raw ?? "",
      };
    });
  }

  // Computes the diff between the saved DB record and the locked card's
  // current user packages, then triggers the existing update path
  private applySavedPveAsUpdate(index: number, displayName: string, dbRows: PveUserPackageRow[]): void {
    const existing = this.pves[index];

    const dbByName = new Map(dbRows.map(p => [p.name.trim().toLowerCase(), p]));
    const existingByName = new Map(existing.userPackages.map(p => [p.name.trim().toLowerCase(), p]));

    const toInstall: PveUserPackageRow[] = [];
    const toDelete: { name: string; version: string }[] = [];

    dbByName.forEach((db, key) => {
      const cur = existingByName.get(key);
      if (!cur) {
        toInstall.push({ name: db.name, versionOp: db.versionOp, version: db.version });
      } else if ((cur.version ?? "").trim() !== (db.version ?? "").trim()) {
        toDelete.push({ name: cur.name, version: (cur.version ?? "").trim() });
        toInstall.push({ name: db.name, versionOp: db.versionOp, version: db.version });
      }
    });

    existingByName.forEach((cur, key) => {
      if (!dbByName.has(key)) {
        toDelete.push({ name: cur.name, version: (cur.version ?? "").trim() });
      }
    });

    if (toInstall.length === 0 && toDelete.length === 0) {
      this.notificationService.success(`"${displayName}" is already up to date in this computing unit.`);
      return;
    }

    const deletingKeys = new Set(toDelete.map(p => p.name.trim().toLowerCase()));
    existing.userPackages = existing.userPackages.filter(p => !deletingKeys.has(p.name.trim().toLowerCase()));
    existing.newPackages = toInstall;
    existing.deletingPackages = toDelete;
    existing.expanded = true;

    setTimeout(() => this.createVirtualEnvironment(index), 0);
  }

  closePveModal(): void {
    this.pves.forEach(pve => {
      pve.socket?.close();
      pve.socket = undefined;
      pve.isInstalling = false;
    });

    this.availableDbPves = [];
    this.pveModalVisible = false;
  }

  getPVEs(): void {
    const cuId = this.pveComputingUnit!.computingUnit.cuid;
    this.systemPackagesLoading = true;

    this.workflowPveService
      .fetchPVEs(cuId)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: (resp: PvePackageResponse[]) => {
          this.pves = resp.map(pve => ({
            name: pve.pveName,
            userPackages: this.parsePackageRows(pve.userPackages),
            newPackages: [],
            deletingPackages: [],
            expanded: false,
            isInstalling: false,
            pipOutput: "",
            prettyPipOutput: "",
            isLocked: true,
          }));

          this.workflowPveService
            .getSystemPackages(cuId)
            .pipe(untilDestroyed(this))
            .subscribe({
              next: installedResp => {
                this.systemPackages = installedResp.system.map(pkgStr => {
                  const [name, version] = pkgStr.split("==");
                  return {
                    name: name.trim(),
                    version: (version ?? "").trim(),
                  };
                });
                this.systemPackagesLoading = false;
              },
              error: (err: unknown) => {
                console.error("Failed to fetch system packages:", err);
                this.systemPackages = [];
                this.systemPackagesLoading = false;
              },
            });
        },
        error: (err: unknown) => {
          console.error("Failed to fetch PVEs:", err);
          this.pves = [];
          this.systemPackages = [];
          this.systemPackagesLoading = false;
        },
      });
  }

  scrollToBottomOfPipModal(index: number) {
    setTimeout(() => {
      const pre = document.getElementById(`pip-log-${index}`) as HTMLElement | null;
      if (pre) {
        pre.scrollTop = pre.scrollHeight;
      }
    }, 50);
  }

  // Converts raw pip output for UI rendering by escaping unsafe characters and
  // applying styling to exit codes, errors, warnings, and common success messages.
  updatePrettyPipOutput(index: number) {
    const env = this.pves[index];

    const escapeHtml = (s: string) =>
      s
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#39;");

    const raw = env.pipOutput ?? "";
    const safe = escapeHtml(raw);

    env.prettyPipOutput = safe
      .replace(/^(\[pip\] Successfully installed.*)$/gm, '<span class="pip-exit ok"><strong>$1</strong></span>')

      .replace(
        /^(\[(?:PVE|pip|pve)\].*finished with exit code\s+0.*)$/gm,
        '<span class="pip-exit ok"><strong>$1</strong></span>'
      )

      .replace(/^(\[PVE\] Running pip freeze.*)$/gm, '<span class="pip-exit ok"><strong>$1</strong></span>')

      .replace(/^(\[(?:PVE|pip|pve)\]\[ERR\].*)$/gm, '<span class="pip-exit err"><strong>$1</strong></span>')

      .replace(/^(\[PVE\] Skipped.*)$/gm, '<span class="pip-exit err"><strong>$1</strong></span>')

      .replace(/\n/g, "<br/>");
  }

  private runPveWebSocket(
    index: number,
    action: "create" | "install",
    initialMessage: string,
    packages: string[] = [],
    onDone?: () => void
  ): void {
    const cuId = this.pveComputingUnit!.computingUnit.cuid;
    const env = this.pves[index];
    const trimmedName = env.name.trim();

    env.socket?.close();

    const websocketUrl = this.workflowPveService.getPveWebSocketUrl(cuId, trimmedName, action, packages);

    const socket = new WebSocket(websocketUrl);

    this.pves[index] = {
      ...env,
      name: trimmedName,
      socket,
      pipOutput: initialMessage,
      isInstalling: true,
      isLocked: true,
    };

    this.updatePrettyPipOutput(index);
    this.scrollToBottomOfPipModal(index);

    socket.onmessage = event => {
      this.ngZone.run(() => {
        const currentEnv = this.pves[index];

        if (event.data === "__DONE__") {
          this.pves[index] = {
            ...currentEnv,
            socket: undefined,
            isInstalling: false,
            isLocked: true,
          };

          socket.close();
          onDone?.();

          this.cdr.detectChanges();
          return;
        }

        this.pves[index] = {
          ...currentEnv,
          pipOutput: `${currentEnv.pipOutput ?? ""}${event.data}\n`,
        };

        this.updatePrettyPipOutput(index);
        this.scrollToBottomOfPipModal(index);
        this.cdr.detectChanges();
      });
    };

    socket.onerror = () => {
      this.ngZone.run(() => {
        const currentEnv = this.pves[index];

        this.pves[index] = {
          ...currentEnv,
          pipOutput: `${currentEnv.pipOutput ?? ""}\n[WebSocket error]\n`,
          socket: undefined,
          isInstalling: false,
          isLocked: true,
        };

        socket.close();
        this.updatePrettyPipOutput(index);
        this.cdr.detectChanges();
      });
    };
  }

  private refreshUserPackages(index: number): void {
    const env = this.pves[index];

    this.workflowPveService
      .getUserPackages(this.pveComputingUnit!.computingUnit.cuid, env.name)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: pkgs => {
          env.userPackages = this.parsePackageRows(pkgs);
          this.cdr.detectChanges();
        },
        error: (e: unknown) => console.error("Failed to refresh user packages", e),
      });
  }

  createVirtualEnvironment(index: number): void {
    const env = this.pves[index];
    const trimmedName = env.name.trim();

    if (!/^[a-zA-Z0-9]+$/.test(trimmedName)) {
      this.notificationService.error("Environment name must contain only letters and numbers.");
      return;
    }

    if (env.isLocked) {
      this.deleteUserPackages(index, () => {
        this.installUserPackages(index);
      });
      return;
    }

    const duplicateExists = this.pves.some((pve, i) => i !== index && (pve.name ?? "").trim() === trimmedName);

    if (duplicateExists) {
      this.notificationService.error("An environment with this name already exists.");
      return;
    }

    this.runPveWebSocket(index, "create", "Creating virtual environment...\n", [], () => {
      this.deleteUserPackages(index, () => {
        this.installUserPackages(index);
      });
    });
  }

  private installUserPackages(index: number): void {
    const env = this.pves[index];

    const missingVersionPackage = env.newPackages?.find(
      pkg => pkg.name?.trim() && (!pkg.versionOp?.trim() || !pkg.version?.trim())
    );

    if (missingVersionPackage) {
      this.notificationService.error("Please specify an operator and version for each package.");
      return;
    }

    const systemPackageNames = new Set(this.systemPackages.map(pkg => pkg.name.trim().toLowerCase()));

    const userPackageNames = new Set(env.userPackages.map(pkg => pkg.name.trim().toLowerCase()));

    const packageArray =
      env.newPackages
        ?.filter(pkg => pkg.name?.trim())
        .filter(pkg => {
          const packageName = pkg.name.trim().toLowerCase();

          if (systemPackageNames.has(packageName)) {
            this.notificationService.error(`Skipped ${pkg.name}: already installed as a system package.`);
            return false;
          }

          if (userPackageNames.has(packageName)) {
            this.notificationService.error(`Skipped ${pkg.name}: already installed in this environment.`);
            return false;
          }

          return true;
        })
        .map(pkg => `${pkg.name.trim()}${pkg.versionOp}${(pkg.version ?? "").trim()}`) ?? [];

    if (packageArray.length === 0) {
      this.pves[index].newPackages = [];
      this.pves[index].isInstalling = false;
      this.refreshUserPackages(index);
      return;
    }

    this.runPveWebSocket(index, "install", "Installing user packages...\n", packageArray, () => {
      this.pves[index].newPackages = [];
      this.refreshUserPackages(index);
    });
  }

  private parsePackageRows(packages: string[]): PveUserPackageRow[] {
    return packages.map(pkgStr => {
      const [name, version] = pkgStr.split("==");
      return {
        name: name.trim(),
        versionOp: "==" as const,
        version: (version ?? "").trim(),
      };
    });
  }

  private deleteUserPackages(index: number, onDone?: () => void): void {
    const cuId = this.pveComputingUnit!.computingUnit.cuid;
    const pveName = this.pves[index].name.trim();
    const packagesToDelete = [...this.pves[index].deletingPackages];

    if (packagesToDelete.length === 0) {
      onDone?.();
      return;
    }

    this.pves[index] = {
      ...this.pves[index],
      pipOutput: `${this.pves[index].pipOutput ?? ""}Deleting user packages...\n`,
      isInstalling: true,
    };

    let deleteIndex = 0;

    const deleteNext = (): void => {
      if (deleteIndex >= packagesToDelete.length) {
        this.pves[index].deletingPackages = [];
        this.refreshUserPackages(index);
        onDone?.();
        return;
      }

      const pkg = packagesToDelete[deleteIndex];

      this.workflowPveService
        .deletePackage(cuId, pveName, pkg.name)
        .pipe(untilDestroyed(this))
        .subscribe({
          next: messages => {
            this.pves[index].pipOutput = `${this.pves[index].pipOutput ?? ""}${messages.join("\n")}\n`;

            this.updatePrettyPipOutput(index);
            this.scrollToBottomOfPipModal(index);

            deleteIndex++;
            deleteNext();
          },
          error: () => {
            this.pves[index].pipOutput =
              `${this.pves[index].pipOutput ?? ""}[PVE][ERR] Failed to delete package: ${pkg.name}\n`;

            this.updatePrettyPipOutput(index);
            this.scrollToBottomOfPipModal(index);

            deleteIndex++;
            deleteNext();
          },
        });
    };

    deleteNext();
  }
}
