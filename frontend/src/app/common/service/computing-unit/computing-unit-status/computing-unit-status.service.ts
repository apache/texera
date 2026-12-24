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

import { Injectable, OnDestroy } from "@angular/core";
import { HttpErrorResponse } from "@angular/common/http";
import { BehaviorSubject, EMPTY, exhaustMap, finalize, interval, Observable, of, Subject, Subscription } from "rxjs";
import { catchError, distinctUntilChanged, filter, map, switchMap, take, tap } from "rxjs/operators";
import { DashboardWorkflowComputingUnit } from "../../../type/workflow-computing-unit";
import { WorkflowComputingUnitManagingService } from "../workflow-computing-unit/workflow-computing-unit-managing.service";
import { WorkflowWebsocketService } from "../../../../workspace/service/workflow-websocket/workflow-websocket.service";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { ComputingUnitState } from "../../../type/computing-unit-connection.interface";
import { isDefined } from "../../../util/predicate";
import { WorkflowStatusService } from "../../../../workspace/service/workflow-status/workflow-status.service";
import { UserService } from "../../user/user.service";

/** Whether the unit has no running pod to connect to. */
const cannotConnect = (unit: DashboardWorkflowComputingUnit) => unit.status === "Stopped" || unit.status === "Pending";

/**
 * Service that manages and provides access to computing unit status information
 * across the application.
 *
 * This service is agnostic to whether the computing unit manager is enabled or not.
 * In local mode, it will provide a default local computing unit with status based on websocket connection.
 */
@UntilDestroy()
@Injectable({
  providedIn: "root",
})
export class ComputingUnitStatusService implements OnDestroy {
  // Behavior subjects to track and broadcast state changes
  private selectedUnitSubject = new BehaviorSubject<DashboardWorkflowComputingUnit | null>(null);
  private readonly allComputingUnitsSubject = new BehaviorSubject<DashboardWorkflowComputingUnit[]>([]);

  private readonly refreshComputingUnitListSignal = new Subject<void>();

  // Emits when the active connection is torn down to switch computing units, so
  // session consumers can clear their websocket-derived state.
  private readonly connectionResetSubject = new Subject<void>();

  // Refresh interval in milliseconds
  private readonly REFRESH_INTERVAL_MS = 2000;
  private refreshSubscription: Subscription | null = null;
  private currentConnectedCuid?: number;
  private currentConnectedWid?: number;
  private selectedUnitPoll?: Subscription;
  /** Whether the websocket of the selected unit is open, or trying to open. */
  private socketOpen = false;
  /** The units whose start request is not answered yet. */
  private readonly startingCuids = new Set<number>();

  constructor(
    private computingUnitService: WorkflowComputingUnitManagingService,
    private workflowWebsocketService: WorkflowWebsocketService,
    private workflowStatusService: WorkflowStatusService,
    private userService: UserService
  ) {
    // Initialize the service by loading computing units
    this.initializeService();

    // Monitor websocket connection status
    this.monitorConnectionStatus();
  }

  // Initialize the service with available computing units
  private initializeService(): void {
    this.computingUnitService
      .listComputingUnits()
      .pipe(untilDestroyed(this))
      .subscribe(units => {
        this.setComputingUnitsState(units);
      });

    // Set up periodic refresh
    this.startRefreshInterval();
  }

  public refreshComputingUnitList(): void {
    this.refreshComputingUnitListSignal.next();
  }

  /**
   * Ends a failed fetch without ending the stream it runs in. An HTTP failure is expected
   * while the backend is unavailable and stays silent: the request is visible in the
   * browser's Network panel and the next signal or tick retries. Anything else, such as an
   * error in the response mapping, is a bug and is logged before being dropped.
   */
  private swallowFetchError(pipeline: string): (err: unknown) => Observable<never> {
    return err => {
      if (!(err instanceof HttpErrorResponse)) {
        console.error(
          `Computing unit ${pipeline} failed with a non-HTTP error, likely a bug in response handling:`,
          err
        );
      }
      return EMPTY;
    };
  }

  private startPollingSelectedUnit(cuid: number): void {
    // cancel previous poll, if any
    this.selectedUnitPoll?.unsubscribe();

    this.selectedUnitPoll = interval(this.REFRESH_INTERVAL_MS)
      .pipe(
        // each tick → get fresh data for *this* cuid
        // A failed fetch ends only that request, not the polling stream.
        exhaustMap(() =>
          this.computingUnitService.getComputingUnit(cuid).pipe(catchError(this.swallowFetchError("status poll")))
        ),
        untilDestroyed(this)
      )
      .subscribe(unit => {
        if (unit.computingUnit.terminateTime) {
          // Terminated elsewhere. This request still answers, but the list no longer has the unit.
          unit = { ...unit, status: "Terminating" };
          this.refreshComputingUnitList();
        }
        this.updateUnitInList(unit);
      }); // merge into cache
  }

  private stopPollingSelectedUnit(): void {
    this.selectedUnitPoll?.unsubscribe();
    this.selectedUnitPoll = undefined;
  }
  // Update computing units list and the selected unit
  private setComputingUnitsState(units: DashboardWorkflowComputingUnit[]): void {
    // A poll sent before the start still says Stopped.
    units = units.map(unit =>
      this.startingCuids.has(unit.computingUnit.cuid) ? { ...unit, status: "Pending" as const } : unit
    );
    this.allComputingUnitsSubject.next(units);

    const updatedSelectedUnit = units.find(
      unit => unit.computingUnit.cuid === this.selectedUnitSubject.value?.computingUnit.cuid
    );

    if (updatedSelectedUnit) {
      this.selectedUnitSubject.next(updatedSelectedUnit);
      if (this.socketOpen ? cannotConnect(updatedSelectedUnit) : updatedSelectedUnit.status === "Running") {
        this.updateSocket(updatedSelectedUnit);
      }
    } else if (this.selectedUnitSubject.value) {
      // The selected unit is no longer in the list
      this.currentConnectedCuid = undefined;
      this.selectedUnitSubject.next(null);
      this.stopPollingSelectedUnit();
    }
  }

  /** Opens the websocket, or closes it while the unit has no running pod. */
  private updateSocket(unit: DashboardWorkflowComputingUnit): void {
    if (!isDefined(this.currentConnectedWid)) {
      return;
    }
    this.socketOpen = !cannotConnect(unit);
    if (this.socketOpen) {
      this.workflowWebsocketService.openWebsocket(
        this.currentConnectedWid,
        this.userService.getCurrentUser()?.uid,
        this.currentConnectedCuid
      );
    } else {
      this.workflowWebsocketService.closeWebsocket();
    }
  }

  // Monitor the connection status of the websocket service
  private monitorConnectionStatus(): void {
    this.workflowWebsocketService // use websocket’s native stream
      .getConnectionStatusStream()
      .pipe(
        distinctUntilChanged(), // react only to real changes
        untilDestroyed(this)
      )
      .subscribe(() => {
        this.refreshComputingUnitList();
      });
  }

  // Start the interval to refresh computing unit data
  private startRefreshInterval(): void {
    if (this.refreshSubscription) {
      this.refreshSubscription.unsubscribe();
    }

    this.refreshSubscription = this.refreshComputingUnitListSignal
      .pipe(
        // A failed fetch ends only that request, not the refresh stream.
        switchMap(() =>
          this.computingUnitService.listComputingUnits().pipe(catchError(this.swallowFetchError("list refresh")))
        ),
        untilDestroyed(this)
      )
      .subscribe(units => {
        this.setComputingUnitsState(units);
      });
  }

  //
  /**
   * Select a computing unit **by its CUID** and emit the updated selection.
   */
  public selectComputingUnit(wid: number | undefined, cuid: number): void {
    const trySelect = (unit: DashboardWorkflowComputingUnit) => {
      // open websocket if needed
      const shouldReconnect = this.currentConnectedCuid !== cuid || this.currentConnectedWid !== wid;
      if (isDefined(wid) && shouldReconnect) {
        // Tear down stale state on switch even if the socket already dropped
        // (e.g. the prior unit was terminated), not just while still connected.
        const hadPreviousConnection = isDefined(this.currentConnectedWid) || isDefined(this.currentConnectedCuid);
        if (this.workflowWebsocketService.isConnected) {
          this.workflowWebsocketService.closeWebsocket();
        }
        if (hadPreviousConnection) {
          this.workflowStatusService.clearStatus();
          // switching units: signal consumers to clear their stale state
          this.connectionResetSubject.next();
        }

        this.currentConnectedCuid = cuid;
        this.currentConnectedWid = wid;
        this.updateSocket(unit);
        this.selectedUnitSubject.next(unit);
        this.startPollingSelectedUnit(cuid);
      }
    };

    // try immediate lookup in the current cache
    const cachedUnit = this.allComputingUnitsSubject.value.find(u => u.computingUnit.cuid === cuid);

    if (cachedUnit) {
      trySelect(cachedUnit);
      return;
    }

    // otherwise trigger a refresh and wait until the unit appears once
    this.refreshComputingUnitList();

    this.allComputingUnitsSubject
      .pipe(
        filter(units => units.some(u => u.computingUnit.cuid === cuid)),
        take(1),
        untilDestroyed(this)
      )
      .subscribe(units => {
        const unit = units.find(u => u.computingUnit.cuid === cuid)!;
        trySelect(unit);
      });
  }

  // Observable for the currently selected computing unit
  public getSelectedComputingUnit(): Observable<DashboardWorkflowComputingUnit | null> {
    return this.selectedUnitSubject.asObservable();
  }

  // Observable for all available computing units
  public getAllComputingUnits(): Observable<DashboardWorkflowComputingUnit[]> {
    return this.allComputingUnitsSubject;
  }

  // Get the current status of the selected computing unit as string
  public getStatus(): Observable<ComputingUnitState> {
    return this.selectedUnitSubject.pipe(
      map((unit: DashboardWorkflowComputingUnit | null) => {
        if (!unit) {
          return ComputingUnitState.NoComputingUnit;
        }

        // Convert string status to enum
        switch (unit.status) {
          case "Running":
            return ComputingUnitState.Running;
          case "Pending":
            return ComputingUnitState.Pending;
          case "Failed":
            return ComputingUnitState.Failed;
          case "Unknown":
            return ComputingUnitState.Unknown;
          case "Terminating":
            return ComputingUnitState.Terminating;
          case "Stopped":
            return ComputingUnitState.Stopped;
          default:
            return ComputingUnitState.Pending;
        }
      })
    );
  }

  /**
   * Emits when the connection is reset to switch computing units. Consumers
   * subscribe to clear their websocket-derived session state.
   */
  public getConnectionResetStream(): Observable<void> {
    return this.connectionResetSubject.asObservable();
  }

  /**
   * Tear down all websocket connection state when leaving the workspace, so
   * re-entering a workflow starts from a clean connection instead of reusing
   * the previous one.
   */
  public disconnect(): void {
    this.workflowWebsocketService.closeWebsocket();
    this.workflowStatusService.clearStatus();
    this.stopPollingSelectedUnit();
    this.currentConnectedCuid = undefined;
    this.currentConnectedWid = undefined;
    this.selectedUnitSubject.next(null);
  }

  // Clean up on service destroy
  ngOnDestroy(): void {
    this.refreshSubscription?.unsubscribe();
    this.selectedUnitPoll?.unsubscribe();

    this.selectedUnitSubject.complete();
    this.allComputingUnitsSubject.complete();
    this.connectionResetSubject.complete();
  }

  /**
   * Helper method to update a single unit in the units list
   */
  private updateUnitInList(updatedUnit: DashboardWorkflowComputingUnit): void {
    const merged: DashboardWorkflowComputingUnit[] = this.allComputingUnitsSubject.value.map(u =>
      u.computingUnit.cuid === updatedUnit.computingUnit.cuid ? updatedUnit : u
    );

    this.setComputingUnitsState(merged);
  }

  /**
   * Terminate a computing unit, ensuring websocket is closed first
   * @param cuid The ID of the computing unit to terminate
   * @returns Observable that completes when the termination process is done
   */
  public terminateComputingUnit(cuid: number): Observable<boolean> {
    const isSelected = this.selectedUnitSubject.value?.computingUnit.cuid === cuid;

    if (isSelected && this.workflowWebsocketService.isConnected) {
      this.workflowWebsocketService.closeWebsocket();
      this.workflowStatusService.clearStatus();
    }

    return this.computingUnitService.terminateComputingUnit(cuid).pipe(
      tap(() => {
        // trigger a single refresh; the refresh pipeline will
        // pull the new list and call setComputingUnitsState()
        this.refreshComputingUnitList();
      }),
      map(() => true),
      catchError(() => {
        return of(false);
      }),
      take(1) // complete after first emission
    );
  }

  /** Start a stopped unit. It shows as Pending right away, until the list is refreshed. */
  public startComputingUnit(cuid: number): Observable<Response> {
    this.startingCuids.add(cuid);
    this.setComputingUnitsState(this.allComputingUnitsSubject.value);
    return this.computingUnitService.startComputingUnit(cuid).pipe(
      finalize(() => {
        this.startingCuids.delete(cuid);
        this.refreshChangedUnit(cuid);
      })
    );
  }

  /** Stop a unit. Its websocket closes with the pod, and opens again once the unit is running. */
  public stopComputingUnit(cuid: number): Observable<Response> {
    return this.computingUnitService.stopComputingUnit(cuid).pipe(finalize(() => this.refreshChangedUnit(cuid)));
  }

  /** Restarts the poll and the refresh, to drop answers from before the unit was started or stopped. */
  private refreshChangedUnit(cuid: number): void {
    if (this.selectedUnitSubject.value?.computingUnit.cuid === cuid) {
      this.startPollingSelectedUnit(cuid);
    }
    this.refreshComputingUnitList();
  }

  /**
   * Get the current selected computing unit value synchronously
   */
  public getSelectedComputingUnitValue(): DashboardWorkflowComputingUnit | null {
    return this.selectedUnitSubject.value;
  }
}
