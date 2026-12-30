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

import { Component, OnDestroy, OnInit } from "@angular/core";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { WorkflowExecutionsEntry } from "../../../../dashboard/type/workflow-executions-entry";
import { ExecuteWorkflowService } from "../../../service/execute-workflow/execute-workflow.service";
import { WorkflowVersionService } from "../../../../dashboard/service/user/workflow-version/workflow-version.service";
import {
  WORKFLOW_EXECUTIONS_API_BASE_URL,
  WorkflowExecutionsService,
} from "../../../../dashboard/service/user/workflow-executions/workflow-executions.service";
import { HttpClient } from "@angular/common/http";
import { catchError, EMPTY, forkJoin, map, Observable, of, Subscription, switchMap, throwError, timer } from "rxjs";
import { ReplayExecutionInfo } from "../../../types/workflow-websocket.interface";
import { NotificationService } from "../../../../common/service/notification/notification.service";
import { NgIf, NgFor, DatePipe } from "@angular/common";
import {
  NzTableComponent,
  NzTheadComponent,
  NzTrDirective,
  NzTableCellDirective,
  NzThMeasureDirective,
  NzCellAlignDirective,
  NzTbodyComponent,
} from "ng-zorro-antd/table";

@UntilDestroy()
@Component({
  selector: "texera-time-travel",
  templateUrl: "time-travel.component.html",
  styleUrls: ["time-travel.component.scss"],
  imports: [
    NgIf,
    NzTableComponent,
    NzTheadComponent,
    NzTrDirective,
    NzTableCellDirective,
    NzThMeasureDirective,
    NzCellAlignDirective,
    NzTbodyComponent,
    NgFor,
    DatePipe,
  ],
})
export class TimeTravelComponent implements OnInit, OnDestroy {
  interactionHistories: { [eid: number]: string[] } = {};
  public executionList: WorkflowExecutionsEntry[] = [];
  expandedRows = new Set<number>(); // Tracks expanded rows by execution ID
  public revertedToInteraction: ReplayExecutionInfo | undefined = undefined;
  private selection?: Subscription;
  private previewOpen = false;

  constructor(
    private workflowActionService: WorkflowActionService,
    public executeWorkflowService: ExecuteWorkflowService,
    private workflowVersionService: WorkflowVersionService,
    private workflowExecutionsService: WorkflowExecutionsService,
    private notificationService: NotificationService,
    private http: HttpClient
  ) {}

  ngOnInit(): void {
    // gets the versions result and updates the workflow versions table displayed on the form
    timer(0, 5000) // trigger per 5 secs
      .pipe(untilDestroyed(this))
      .subscribe(e => {
        let wid = this.getWid();
        if (wid === undefined) {
          return;
        }
        this.displayExecutionWithLogs(wid);
      });
  }

  ngOnDestroy() {
    this.closeReplay();
  }

  private closeReplay(): void {
    this.selection?.unsubscribe();
    if (!this.previewOpen) return;
    this.previewOpen = false;
    const cancelled = this.executeWorkflowService.cancelPendingReplay();
    this.workflowVersionService.closeReadonlyWorkflowDisplay();
    if (this.revertedToInteraction && !cancelled) {
      try {
        this.executeWorkflowService.killWorkflow();
      } catch {
        // The replay may already have finished.
      }
    }
    this.revertedToInteraction = undefined;
  }

  public getWid(): number | undefined {
    return this.workflowActionService.getWorkflowMetadata()?.wid;
  }

  toggleRow(eId: number): void {
    if (this.expandedRows.has(eId)) {
      this.expandedRows.delete(eId);
    } else {
      this.expandedRows.add(eId);
      this.getInteractionHistory(eId); // Call only if needed
    }
  }

  retrieveInteractionHistory(wid: number, eid: number): Observable<string[]> {
    return this.http.get<string[]>(`${WORKFLOW_EXECUTIONS_API_BASE_URL}/${wid}/interactions/${eid}`);
  }

  public retrieveLoggedExecutions(wid: number): Observable<WorkflowExecutionsEntry[]> {
    return this.workflowExecutionsService.retrieveWorkflowExecutions(wid).pipe(
      map(executionList =>
        executionList.filter(execution => {
          return execution.logLocation ? execution.logLocation.length > 0 : false;
        })
      )
    );
  }

  getInteractionHistory(eid: number): void {
    let wid = this.getWid();
    if (wid === undefined) {
      return;
    }
    this.retrieveInteractionHistory(wid, eid)
      .pipe(untilDestroyed(this))
      .subscribe(data => {
        this.interactionHistories[eid] = data; // TODO:add FULL_REPLAY here to support fault tolerance.
      });
  }

  /**
   * calls the http get request service to display the versions result in the table
   */
  displayExecutionWithLogs(wid: number): void {
    this.retrieveLoggedExecutions(wid)
      .pipe(untilDestroyed(this))
      .subscribe(executions => {
        this.executionList = executions;
        this.expandedRows.forEach(row => this.getInteractionHistory(row));
      });
  }

  onInteractionClick(vid: number, eid: number, interaction: string) {
    const wid = this.getWid();
    if (wid === undefined) {
      return;
    }
    // A new preview would otherwise save the previous preview as the user's draft.
    this.closeReplay();
    const replay = { eid, interaction };
    this.selection = forkJoin({
      workflow: this.workflowVersionService.retrieveWorkflowByVersion(wid, vid),
      snapshot: this.workflowExecutionsService
        .retrieveMacroContent(wid, eid)
        .pipe(
          catchError((error: unknown) =>
            (error as { status?: number })?.status === 404 ? of(undefined) : throwError(() => error)
          )
        ),
    })
      .pipe(
        switchMap(({ workflow, snapshot }) => {
          if (wid !== this.getWid()) return EMPTY;
          this.previewOpen = true;
          this.workflowVersionService.displayReadonlyWorkflow(
            snapshot ? { ...workflow, content: { ...workflow.content, ...snapshot } } : workflow
          );
          const started = this.executeWorkflowService.executeWorkflowWithReplay(replay);
          return typeof started === "boolean" ? of(started) : started;
        }),
        untilDestroyed(this)
      )
      .subscribe({
        error: () => {
          this.closeReplay();
          this.notificationService.error("Could not replay the recorded workflow. Try again.");
        },
        next: started => {
          if (!started) return this.closeReplay();
          this.revertedToInteraction = replay;
          this.notificationService.info(`start replay to interaction ${interaction} at execution ${eid}`);
        },
      });
  }

  protected readonly requestIdleCallback = requestIdleCallback;
}
