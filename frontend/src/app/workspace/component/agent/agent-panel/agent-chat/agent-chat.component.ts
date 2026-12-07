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

import {
  Component,
  ViewChild,
  ElementRef,
  Input,
  OnInit,
  AfterViewChecked,
  ChangeDetectorRef,
  OnDestroy,
  OnChanges,
  SimpleChanges,
} from "@angular/core";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { Observable, Subject } from "rxjs";
import { distinctUntilChanged, filter, pairwise, startWith, takeUntil } from "rxjs/operators";
import { AgentConnectionState, AgentState, ReActStep } from "../../../../service/agent/agent-types";
import { AgentInfo, AgentService } from "../../../../service/agent/agent.service";
import { WorkflowActionService } from "../../../../service/workflow-graph/model/workflow-action.service";
import { NotificationService } from "../../../../../common/service/notification/notification.service";
import { WorkflowPersistService } from "../../../../../common/service/workflow-persist/workflow-persist.service";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NgIf, NgFor } from "@angular/common";
import { MarkdownComponent } from "ngx-markdown";
import { NzSpinComponent } from "ng-zorro-antd/spin";
import { NzInputDirective, NzAutosizeDirective } from "ng-zorro-antd/input";
import { FormsModule } from "@angular/forms";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ReActStepDetailModalComponent } from "../react-step-detail-modal/react-step-detail-modal.component";
import { NzModalComponent, NzModalContentDirective } from "ng-zorro-antd/modal";
import { NzTabsComponent, NzTabComponent } from "ng-zorro-antd/tabs";
import { NzInputNumberComponent } from "ng-zorro-antd/input-number";

/** True for a link the browser would load as a page: one that resolves to an http or https address. */
function isWebLink(href: string): boolean {
  try {
    const url = new URL(href, document.baseURI);
    return url.protocol === "http:" || url.protocol === "https:";
  } catch {
    return false;
  }
}

const AGENT_SETTING_DEFS = [
  {
    key: "maxOperatorResultCharLimit",
    label: "Max Operator Result Character Limit",
    hint: "Max characters for operator results (uses symmetric truncation)",
    min: 1000,
    max: 100000,
    step: 1000,
    defaultValue: 20000,
    savedMessage: "Max character limit saved",
  },
  {
    key: "maxOperatorResultCellCharLimit",
    label: "Max Cell Character Limit",
    hint: "Max characters per cell - truncates large cell values",
    min: 100,
    max: 20000,
    step: 100,
    defaultValue: 4000,
    savedMessage: "Max cell character limit saved",
  },
  {
    key: "toolTimeoutSeconds",
    label: "Tool Execution Timeout (seconds)",
    hint: "Max time for individual tool execution (1-600 seconds)",
    min: 1,
    max: 600,
    step: 10,
    defaultValue: 120,
    savedMessage: "Tool timeout saved",
  },
  {
    key: "executionTimeoutMinutes",
    label: "Workflow Execution Timeout (minutes)",
    hint: "Max time for workflow execution (1-60 minutes)",
    min: 1,
    max: 60,
    step: 1,
    defaultValue: 10,
    savedMessage: "Execution timeout saved",
  },
  {
    key: "maxSteps",
    label: "Max Steps per Message",
    hint: "Maximum reasoning/tool steps per message (1-50)",
    min: 1,
    max: 50,
    step: 1,
    defaultValue: 10,
    savedMessage: "Max steps saved",
  },
] as const;

type NumericAgentSetting = (typeof AGENT_SETTING_DEFS)[number] & { value: number };

@UntilDestroy()
@Component({
  selector: "texera-agent-chat",
  templateUrl: "agent-chat.component.html",
  styleUrls: ["agent-chat.component.scss"],
  imports: [
    ɵNzTransitionPatchDirective,
    NzIconDirective,
    NzTooltipDirective,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    NgIf,
    NgFor,
    MarkdownComponent,
    NzSpinComponent,
    NzInputDirective,
    FormsModule,
    NzAutosizeDirective,
    NzWaveDirective,
    ReActStepDetailModalComponent,
    NzModalComponent,
    NzModalContentDirective,
    NzTabsComponent,
    NzTabComponent,
    NzInputNumberComponent,
  ],
})
export class AgentChatComponent implements OnInit, AfterViewChecked, OnDestroy, OnChanges {
  @Input() agentInfo!: AgentInfo;
  @Input() isActive: boolean = false;
  @ViewChild("messageContainer", { static: false }) messageContainer?: ElementRef;

  /** All steps (for timeline rendering) */
  public agentResponses: ReActStep[] = [];
  /** Steps on the HEAD path only (for chat rendering) */
  public visibleSteps: ReActStep[] = [];
  public currentMessage = "";
  private shouldScrollToBottom = false;
  public isDetailsModalVisible = false;
  public selectedResponse: ReActStep | null = null;
  public hoveredMessageIndex: number | null = null;
  public isSystemInfoModalVisible = false;
  public systemPrompt: string = "";
  public availableTools: Array<{ name: string; description: string; inputSchema: any }> = [];
  public agentState: AgentState = AgentState.UNAVAILABLE;
  public connectionState: AgentConnectionState = AgentConnectionState.CONNECTING;

  // Current HEAD step ID in the version tree
  public currentHeadId: string | null = null;

  // System info modal state
  public readonly numericSettings: NumericAgentSetting[] = AGENT_SETTING_DEFS.map(setting => ({
    ...setting,
    value: setting.defaultValue,
  }));

  // Track if we disabled auto-persist so we can re-enable it on destroy
  private disabledAutoPersist = false;

  // Subject to control workflow subscription lifecycle
  private stopWorkflowSubscription$ = new Subject<void>();

  constructor(
    private agentService: AgentService,
    private workflowActionService: WorkflowActionService,
    private notificationService: NotificationService,
    private cdr: ChangeDetectorRef,
    private workflowPersistService: WorkflowPersistService
  ) {}

  ngOnInit(): void {
    if (!this.agentInfo) {
      return;
    }

    // Ensure workflow polling is started if we have a workflowId
    // This handles agents created via API that weren't created through the UI
    const workflowId = this.agentInfo.delegate?.workflowId;
    if (workflowId) {
      this.agentService.ensureWorkflowPolling(this.agentInfo.id, workflowId);
    }

    // The current state, then its changes (the BehaviorSubject emits the current value first)
    this.follow(this.agentService.getAgentState(this.agentInfo.id), state => (this.agentState = state));
    this.follow(this.agentService.getAgentStateObservable(this.agentInfo.id), state => (this.agentState = state));
    this.follow(
      this.agentService.getConnectionStateObservable(this.agentInfo.id),
      connectionState => (this.connectionState = connectionState)
    );

    this.follow(this.agentService.getReActStepsObservable(this.agentInfo.id), steps => {
      const previousLength = this.visibleSteps.length;
      this.agentResponses = steps;
      this.updateVisibleSteps();
      this.shouldScrollToBottom = true;

      // Automatically highlight the latest visible step
      if (this.visibleSteps.length > 0) {
        const latestIndex = this.visibleSteps.length - 1;
        const previousLatestIndex = previousLength - 1;

        if (
          this.hoveredMessageIndex === null ||
          this.hoveredMessageIndex === previousLatestIndex ||
          this.hoveredMessageIndex >= this.visibleSteps.length
        ) {
          this.setHoveredMessage(latestIndex);
        }
      }
    });

    this.follow(this.agentService.getHeadIdObservable(this.agentInfo.id), headId => {
      this.currentHeadId = headId;
      this.updateVisibleSteps();
    });

    // Subscribe to agent state changes to manage auto-persist
    // Disable auto-persist when agent is GENERATING, re-enable when AVAILABLE
    this.agentService
      .getAgentStateObservable(this.agentInfo.id)
      .pipe(startWith(AgentState.UNAVAILABLE), pairwise(), untilDestroyed(this))
      .subscribe(([previousState, currentState]) => {
        // When agent starts generating, disable auto-persist
        if (currentState === AgentState.GENERATING && previousState !== AgentState.GENERATING) {
          this.workflowPersistService.setWorkflowPersistFlag(false);
          this.disabledAutoPersist = true;
        }

        // Re-enable on any AVAILABLE after a disable: a run that ends while the socket is down
        // reaches AVAILABLE from UNAVAILABLE, not from GENERATING or STOPPING.
        if (currentState === AgentState.AVAILABLE && this.disabledAutoPersist) {
          this.workflowPersistService.setWorkflowPersistFlag(true);
          this.disabledAutoPersist = false;
        }
      });

    // Note: Workflow subscription is started/stopped via ngOnChanges based on isActive
    // This prevents automatic workflow switching when multiple agents are running

    // Start workflow subscription if already active
    if (this.isActive) {
      this.startWorkflowSubscription();
    }
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes["isActive"]) {
      if (this.isActive) {
        this.startWorkflowSubscription();
      } else {
        this.stopWorkflowSubscription();
      }
    }
  }

  /**
   * Start subscribing to workflow changes from the agent.
   * Only called when this agent tab is active.
   */
  /** Applies each value an agent stream emits, then redraws, until this component is destroyed. */
  private follow<T>(stream: Observable<T>, apply: (value: T) => void): void {
    stream.pipe(untilDestroyed(this)).subscribe(value => {
      apply(value);
      this.cdr.detectChanges();
    });
  }

  private startWorkflowSubscription(): void {
    if (!this.agentInfo) {
      return;
    }

    // Stop any existing subscription first
    this.stopWorkflowSubscription$.next();

    this.agentService
      .getWorkflowObservable(this.agentInfo.id)
      .pipe(
        filter(workflow => workflow !== null),
        distinctUntilChanged((prev, curr) => {
          // Compare workflow content to avoid unnecessary reloads
          if (!prev || !curr) return false;
          return JSON.stringify(prev.content) === JSON.stringify(curr.content);
        }),
        takeUntil(this.stopWorkflowSubscription$),
        untilDestroyed(this)
      )
      .subscribe(workflow => {
        if (workflow) {
          // A step that reaches the page before the agent's workflow has been fetched carries the
          // content alone. Reloaded as it came, it made the workspace forget which workflow it had
          // open: the title went blank and this agent's own tab locked as on another workflow. An
          // agent bound to the open workflow works on it, so that workflow's id and name stand in.
          // An agent bound to none keeps what it sent, so its content is not saved over this one.
          const open = this.workflowActionService.getWorkflowMetadata();
          const boundWid = this.agentInfo.delegate?.workflowId;
          const isBoundToOpen = !!boundWid && boundWid === open.wid;
          this.workflowActionService.reloadWorkflow(isBoundToOpen ? { ...open, ...workflow } : workflow, false, false);
        }
      });
  }

  /**
   * Stop subscribing to workflow changes.
   * Called when switching away from this agent tab.
   */
  private stopWorkflowSubscription(): void {
    this.stopWorkflowSubscription$.next();
  }

  ngOnDestroy(): void {
    // Stop workflow subscription
    this.stopWorkflowSubscription$.next();
    this.stopWorkflowSubscription$.complete();

    // Re-enable auto-persist if we disabled it
    if (this.disabledAutoPersist) {
      this.workflowPersistService.setWorkflowPersistFlag(true);
    }
  }

  ngAfterViewChecked(): void {
    if (this.shouldScrollToBottom) {
      this.scrollToBottom();
      this.shouldScrollToBottom = false;
    }
  }

  /** Makes the web links of a rendered message open in a new tab, so a click does not replace the editor. */
  public openLinksInNewTab(message: HTMLElement): void {
    message.querySelectorAll<HTMLAnchorElement>("a[href]").forEach(link => {
      if (isWebLink(link.getAttribute("href") ?? "")) {
        link.target = "_blank";
        link.rel = "noopener noreferrer";
      }
    });
  }

  public setHoveredMessage(index: number | null): void {
    // When unhovered (null), automatically revert to latest step
    if (index === null && this.visibleSteps.length > 0) {
      index = this.visibleSteps.length - 1;
    }

    this.hoveredMessageIndex = index;
    const hoveredStep = index !== null && index >= 0 ? this.visibleSteps[index] : null;
    this.agentService.setHoveredMessage(this.agentInfo.id, hoveredStep);
  }

  public showResponseDetails(response: ReActStep): void {
    this.selectedResponse = response;
    this.isDetailsModalVisible = true;
  }

  public showSystemInfo(): void {
    this.refreshSystemInfo();
    this.isSystemInfoModalVisible = true;
  }

  /**
   * Refresh system info from the agent.
   */
  private refreshSystemInfo(): void {
    this.agentService
      .getSystemInfo(this.agentInfo.id)
      .pipe(untilDestroyed(this))
      .subscribe(systemInfo => {
        this.systemPrompt = systemInfo.systemPrompt;
        this.availableTools = systemInfo.tools;
      });

    // Fetch settings from server
    this.agentService
      .getAgentSettings(this.agentInfo.id)
      .pipe(untilDestroyed(this))
      .subscribe(settings => {
        for (const setting of this.numericSettings) {
          setting.value = settings[setting.key] ?? setting.defaultValue;
        }
      });
  }

  public closeSystemInfoModal(): void {
    this.isSystemInfoModalVisible = false;
  }

  public sendMessage(): void {
    if (!this.currentMessage.trim() || !this.canSendMessage()) {
      return;
    }

    const userMessage = this.currentMessage.trim();
    this.currentMessage = "";

    // Fire-and-forget; responses stream in via the WebSocket subscription.
    this.agentService.sendMessage(this.agentInfo.id, userMessage);
  }

  /**
   * Check if messages can be sent (only when agent is available).
   */
  public canSendMessage(): boolean {
    return this.agentState === AgentState.AVAILABLE;
  }

  /**
   * Get the NG-ZORRO icon type based on current agent state.
   */
  public getStateIcon(): string {
    switch (this.agentState) {
      case AgentState.AVAILABLE:
        return "check-circle";
      case AgentState.GENERATING:
      case AgentState.STOPPING:
        return "sync";
      case AgentState.UNAVAILABLE:
      default:
        return "close-circle";
    }
  }

  /**
   * Get the icon color based on current agent state.
   */
  public getStateIconColor(): string {
    switch (this.agentState) {
      case AgentState.AVAILABLE:
        return "#52c41a";
      case AgentState.GENERATING:
      case AgentState.STOPPING:
        return "#1890ff";
      case AgentState.UNAVAILABLE:
      default:
        return "#ff4d4f";
    }
  }

  /**
   * Get the tooltip text for the state icon.
   */
  public getStateTooltip(): string {
    switch (this.agentState) {
      case AgentState.AVAILABLE:
        return "Agent is ready";
      case AgentState.GENERATING:
        return "Agent is generating response...";
      case AgentState.STOPPING:
        return "Agent is stopping...";
      case AgentState.UNAVAILABLE:
        return "Agent is unavailable";
      default:
        return "Agent status unknown";
    }
  }

  public onEnterPress(event: KeyboardEvent): void {
    if (!event.shiftKey) {
      event.preventDefault();
      this.sendMessage();
    }
  }

  private scrollToBottom(): void {
    if (this.messageContainer) {
      const element = this.messageContainer.nativeElement;
      element.scrollTop = element.scrollHeight;
    }
  }

  public stopGeneration(): void {
    this.agentService.stopGeneration(this.agentInfo.id);
  }

  public clearMessages(): void {
    this.agentService.clearMessages(this.agentInfo.id);
  }

  /**
   * Export the ReAct steps as a JSON file.
   * Fetches steps from the backend to get clean JSON (without Map objects).
   */
  public exportReActSteps(): void {
    if (this.visibleSteps.length === 0) {
      this.notificationService.warning("No ReAct steps to export");
      return;
    }

    this.agentService
      .getReActSteps(this.agentInfo.id)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: (steps: ReActStep[]) => {
          // Convert steps to plain objects (handle Map -> object for operatorAccess)
          const exportSteps = steps.map(step => {
            const plain: any = { ...step };
            if (step.operatorAccess) {
              const accessObj: Record<string, any> = {};
              step.operatorAccess.forEach((value, key) => {
                accessObj[key] = value;
              });
              plain.operatorAccess = accessObj;
            }
            return plain;
          });

          const exportData = {
            agentId: this.agentInfo.id,
            agentName: this.agentInfo.name,
            modelType: this.agentInfo.modelType,
            exportedAt: new Date().toISOString(),
            stepCount: exportSteps.length,
            steps: exportSteps,
          };

          const jsonString = JSON.stringify(exportData, null, 2);
          const blob = new Blob([jsonString], { type: "application/json" });
          const url = URL.createObjectURL(blob);

          const link = document.createElement("a");
          link.href = url;
          link.download = `${this.agentInfo.name}-react-steps-${new Date().toISOString().slice(0, 19).replace(/:/g, "-")}.json`;
          document.body.appendChild(link);
          link.click();
          document.body.removeChild(link);

          URL.revokeObjectURL(url);

          this.notificationService.success(`Exported ${exportSteps.length} ReAct steps`);
        },
        error: (err: unknown) => {
          console.error("Failed to export ReAct steps:", err);
          this.notificationService.error("Failed to export ReAct steps");
        },
      });
  }

  public isGenerating(): boolean {
    return this.agentState === AgentState.GENERATING;
  }

  public isAvailable(): boolean {
    return this.agentState === AgentState.AVAILABLE;
  }

  public isConnected(): boolean {
    return this.agentState !== AgentState.UNAVAILABLE;
  }

  public isConnectionLost(): boolean {
    return this.connectionState === AgentConnectionState.LOST;
  }

  public reconnect(): void {
    this.agentService.reconnectAgent(this.agentInfo.id);
  }

  public isStopping(): boolean {
    return this.agentState === AgentState.STOPPING;
  }

  /**
   * Recompute visibleSteps: only steps on the ancestor path from root to HEAD.
   */
  private updateVisibleSteps(): void {
    if (!this.currentHeadId || this.agentResponses.length === 0) {
      this.visibleSteps = this.agentResponses;
      return;
    }
    const stepMap = new Map(this.agentResponses.map(s => [s.id, s]));
    const ancestorIds = new Set<string>();
    let current: string | undefined = this.currentHeadId;
    while (current) {
      ancestorIds.add(current);
      current = stepMap.get(current)?.parentId;
    }
    this.visibleSteps = this.agentResponses.filter(s => ancestorIds.has(s.id));
  }

  public saveNumericSetting(setting: NumericAgentSetting): void {
    this.agentService
      .updateAgentSettings(this.agentInfo.id, { [setting.key]: setting.value })
      .pipe(untilDestroyed(this))
      .subscribe({
        next: () => this.notificationService.success(setting.savedMessage),
        error: () => {}, // Error already handled by service
      });
  }
}
