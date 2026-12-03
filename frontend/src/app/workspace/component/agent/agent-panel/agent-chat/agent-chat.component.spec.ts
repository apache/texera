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

import { ApplicationRef } from "@angular/core";
import { ComponentFixture, TestBed } from "@angular/core/testing";
import { HttpClientTestingModule } from "@angular/common/http/testing";
import { By } from "@angular/platform-browser";
import { NoopAnimationsModule } from "@angular/platform-browser/animations";
import { NzModalComponent, NzModalService } from "ng-zorro-antd/modal";
import { MarkdownModule } from "ngx-markdown";
import { BehaviorSubject, Observable, of, throwError } from "rxjs";
import { AgentChatComponent } from "./agent-chat.component";
import { ReActStepDetailModalComponent } from "../react-step-detail-modal/react-step-detail-modal.component";
import { AgentInfo, AgentService, AgentSettingsApi } from "../../../../service/agent/agent.service";
import { AgentConnectionState, AgentState, ReActStep } from "../../../../service/agent/agent-types";
import { WorkflowActionService } from "../../../../service/workflow-graph/model/workflow-action.service";
import { NotificationService } from "../../../../../common/service/notification/notification.service";
import { WorkflowPersistService } from "../../../../../common/service/workflow-persist/workflow-persist.service";
import { Workflow } from "../../../../../common/type/workflow";
import { commonTestProviders } from "../../../../../common/testing/test-utils";

const AGENT_ID = "agent-1";

/**
 * Subject-backed double of AgentService. The component's ngOnInit subscribes to
 * the state / steps / HEAD / workflow streams, so each test drives behavior by
 * calling `next(...)` on the corresponding subject — mirroring how the real
 * service pushes WebSocket updates through BehaviorSubjects.
 */
class MockAgentService {
  public stateSubject = new BehaviorSubject<AgentState>(AgentState.AVAILABLE);
  public stepsSubject = new BehaviorSubject<ReActStep[]>([]);
  public headIdSubject = new BehaviorSubject<string | null>(null);
  public workflowSubject = new BehaviorSubject<Workflow | null>(null);
  public connectionSubject = new BehaviorSubject<AgentConnectionState>(AgentConnectionState.CONNECTED);

  public ensureWorkflowPolling = vi.fn();
  public getConnectionStateObservable = vi.fn(
    (): Observable<AgentConnectionState> => this.connectionSubject.asObservable()
  );
  public reconnectAgent = vi.fn();
  public getAgentState = vi.fn((): Observable<AgentState> => of(this.stateSubject.getValue()));
  public getAgentStateObservable = vi.fn((): Observable<AgentState> => this.stateSubject.asObservable());
  public getReActStepsObservable = vi.fn((): Observable<ReActStep[]> => this.stepsSubject.asObservable());
  public getHeadIdObservable = vi.fn((): Observable<string | null> => this.headIdSubject.asObservable());
  public getWorkflowObservable = vi.fn((): Observable<Workflow | null> => this.workflowSubject.asObservable());
  public setHoveredMessage = vi.fn();
  public sendMessage = vi.fn();
  public stopGeneration = vi.fn();
  public clearMessages = vi.fn();
  public getReActSteps = vi.fn((): Observable<ReActStep[]> => of([]));
  public getSystemInfo = vi.fn(
    (): Observable<{
      systemPrompt: string;
      tools: Array<{ name: string; description: string; inputSchema: any; enabled: boolean }>;
    }> => of({ systemPrompt: "", tools: [] })
  );
  public getAgentSettings = vi.fn((): Observable<AgentSettingsApi> => of({}));
  public getAvailableOperatorTypes = vi.fn((): Observable<Array<{ type: string; description: string }>> => of([]));
  public updateAgentSettings = vi.fn(
    (_agentId: string, settings: Partial<AgentSettingsApi>): Observable<AgentSettingsApi> =>
      of(settings as AgentSettingsApi)
  );
}

function makeAgentInfo(overrides: Partial<AgentInfo> = {}): AgentInfo {
  return {
    id: AGENT_ID,
    name: "Test Agent",
    modelType: "gpt-test",
    ...overrides,
  };
}

function makeStep(overrides: Partial<ReActStep> = {}): ReActStep {
  const messageId = overrides.messageId ?? "m1";
  const stepId = overrides.stepId ?? 0;
  return {
    messageId,
    stepId,
    timestamp: new Date("2026-01-01T00:00:00Z"),
    role: "agent",
    content: "step content",
    isBegin: false,
    isEnd: false,
    id: `${messageId}-${stepId}`,
    ...overrides,
  };
}

/** What the workspace knows about the workflow it has open, apart from its content. */
const OPEN_WORKFLOW = { wid: 42, name: "wf" };
const USER_INFO = { uid: 1, name: "user", email: "user@example.com", role: "REGULAR" };

describe("AgentChatComponent", () => {
  let fixture: ComponentFixture<AgentChatComponent>;
  let component: AgentChatComponent;
  let agentService: MockAgentService;
  let reloadWorkflow: ReturnType<typeof vi.fn>;
  let notification: Record<"success" | "error" | "warning" | "info", ReturnType<typeof vi.fn>>;
  let persist: { setWorkflowPersistFlag: ReturnType<typeof vi.fn> };
  let createObjectURL: ReturnType<typeof vi.fn>;
  let revokeObjectURL: ReturnType<typeof vi.fn>;
  // Originals of the globals we overwrite below, captured so afterEach can restore them
  // (direct assignment is not undone by vi.restoreAllMocks, so they would leak across spec files).
  let origCreateObjectURL: typeof URL.createObjectURL;
  let origRevokeObjectURL: typeof URL.revokeObjectURL;

  beforeEach(async () => {
    // jsdom gap: URL.createObjectURL/revokeObjectURL are not implemented; the
    // component calls them from exportReActSteps.
    origCreateObjectURL = URL.createObjectURL;
    origRevokeObjectURL = URL.revokeObjectURL;
    createObjectURL = vi.fn(() => "blob:mock-url");
    revokeObjectURL = vi.fn();
    (URL as any).createObjectURL = createObjectURL;
    (URL as any).revokeObjectURL = revokeObjectURL;

    agentService = new MockAgentService();
    reloadWorkflow = vi.fn();
    notification = { success: vi.fn(), error: vi.fn(), warning: vi.fn(), info: vi.fn() };
    persist = { setWorkflowPersistFlag: vi.fn() };

    await TestBed.configureTestingModule({
      // MarkdownModule.forRoot() backs the <markdown> elements in the chat
      // bubbles and the system-prompt tab (same wiring as AppModule).
      imports: [AgentChatComponent, HttpClientTestingModule, NoopAnimationsModule, MarkdownModule.forRoot()],
      providers: [
        // The declarative <nz-modal> delegates opening to NzModalService.create(),
        // so the real service is required to render the system-info modal.
        NzModalService,
        { provide: AgentService, useValue: agentService },
        { provide: WorkflowActionService, useValue: { reloadWorkflow, getWorkflowMetadata: () => OPEN_WORKFLOW } },
        { provide: NotificationService, useValue: notification },
        { provide: WorkflowPersistService, useValue: persist },
        ...commonTestProviders,
      ],
    }).compileComponents();
  });

  afterEach(() => {
    // Some tests destroy the fixture themselves; guard against a double-destroy.
    try {
      fixture?.destroy();
    } catch {
      // already destroyed
    }
    fixture = undefined as unknown as ComponentFixture<AgentChatComponent>;
    // The system-info modal renders into the CDK overlay attached to document.body.
    // Clear its contents (rather than removing the container) so document-level queries
    // stay test-local without detaching the element CDK's OverlayContainer caches.
    document.querySelectorAll(".cdk-overlay-container").forEach(el => (el.innerHTML = ""));
    // Restore the globals overwritten by direct assignment in beforeEach.
    URL.createObjectURL = origCreateObjectURL;
    URL.revokeObjectURL = origRevokeObjectURL;
    vi.restoreAllMocks();
  });

  function createComponent(agentInfo: AgentInfo = makeAgentInfo(), isActive = false): AgentChatComponent {
    fixture = TestBed.createComponent(AgentChatComponent);
    component = fixture.componentInstance;
    fixture.componentRef.setInput("agentInfo", agentInfo);
    fixture.componentRef.setInput("isActive", isActive);
    fixture.detectChanges();
    return component;
  }

  describe("ngOnInit workflow polling", () => {
    it("ensures workflow polling when the agent delegate carries a workflowId", () => {
      createComponent(
        makeAgentInfo({
          delegate: {
            userInfo: { uid: 1, name: "user", email: "user@example.com", role: "REGULAR" },
            workflowId: 42,
          },
        })
      );
      expect(agentService.ensureWorkflowPolling).toHaveBeenCalledWith(AGENT_ID, 42);
    });

    it("does not start polling when there is no delegate", () => {
      createComponent();
      expect(agentService.ensureWorkflowPolling).not.toHaveBeenCalled();
    });
  });

  describe("auto-persist toggling on state transitions", () => {
    it("disables persistence when generation starts and re-enables when it finishes", () => {
      createComponent();
      // Initial AVAILABLE (paired with the startWith(UNAVAILABLE) seed) must not touch the flag.
      expect(persist.setWorkflowPersistFlag).not.toHaveBeenCalled();

      agentService.stateSubject.next(AgentState.GENERATING);
      expect(persist.setWorkflowPersistFlag).toHaveBeenNthCalledWith(1, false);

      // A repeated GENERATING emission must not re-disable.
      agentService.stateSubject.next(AgentState.GENERATING);
      expect(persist.setWorkflowPersistFlag).toHaveBeenCalledTimes(1);

      agentService.stateSubject.next(AgentState.AVAILABLE);
      expect(persist.setWorkflowPersistFlag).toHaveBeenNthCalledWith(2, true);
      expect(persist.setWorkflowPersistFlag).toHaveBeenCalledTimes(2);
    });

    it("re-enables persistence when STOPPING resolves to AVAILABLE", () => {
      createComponent();
      agentService.stateSubject.next(AgentState.GENERATING);
      agentService.stateSubject.next(AgentState.STOPPING);
      expect(persist.setWorkflowPersistFlag).toHaveBeenCalledTimes(1); // only the disable so far

      agentService.stateSubject.next(AgentState.AVAILABLE);
      expect(persist.setWorkflowPersistFlag).toHaveBeenLastCalledWith(true);
    });

    it("re-enables persistence when a run ends while the connection is down", () => {
      createComponent();
      agentService.stateSubject.next(AgentState.GENERATING);
      // The drop marks the agent UNAVAILABLE, and the snapshot after the reconnect says AVAILABLE.
      agentService.stateSubject.next(AgentState.UNAVAILABLE);
      expect(persist.setWorkflowPersistFlag).toHaveBeenCalledTimes(1);

      agentService.stateSubject.next(AgentState.AVAILABLE);
      expect(persist.setWorkflowPersistFlag).toHaveBeenLastCalledWith(true);
      expect(persist.setWorkflowPersistFlag).toHaveBeenCalledTimes(2);
    });

    it("leaves the flag alone when an idle agent reconnects", () => {
      createComponent();
      agentService.stateSubject.next(AgentState.UNAVAILABLE);
      agentService.stateSubject.next(AgentState.AVAILABLE);
      expect(persist.setWorkflowPersistFlag).not.toHaveBeenCalled();
    });

    it("re-enables persistence on destroy if it was left disabled", () => {
      createComponent();
      agentService.stateSubject.next(AgentState.GENERATING);
      expect(persist.setWorkflowPersistFlag).toHaveBeenCalledWith(false);

      fixture.destroy();
      expect(persist.setWorkflowPersistFlag).toHaveBeenLastCalledWith(true);
      expect(persist.setWorkflowPersistFlag).toHaveBeenCalledTimes(2);
    });

    it("does not touch the flag on destroy when it was never disabled", () => {
      createComponent();
      fixture.destroy();
      expect(persist.setWorkflowPersistFlag).not.toHaveBeenCalled();
    });
  });

  describe("step subscription and hovered-message tracking", () => {
    it("auto-advances the hover highlight to the latest step on new emissions", () => {
      createComponent();
      const steps = [makeStep({ stepId: 0 }), makeStep({ stepId: 1 }), makeStep({ stepId: 2 })];
      agentService.stepsSubject.next(steps);

      expect(component.agentResponses).toEqual(steps);
      expect(component.hoveredMessageIndex).toBe(2);
      expect(agentService.setHoveredMessage).toHaveBeenLastCalledWith(AGENT_ID, steps[2]);
    });

    it("keeps a manually hovered non-latest step across the next emission", () => {
      createComponent();
      const steps = [makeStep({ stepId: 0 }), makeStep({ stepId: 1 }), makeStep({ stepId: 2 })];
      agentService.stepsSubject.next(steps);

      component.setHoveredMessage(0);
      expect(agentService.setHoveredMessage).toHaveBeenLastCalledWith(AGENT_ID, steps[0]);

      agentService.stepsSubject.next([...steps, makeStep({ stepId: 3 })]);
      expect(component.hoveredMessageIndex).toBe(0);
    });

    it("advances a hover that was sitting on the previous latest step", () => {
      createComponent();
      const steps = [makeStep({ stepId: 0 }), makeStep({ stepId: 1 })];
      agentService.stepsSubject.next(steps);
      expect(component.hoveredMessageIndex).toBe(1);

      const more = [...steps, makeStep({ stepId: 2 })];
      agentService.stepsSubject.next(more);
      expect(component.hoveredMessageIndex).toBe(2);
      expect(agentService.setHoveredMessage).toHaveBeenLastCalledWith(AGENT_ID, more[2]);
    });

    it("reverts to the latest step when unhovered (null)", () => {
      createComponent();
      const steps = [makeStep({ stepId: 0 }), makeStep({ stepId: 1 }), makeStep({ stepId: 2 })];
      agentService.stepsSubject.next(steps);
      component.setHoveredMessage(0);

      component.setHoveredMessage(null);
      expect(component.hoveredMessageIndex).toBe(2);
      expect(agentService.setHoveredMessage).toHaveBeenLastCalledWith(AGENT_ID, steps[2]);
    });
  });

  describe("HEAD-path filtering of visible steps", () => {
    it("shows only the root-to-HEAD ancestor chain when a HEAD is set", () => {
      createComponent();
      const a = makeStep({ messageId: "m1", stepId: 0, id: "a" });
      const b = makeStep({ messageId: "m1", stepId: 1, id: "b", parentId: "a" });
      const c = makeStep({ messageId: "m1", stepId: 2, id: "c", parentId: "b" });
      const d = makeStep({ messageId: "m2", stepId: 0, id: "d", parentId: "a" }); // branch off "a"
      agentService.stepsSubject.next([a, b, c, d]);

      // No HEAD yet: everything is visible.
      expect(component.visibleSteps.map(s => s.id)).toEqual(["a", "b", "c", "d"]);

      // HEAD at mid-chain "b": only the a -> b path remains.
      agentService.headIdSubject.next("b");
      expect(component.visibleSteps.map(s => s.id)).toEqual(["a", "b"]);

      // Clearing HEAD restores all steps.
      agentService.headIdSubject.next(null);
      expect(component.visibleSteps.map(s => s.id)).toEqual(["a", "b", "c", "d"]);
    });
  });

  describe("workflow reload while the tab is active", () => {
    const wfA = { wid: 42, name: "wf", content: { operators: [{ operatorID: "op-1" }] } } as unknown as Workflow;

    it("reloads on activation, deduplicates identical content, and stops when deactivated", () => {
      createComponent(makeAgentInfo(), false);

      // Inactive: workflow emissions are ignored.
      agentService.workflowSubject.next(wfA);
      expect(reloadWorkflow).not.toHaveBeenCalled();

      // Activating subscribes and replays the latest workflow.
      fixture.componentRef.setInput("isActive", true);
      fixture.detectChanges();
      expect(reloadWorkflow).toHaveBeenCalledTimes(1);
      expect(reloadWorkflow).toHaveBeenCalledWith(wfA, false, false);

      // A different object with JSON-identical content is suppressed.
      agentService.workflowSubject.next(JSON.parse(JSON.stringify(wfA)) as Workflow);
      expect(reloadWorkflow).toHaveBeenCalledTimes(1);

      // Content change goes through.
      const wfB = { ...wfA, content: { operators: [] } } as unknown as Workflow;
      agentService.workflowSubject.next(wfB);
      expect(reloadWorkflow).toHaveBeenCalledTimes(2);

      // Deactivating stops the subscription; later emissions do not reload.
      fixture.componentRef.setInput("isActive", false);
      fixture.detectChanges();
      agentService.workflowSubject.next({
        ...wfA,
        content: { operators: [{ operatorID: "op-2" }] },
      } as unknown as Workflow);
      expect(reloadWorkflow).toHaveBeenCalledTimes(2);
    });

    it("keeps the open workflow's id and name when the content of an agent bound to it arrives alone", () => {
      // A step can reach the page before the workflow itself has been fetched, and then all there
      // is to put on the stream is the content. Reloading that as it came wiped the workspace's
      // workflow id and name, and the agent's own tab locked as "a different workflow".
      createComponent(makeAgentInfo({ delegate: { userInfo: USER_INFO, workflowId: OPEN_WORKFLOW.wid } }), true);
      const content = { operators: [{ operatorID: "op-9" }] };

      agentService.workflowSubject.next({ content } as unknown as Workflow);

      expect(reloadWorkflow).toHaveBeenCalledWith({ ...OPEN_WORKFLOW, content }, false, false);
    });

    it("reloads the content of an agent bound to no workflow as it came, so it is not saved over the open one", () => {
      createComponent(makeAgentInfo(), true);
      const workflow = { content: { operators: [{ operatorID: "op-9" }] } } as unknown as Workflow;

      agentService.workflowSubject.next(workflow);

      expect(reloadWorkflow).toHaveBeenCalledWith(workflow, false, false);
    });
  });

  describe("sendMessage / onEnterPress", () => {
    it("ignores whitespace-only input", () => {
      createComponent();
      component.currentMessage = "   ";
      component.sendMessage();
      expect(agentService.sendMessage).not.toHaveBeenCalled();
      expect(component.currentMessage).toBe("   ");
    });

    it("does not send while the agent is not AVAILABLE", () => {
      createComponent();
      agentService.stateSubject.next(AgentState.GENERATING);
      component.currentMessage = "hello";
      component.sendMessage();
      expect(agentService.sendMessage).not.toHaveBeenCalled();
      expect(component.currentMessage).toBe("hello");
    });

    it("sends the trimmed text and clears the input", () => {
      createComponent();
      component.currentMessage = "  hello world  ";
      component.sendMessage();
      expect(agentService.sendMessage).toHaveBeenCalledWith(AGENT_ID, "hello world");
      expect(component.currentMessage).toBe("");
    });

    it("Enter sends the message and prevents the default newline", () => {
      createComponent();
      component.currentMessage = "hi";
      const event = new KeyboardEvent("keydown", { key: "Enter" });
      const preventDefault = vi.spyOn(event, "preventDefault");
      component.onEnterPress(event);
      expect(preventDefault).toHaveBeenCalled();
      expect(agentService.sendMessage).toHaveBeenCalledWith(AGENT_ID, "hi");
    });

    it("Shift+Enter inserts a newline instead of sending", () => {
      createComponent();
      component.currentMessage = "hi";
      const event = new KeyboardEvent("keydown", { key: "Enter", shiftKey: true });
      const preventDefault = vi.spyOn(event, "preventDefault");
      component.onEnterPress(event);
      expect(preventDefault).not.toHaveBeenCalled();
      expect(agentService.sendMessage).not.toHaveBeenCalled();
    });
  });

  describe("state display helpers", () => {
    const cases: ReadonlyArray<[AgentState, string, string, string]> = [
      [AgentState.AVAILABLE, "check-circle", "#52c41a", "Agent is ready"],
      [AgentState.GENERATING, "sync", "#1890ff", "Agent is generating response..."],
      [AgentState.STOPPING, "sync", "#1890ff", "Agent is stopping..."],
      [AgentState.UNAVAILABLE, "close-circle", "#ff4d4f", "Agent is unavailable"],
    ];

    cases.forEach(([state, icon, color, tooltip]) => {
      it(`maps ${state} to icon "${icon}", color "${color}" and its tooltip`, () => {
        createComponent();
        agentService.stateSubject.next(state);
        expect(component.getStateIcon()).toBe(icon);
        expect(component.getStateIconColor()).toBe(color);
        expect(component.getStateTooltip()).toBe(tooltip);
      });
    });

    it("reports the per-state boolean flags", () => {
      createComponent();

      agentService.stateSubject.next(AgentState.AVAILABLE);
      expect(component.canSendMessage()).toBe(true);
      expect(component.isAvailable()).toBe(true);
      expect(component.isConnected()).toBe(true);
      expect(component.isGenerating()).toBe(false);
      expect(component.isStopping()).toBe(false);

      agentService.stateSubject.next(AgentState.GENERATING);
      expect(component.canSendMessage()).toBe(false);
      expect(component.isGenerating()).toBe(true);
      expect(component.isConnected()).toBe(true);

      agentService.stateSubject.next(AgentState.STOPPING);
      expect(component.isStopping()).toBe(true);
      expect(component.isConnected()).toBe(true);

      agentService.stateSubject.next(AgentState.UNAVAILABLE);
      expect(component.isConnected()).toBe(false);
      expect(component.canSendMessage()).toBe(false);
    });

    it("falls back to the unknown-status tooltip for an unrecognized state", () => {
      createComponent();
      (component as any).agentState = "Bogus";
      expect(component.getStateTooltip()).toBe("Agent status unknown");
      expect(component.getStateIcon()).toBe("close-circle");
      expect(component.getStateIconColor()).toBe("#ff4d4f");
    });
  });

  describe("showSystemInfo / refreshSystemInfo", () => {
    it("populates prompt and tools, applies default settings, and sorts operator types", () => {
      createComponent();
      const tool = { name: "createOperator", description: "Creates an operator", inputSchema: {}, enabled: true };
      agentService.getSystemInfo.mockReturnValue(of({ systemPrompt: "SYSTEM PROMPT TEXT", tools: [tool] }));
      agentService.getAgentSettings.mockReturnValue(of({}));
      agentService.getAvailableOperatorTypes.mockReturnValue(
        of([
          { type: "PythonUDF", description: "Runs Python code" },
          { type: "CSVScan", description: "Reads a CSV file" },
        ])
      );

      component.showSystemInfo();

      expect(component.isSystemInfoModalVisible).toBe(true);
      expect(component.systemPrompt).toBe("SYSTEM PROMPT TEXT");
      expect(component.availableTools).toEqual([tool]);
      // ?? defaults for a settings payload with no fields set:
      expect(component.settingsMaxCharLimit).toBe(20000);
      expect(component.settingsMaxCellCharLimit).toBe(4000);
      expect(component.settingsToolTimeoutSeconds).toBe(120);
      expect(component.settingsExecutionTimeoutMinutes).toBe(10);
      expect(component.settingsMaxSteps).toBe(10);
      expect(component.settingsAllowedOperatorTypes).toEqual([]);
      // Operator types come back sorted alphabetically:
      expect(component.allAvailableOperatorTypes.map(t => t.type)).toEqual(["CSVScan", "PythonUDF"]);
    });

    it("applies explicit settings values from the server", () => {
      createComponent();
      agentService.getAgentSettings.mockReturnValue(
        of({
          maxOperatorResultCharLimit: 111,
          maxOperatorResultCellCharLimit: 222,
          toolTimeoutSeconds: 33,
          executionTimeoutMinutes: 4,
          maxSteps: 5,
          allowedOperatorTypes: ["CSVScan"],
        })
      );

      component.showSystemInfo();

      expect(component.settingsMaxCharLimit).toBe(111);
      expect(component.settingsMaxCellCharLimit).toBe(222);
      expect(component.settingsToolTimeoutSeconds).toBe(33);
      expect(component.settingsExecutionTimeoutMinutes).toBe(4);
      expect(component.settingsMaxSteps).toBe(5);
      expect(component.settingsAllowedOperatorTypes).toEqual(["CSVScan"]);
    });

    it("closeSystemInfoModal hides the modal", () => {
      createComponent();
      component.showSystemInfo();
      component.closeSystemInfoModal();
      expect(component.isSystemInfoModalVisible).toBe(false);
    });
  });

  describe("settings save methods", () => {
    const saveCases = [
      {
        method: "saveMaxCharLimit",
        prop: "settingsMaxCharLimit",
        key: "maxOperatorResultCharLimit",
        value: 31000,
        toast: "Max character limit saved",
      },
      {
        method: "saveMaxCellCharLimit",
        prop: "settingsMaxCellCharLimit",
        key: "maxOperatorResultCellCharLimit",
        value: 512,
        toast: "Max cell character limit saved",
      },
      {
        method: "saveToolTimeout",
        prop: "settingsToolTimeoutSeconds",
        key: "toolTimeoutSeconds",
        value: 90,
        toast: "Tool timeout saved",
      },
      {
        method: "saveExecutionTimeout",
        prop: "settingsExecutionTimeoutMinutes",
        key: "executionTimeoutMinutes",
        value: 5,
        toast: "Execution timeout saved",
      },
      {
        method: "saveMaxSteps",
        prop: "settingsMaxSteps",
        key: "maxSteps",
        value: 25,
        toast: "Max steps saved",
      },
    ] as const;

    saveCases.forEach(({ method, prop, key, value, toast }) => {
      it(`${method} sends only { ${key} } and toasts "${toast}"`, () => {
        createComponent();
        (component as any)[prop] = value;
        (component as any)[method]();
        expect(agentService.updateAgentSettings).toHaveBeenCalledTimes(1);
        expect(agentService.updateAgentSettings).toHaveBeenCalledWith(AGENT_ID, { [key]: value });
        expect(notification.success).toHaveBeenCalledWith(toast);
      });
    });

    it("stays silent when the settings update errors (service already notified)", () => {
      createComponent();
      agentService.updateAgentSettings.mockReturnValue(throwError(() => new Error("nope")));
      component.saveMaxCharLimit();
      expect(notification.success).not.toHaveBeenCalled();
    });
  });

  describe("operator type selection", () => {
    const csv = { type: "CSVScan", description: "Reads a CSV file" };
    const python = { type: "PythonUDF", description: "Runs Python code" };

    it("toggling on adds without duplicates and saves; toggling off removes", () => {
      createComponent();
      component.allAvailableOperatorTypes = [csv, python];
      component.settingsAllowedOperatorTypes = ["CSVScan"];

      component.toggleOperatorType("PythonUDF", true);
      expect(component.settingsAllowedOperatorTypes).toEqual(["CSVScan", "PythonUDF"]);
      expect(agentService.updateAgentSettings).toHaveBeenLastCalledWith(AGENT_ID, {
        allowedOperatorTypes: ["CSVScan", "PythonUDF"],
      });
      expect(notification.success).toHaveBeenLastCalledWith("2 operators enabled");

      // Enabling an already-enabled type must not duplicate it.
      component.toggleOperatorType("PythonUDF", true);
      expect(component.settingsAllowedOperatorTypes).toEqual(["CSVScan", "PythonUDF"]);

      component.toggleOperatorType("CSVScan", false);
      expect(component.settingsAllowedOperatorTypes).toEqual(["PythonUDF"]);
      expect(component.isOperatorTypeEnabled("PythonUDF")).toBe(true);
      expect(component.isOperatorTypeEnabled("CSVScan")).toBe(false);
    });

    it("enableAllOperatorTypes selects every known type; deselectAllOperatorTypes clears", () => {
      createComponent();
      component.allAvailableOperatorTypes = [csv, python];

      component.enableAllOperatorTypes();
      expect(component.settingsAllowedOperatorTypes).toEqual(["CSVScan", "PythonUDF"]);
      expect(notification.success).toHaveBeenLastCalledWith("2 operators enabled");

      component.deselectAllOperatorTypes();
      expect(component.settingsAllowedOperatorTypes).toEqual([]);
      // An empty allow-list means "all operators enabled".
      expect(notification.success).toHaveBeenLastCalledWith("All operators enabled");
      expect(agentService.updateAgentSettings).toHaveBeenLastCalledWith(AGENT_ID, { allowedOperatorTypes: [] });
    });

    it("filters operator types by type or description, case-insensitively", () => {
      createComponent();
      component.allAvailableOperatorTypes = [csv, python];

      component.operatorTypeSearchQuery = "";
      expect(component.getFilteredOperatorTypes()).toEqual([csv, python]);

      component.operatorTypeSearchQuery = "PYTHON";
      expect(component.getFilteredOperatorTypes()).toEqual([python]);

      component.operatorTypeSearchQuery = "csv file";
      expect(component.getFilteredOperatorTypes()).toEqual([csv]);

      component.operatorTypeSearchQuery = "zzz";
      expect(component.getFilteredOperatorTypes()).toEqual([]);
    });
  });

  describe("exportReActSteps", () => {
    it("warns and skips the fetch when there is nothing to export", () => {
      createComponent();
      // Exercise the template binding too: the export button is the second toolbar button.
      const exportButton = fixture.nativeElement.querySelectorAll(".chat-toolbar button")[1] as HTMLButtonElement;
      exportButton.click();
      expect(notification.warning).toHaveBeenCalledWith("No ReAct steps to export");
      expect(agentService.getReActSteps).not.toHaveBeenCalled();
    });

    it("downloads fetched steps as JSON with operatorAccess flattened to a plain object", async () => {
      createComponent();
      const step = makeStep({
        operatorAccess: new Map([
          [0, { viewedOperatorIds: ["op-1"], addedOperatorIds: [], modifiedOperatorIds: ["op-2"] }],
        ]),
      });
      agentService.stepsSubject.next([step]);
      agentService.getReActSteps.mockReturnValue(of([step]));
      const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});

      component.exportReActSteps();

      expect(agentService.getReActSteps).toHaveBeenCalledWith(AGENT_ID);
      expect(createObjectURL).toHaveBeenCalledTimes(1);
      const blob = createObjectURL.mock.calls[0][0] as Blob;
      // jsdom's Blob has no .text(); read the contents with a FileReader instead.
      const text = await new Promise<string>((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(String(reader.result));
        reader.onerror = () => reject(reader.error);
        reader.readAsText(blob);
      });
      const exported = JSON.parse(text);
      expect(exported.agentId).toBe(AGENT_ID);
      expect(exported.agentName).toBe("Test Agent");
      expect(exported.modelType).toBe("gpt-test");
      expect(exported.stepCount).toBe(1);
      expect(exported.steps[0].operatorAccess).toEqual({
        "0": { viewedOperatorIds: ["op-1"], addedOperatorIds: [], modifiedOperatorIds: ["op-2"] },
      });
      expect(clickSpy).toHaveBeenCalledTimes(1);
      expect(revokeObjectURL).toHaveBeenCalledWith("blob:mock-url");
      expect(notification.success).toHaveBeenCalledWith("Exported 1 ReAct steps");
    });

    it("shows an error toast when the fetch fails", () => {
      createComponent();
      agentService.stepsSubject.next([makeStep()]);
      agentService.getReActSteps.mockReturnValue(throwError(() => new Error("boom")));
      vi.spyOn(console, "error").mockImplementation(() => {});

      component.exportReActSteps();

      expect(notification.error).toHaveBeenCalledWith("Failed to export ReAct steps");
      expect(createObjectURL).not.toHaveBeenCalled();
    });
  });

  describe("template rendering", () => {
    it("renders user and agent message bubbles with roles, content and tool summary", async () => {
      createComponent();
      const userStep = makeStep({ messageId: "m1", stepId: 0, role: "user", content: "hello agent" });
      const agentStep = makeStep({
        messageId: "m1",
        stepId: 1,
        role: "agent",
        content: "hi human",
        isBegin: true,
        toolCalls: [{ toolName: "addOperator" }],
        usage: { totalTokens: 10 },
      });
      agentService.stepsSubject.next([userStep, agentStep]);
      fixture.detectChanges();
      // <markdown> writes its parsed HTML into the element only after awaiting an
      // async parse(), so flush a macrotask before asserting on the rendered text.
      // (fixture.whenStable() never settles here — the markdown pipeline keeps the
      // zone perpetually unstable.)
      await new Promise(resolve => setTimeout(resolve, 0));
      fixture.detectChanges();

      const messages = fixture.nativeElement.querySelectorAll(".messages-container .message");
      expect(messages.length).toBe(2);
      expect(messages[0].classList.contains("user-message")).toBe(true);
      expect(messages[0].textContent).toContain("You");
      expect(messages[0].textContent).toContain("hello agent");
      expect(messages[1].classList.contains("ai-message")).toBe(true);
      expect(messages[1].textContent).toContain("Test Agent");
      expect(messages[1].textContent).toContain("hi human");
      expect(messages[1].textContent).toContain("Execute 1 tool");
      // The latest step is auto-hovered, so its details button is visible.
      expect(messages[1].querySelector("button")).toBeTruthy();
    });

    describe("links in a message", () => {
      // <markdown> fills its element after an awaited parse(), so a macrotask has to pass
      // before the rendered links exist.
      const flushMarkdown = async (): Promise<void> => {
        fixture.detectChanges();
        await new Promise(resolve => setTimeout(resolve, 0));
        fixture.detectChanges();
      };

      const renderMessage = async (content: string, role: "user" | "agent" = "agent"): Promise<void> => {
        createComponent();
        agentService.stepsSubject.next([makeStep({ messageId: "m1", stepId: 1, role, content, isBegin: true })]);
        await flushMarkdown();
      };

      const links = (): HTMLAnchorElement[] =>
        Array.from(fixture.nativeElement.querySelectorAll(".messages-container a") as NodeListOf<HTMLAnchorElement>);

      const linkNamed = (text: string): HTMLAnchorElement => {
        const found = links().find(a => a.textContent === text);
        expect(found, `expected a rendered link with the text "${text}"`).toBeTruthy();
        return found!;
      };

      const opensInNewTab = (a: HTMLAnchorElement): boolean =>
        a.getAttribute("target") === "_blank" && a.getAttribute("rel") === "noopener noreferrer";

      const untouched = (a: HTMLAnchorElement): boolean => !a.hasAttribute("target") && !a.hasAttribute("rel");

      it("opens a web link in a new tab without handing it the opener", async () => {
        await renderMessage(
          "See the [Limit docs](https://texera.apache.org/docs/latest/reference/operators/data-cleaning/limit/) and [plain http](http://example.com/a?b=1#c)."
        );

        const docs = linkNamed("Limit docs");
        expect(docs.getAttribute("href")).toBe(
          "https://texera.apache.org/docs/latest/reference/operators/data-cleaning/limit/"
        );
        expect(opensInNewTab(docs)).toBe(true);
        expect(opensInNewTab(linkNamed("plain http"))).toBe(true);
      });

      it("opens a protocol-relative link and a bare URL in the text in a new tab", async () => {
        await renderMessage("Try [cdn](//cdn.example.com/lib.js) or https://texera.apache.org/docs/latest/ directly.");

        expect(opensInNewTab(linkNamed("cdn"))).toBe(true);
        expect(opensInNewTab(linkNamed("https://texera.apache.org/docs/latest/"))).toBe(true);
      });

      // A rendered link is not a router link and the app has <base href="/">, so each of these
      // would load another page of the app in the editor's tab.
      it("opens an anchor link in a new tab, since it resolves to the app root", async () => {
        await renderMessage("Jump to [the summary](#summary).");

        const anchor = linkNamed("the summary");
        expect(anchor.getAttribute("href")).toBe("#summary");
        expect(opensInNewTab(anchor)).toBe(true);
      });

      it("opens a link without a protocol and an absolute path in a new tab", async () => {
        await renderMessage("Open [the docs](texera.apache.org/docs) or [your datasets](/dashboard/user/dataset).");

        expect(opensInNewTab(linkNamed("the docs"))).toBe(true);
        expect(opensInNewTab(linkNamed("your datasets"))).toBe(true);
      });

      it("opens a full link to this app, and to this host on another port, in a new tab", async () => {
        await renderMessage(
          `Back to [this workflow](${window.location.origin}/user/workflow/9) or [the server](http://${window.location.hostname}:8080).`
        );

        expect(opensInNewTab(linkNamed("this workflow"))).toBe(true);
        expect(opensInNewTab(linkNamed("the server"))).toBe(true);
      });

      it("opens a link with an empty address in a new tab, since it resolves to the app root", async () => {
        await renderMessage("An [empty]() link.");

        const empty = linkNamed("empty");
        expect(empty.getAttribute("href")).toBe("");
        expect(opensInNewTab(empty)).toBe(true);
      });

      it("leaves a link whose address cannot be parsed as it is", async () => {
        await renderMessage("A [broken](http://) link.");

        expect(untouched(linkNamed("broken"))).toBe(true);
      });

      it("replaces the target and rel a link already carries", async () => {
        await renderMessage('Raw <a href="https://example.org/" target="_self" rel="opener">html link</a>.');

        const raw = linkNamed("html link");
        expect(raw.getAttribute("target")).toBe("_blank");
        expect(raw.getAttribute("rel")).toBe("noopener noreferrer");
      });

      it("leaves a link that is not http as it is", async () => {
        await renderMessage("Write to [the list](mailto:dev@texera.apache.org).");

        const mail = linkNamed("the list");
        expect(mail.getAttribute("href")).toBe("mailto:dev@texera.apache.org");
        expect(untouched(mail)).toBe(true);
      });

      it("leaves a javascript link as it is", async () => {
        // Angular warns when it defuses the address.
        vi.spyOn(console, "warn").mockImplementation(() => {});
        await renderMessage("Do not [run this](javascript:void(0)).");

        const script = linkNamed("run this");
        expect(script.getAttribute("href")).toBe("unsafe:javascript:void(0)");
        expect(untouched(script)).toBe(true);
      });

      it("renders a message without links unchanged", async () => {
        await renderMessage("No links here, only **bold** text.");

        expect(links()).toEqual([]);
        expect(fixture.nativeElement.querySelector(".messages-container strong")?.textContent).toBe("bold");
      });

      it("handles each link of a message on its own", async () => {
        await renderMessage(
          "[out](https://example.org/) then [mail](mailto:dev@texera.apache.org) then [out again](https://example.net/x)"
        );

        expect(links().map(a => [a.textContent, opensInNewTab(a)])).toEqual([
          ["out", true],
          ["mail", false],
          ["out again", true],
        ]);
      });

      it("applies to a link the user typed as well", async () => {
        await renderMessage("what is https://texera.apache.org/docs/latest/ about?", "user");

        expect(opensInNewTab(linkNamed("https://texera.apache.org/docs/latest/"))).toBe(true);
      });

      it("handles the links again when a message is rendered again with new text", async () => {
        await renderMessage("Looking it up.");
        expect(links()).toEqual([]);

        // The same step arrives again with more text.
        agentService.stepsSubject.next([
          makeStep({
            messageId: "m1",
            stepId: 1,
            role: "agent",
            content: "Looking it up. Found the [guide](https://texera.apache.org/docs/latest/tutorials/).",
            isBegin: true,
          }),
        ]);
        await flushMarkdown();
        expect(opensInNewTab(linkNamed("guide"))).toBe(true);

        // A later render turns the link into a mail link: the new-tab marks must not stick.
        agentService.stepsSubject.next([
          makeStep({
            messageId: "m1",
            stepId: 1,
            role: "agent",
            content: "Ask [guide](mailto:dev@texera.apache.org).",
            isBegin: true,
          }),
        ]);
        await flushMarkdown();
        expect(untouched(linkNamed("guide"))).toBe(true);
      });

      it("handles the links of every message in the conversation", async () => {
        createComponent();
        agentService.stepsSubject.next([
          makeStep({ messageId: "m1", stepId: 0, role: "user", content: "where are the docs?" }),
          makeStep({
            messageId: "m1",
            stepId: 1,
            role: "agent",
            content: "[first](https://a.example/)",
            isBegin: true,
          }),
          makeStep({ messageId: "m1", stepId: 2, role: "agent", content: "[second](https://b.example/)", isEnd: true }),
        ]);
        await flushMarkdown();

        expect(opensInNewTab(linkNamed("first"))).toBe(true);
        expect(opensInNewTab(linkNamed("second"))).toBe(true);
      });
    });

    it("pluralises the tool-call summary and opens the details modal from the hover button", () => {
      createComponent();
      // A pure tool-call step carries no text, so nothing here waits on <markdown>.
      const step = makeStep({
        content: "",
        isBegin: true,
        toolCalls: [{ toolName: "addOperator" }, { toolName: "runWorkflow" }],
      });
      agentService.stepsSubject.next([step]);
      fixture.detectChanges();

      const message = fixture.nativeElement.querySelector(".messages-container .message") as HTMLElement;
      expect(message.textContent).toContain("Execute 2 tools");

      // The newest step is auto-hovered, so its details button is the one rendered.
      (message.querySelector("button") as HTMLButtonElement).click();
      fixture.detectChanges();

      expect(component.selectedResponse).toBe(step);
      expect(component.isDetailsModalVisible).toBe(true);
    });

    it("closing the step-detail modal clears the flag through its two-way binding", () => {
      createComponent();
      component.showResponseDetails(makeStep());
      fixture.detectChanges();
      expect(component.isDetailsModalVisible).toBe(true);

      // The child owns the close control; its visibleChange output is what drives
      // the parent's [(visible)] binding back to false.
      const detailModal = fixture.debugElement.query(By.directive(ReActStepDetailModalComponent));
      expect(detailModal, "expected the step-detail modal to be in the template").toBeTruthy();

      detailModal.componentInstance.closeModal();
      fixture.detectChanges();

      expect(component.isDetailsModalVisible).toBe(false);
    });

    it("mirrors typed text into currentMessage through the textarea's ngModel binding", () => {
      createComponent();
      const textarea = fixture.nativeElement.querySelector("textarea") as HTMLTextAreaElement;
      const sendButton = fixture.nativeElement.querySelector(".input-area button") as HTMLButtonElement;
      expect(sendButton.disabled).toBe(true);

      textarea.value = "summarise the results";
      textarea.dispatchEvent(new Event("input"));
      fixture.detectChanges();

      expect(component.currentMessage).toBe("summarise the results");
      expect(sendButton.disabled).toBe(false);

      sendButton.click();
      expect(agentService.sendMessage).toHaveBeenCalledWith(AGENT_ID, "summarise the results");
      expect(component.currentMessage).toBe("");
    });

    it("shows the thinking spinner and stop button while generating", async () => {
      createComponent();
      agentService.stateSubject.next(AgentState.GENERATING);
      fixture.detectChanges();
      // The textarea's [disabled] binding rides on ngModel, whose disabled state is
      // pushed to the control value accessor on a microtask; flush it before asserting.
      await new Promise(resolve => setTimeout(resolve, 0));
      fixture.detectChanges();

      const loading = fixture.nativeElement.querySelector(".loading-message");
      expect(loading).toBeTruthy();
      expect(loading.textContent).toContain("Thinking...");
      expect(fixture.nativeElement.querySelector("textarea").disabled).toBe(true);

      const inputButtons = fixture.nativeElement.querySelectorAll(".input-area button");
      expect(inputButtons.length).toBe(2); // send + stop
      (inputButtons[1] as HTMLButtonElement).click();
      expect(agentService.stopGeneration).toHaveBeenCalledWith(AGENT_ID);
    });

    it("shows the stopping indicator while the agent stops", () => {
      createComponent();
      agentService.stateSubject.next(AgentState.STOPPING);
      fixture.detectChanges();
      expect(fixture.nativeElement.querySelector(".loading-message").textContent).toContain("Stopping...");
    });

    it("shows the connecting banner and hides the clear button when unavailable", () => {
      createComponent();
      agentService.connectionSubject.next(AgentConnectionState.CONNECTING);
      agentService.stateSubject.next(AgentState.UNAVAILABLE);
      fixture.detectChanges();

      const warning = fixture.nativeElement.querySelector(".connection-warning");
      expect(warning).toBeTruthy();
      expect(warning.textContent).toContain("Connecting to the agent...");
      expect(warning.querySelector(".reconnect-button")).toBeNull();
      // Clear button (*ngIf isAvailable) is gone: only info + export remain.
      expect(fixture.nativeElement.querySelectorAll(".chat-toolbar button").length).toBe(2);

      agentService.stateSubject.next(AgentState.AVAILABLE);
      fixture.detectChanges();
      expect(fixture.nativeElement.querySelector(".connection-warning")).toBeNull();
      expect(fixture.nativeElement.querySelectorAll(".chat-toolbar button").length).toBe(3);
    });

    it("says the connection is lost and reconnects from the banner's button", () => {
      createComponent();
      agentService.stateSubject.next(AgentState.UNAVAILABLE);
      agentService.connectionSubject.next(AgentConnectionState.LOST);
      fixture.detectChanges();

      const warning = fixture.nativeElement.querySelector(".connection-warning");
      expect(warning.textContent).toContain("Could not reconnect to the agent service.");
      warning.querySelector(".reconnect-button").click();

      expect(agentService.reconnectAgent).toHaveBeenCalledWith(AGENT_ID);
    });

    it("disables the send button until there is input and the agent is available", () => {
      createComponent();
      const sendButton = fixture.nativeElement.querySelector(".input-area button") as HTMLButtonElement;
      expect(sendButton.disabled).toBe(true); // empty input

      component.currentMessage = "run it";
      fixture.detectChanges();
      expect(sendButton.disabled).toBe(false);
      sendButton.click();
      expect(agentService.sendMessage).toHaveBeenCalledWith(AGENT_ID, "run it");

      component.currentMessage = "again";
      agentService.stateSubject.next(AgentState.GENERATING);
      fixture.detectChanges();
      expect(sendButton.disabled).toBe(true);
    });

    it("clear button delegates to the service", () => {
      createComponent();
      const clearButton = fixture.nativeElement.querySelectorAll(".chat-toolbar button")[2] as HTMLButtonElement;
      clearButton.click();
      expect(agentService.clearMessages).toHaveBeenCalledWith(AGENT_ID);
    });

    describe("system-info modal", () => {
      // The modal body renders inside the CDK overlay, which is attached to
      // ApplicationRef rather than to this fixture — tick() re-renders it.
      const flushOverlay = (): void => {
        fixture.detectChanges();
        TestBed.inject(ApplicationRef).tick();
      };

      // Lets the <markdown> component's awaited parse() result land in the DOM
      // without depending on full zone stability while the overlay is open.
      const flushAsyncRendering = (): Promise<void> => new Promise(resolve => setTimeout(resolve, 0));

      const clickTab = (label: string): void => {
        // Prefer the innermost [role="tab"] node: HTMLElement.click() bubbles,
        // so this reaches the tab's click listener wherever nz-tabs attached it.
        let candidates = Array.from(document.querySelectorAll<HTMLElement>("[role='tab']"));
        if (candidates.length === 0) {
          candidates = Array.from(document.querySelectorAll<HTMLElement>(".ant-tabs-tab"));
        }
        const tab = candidates.find(el => (el.textContent ?? "").includes(label));
        expect(tab, `expected a tab header containing "${label}"`).toBeTruthy();
        tab!.click();
        flushOverlay();
      };

      const buttonWithText = (label: string): HTMLButtonElement => {
        const button = Array.from(document.querySelectorAll<HTMLButtonElement>("button")).find(
          candidate => (candidate.textContent ?? "").trim() === label
        );
        expect(button, `expected a button labelled "${label}"`).toBeTruthy();
        return button!;
      };

      beforeEach(() => {
        createComponent();
        agentService.getSystemInfo.mockReturnValue(
          of({
            systemPrompt: "SYSTEM PROMPT TEXT",
            tools: [{ name: "createOperator", description: "Creates an operator", inputSchema: {}, enabled: true }],
          })
        );
        agentService.getAvailableOperatorTypes.mockReturnValue(
          of([
            { type: "PythonUDF", description: "Runs Python code" },
            { type: "CSVScan", description: "Reads a CSV file" },
          ])
        );
      });

      it("opens from the toolbar info button and renders all four tab headers", async () => {
        const infoButton = fixture.nativeElement.querySelector(".chat-toolbar button") as HTMLButtonElement;
        infoButton.click();
        fixture.detectChanges();
        await flushAsyncRendering();
        flushOverlay();

        const bodyText = document.body.textContent ?? "";
        expect(bodyText).toContain("Agent System Information");
        expect(bodyText).toContain("System Prompt");
        expect(bodyText).toContain("Tools (1)");
        expect(bodyText).toContain("Parameters");
        expect(bodyText).toContain("Operators");
        // The first tab is active by default and shows the fetched prompt.
        expect(bodyText).toContain("SYSTEM PROMPT TEXT");
      });

      it("renders the tools list, parameter inputs, and sorted operator toggles per tab", async () => {
        component.showSystemInfo();
        fixture.detectChanges();
        await flushAsyncRendering();
        flushOverlay();

        clickTab("Tools (1)");
        expect(document.body.textContent).toContain("createOperator");
        expect(document.body.textContent).toContain("Creates an operator");

        clickTab("Parameters");
        expect(document.querySelectorAll("nz-input-number").length).toBe(5);
        const paramsText = document.body.textContent ?? "";
        expect(paramsText).toContain("Max Operator Result Character Limit");
        expect(paramsText).toContain("Max Cell Character Limit");
        expect(paramsText).toContain("Tool Execution Timeout (seconds)");
        expect(paramsText).toContain("Workflow Execution Timeout (minutes)");
        expect(paramsText).toContain("Max Steps per Message");

        clickTab("Operators");
        expect(document.querySelectorAll("nz-switch").length).toBe(2);
        const operatorsText = document.body.textContent ?? "";
        // Sorted alphabetically: CSVScan renders before PythonUDF.
        expect(operatorsText.indexOf("CSVScan")).toBeGreaterThan(-1);
        expect(operatorsText.indexOf("CSVScan")).toBeLessThan(operatorsText.indexOf("PythonUDF"));

        // A query with no matches renders the empty-state hint instead of rows.
        component.operatorTypeSearchQuery = "nomatch-xyz";
        flushOverlay();
        expect(document.querySelectorAll("nz-switch").length).toBe(0);
        expect(document.body.textContent).toContain('No operators match "nomatch-xyz"');
      });

      it("edits and saves every parameter from the Parameters tab", async () => {
        component.showSystemInfo();
        fixture.detectChanges();
        await flushAsyncRendering();
        flushOverlay();
        clickTab("Parameters");

        const items = Array.from(document.querySelectorAll<HTMLElement>(".settings-param-item"));
        expect(items.length).toBe(5);

        // Each row is typed into and then saved, so both the [(ngModel)] write-back and
        // the row's own save handler run. Every value stays inside its nz-input-number
        // range, so nothing is clamped on the way in.
        const edits = [
          { typed: "35000", payload: { maxOperatorResultCharLimit: 35000 }, toast: "Max character limit saved" },
          { typed: "5000", payload: { maxOperatorResultCellCharLimit: 5000 }, toast: "Max cell character limit saved" },
          { typed: "300", payload: { toolTimeoutSeconds: 300 }, toast: "Tool timeout saved" },
          { typed: "25", payload: { executionTimeoutMinutes: 25 }, toast: "Execution timeout saved" },
          { typed: "7", payload: { maxSteps: 7 }, toast: "Max steps saved" },
        ];

        edits.forEach(({ typed, payload, toast }, index) => {
          const input = items[index].querySelector("input") as HTMLInputElement;
          input.value = typed;
          input.dispatchEvent(new Event("input"));
          flushOverlay();

          (items[index].querySelector(".settings-param-input > button") as HTMLButtonElement).click();

          expect(agentService.updateAgentSettings).toHaveBeenCalledWith(AGENT_ID, payload);
          expect(notification.success).toHaveBeenCalledWith(toast);
        });

        expect(component.settingsMaxCharLimit).toBe(35000);
        expect(component.settingsMaxCellCharLimit).toBe(5000);
        expect(component.settingsToolTimeoutSeconds).toBe(300);
        expect(component.settingsExecutionTimeoutMinutes).toBe(25);
        expect(component.settingsMaxSteps).toBe(7);
      });

      it("toggles, bulk-selects and searches operator types from the Operators tab", async () => {
        component.showSystemInfo();
        fixture.detectChanges();
        await flushAsyncRendering();
        flushOverlay();
        clickTab("Operators");

        // Nothing is allowed yet, so every switch starts off and the first click turns
        // its row on. Doing this before the bulk buttons keeps the assertion independent
        // of when ngModel pushes the new checked state back into nz-switch.
        const switches = Array.from(document.querySelectorAll<HTMLElement>("nz-switch"));
        expect(switches.length).toBe(2);
        switches[0].click(); // rows are sorted, so this is CSVScan
        flushOverlay();
        expect(component.settingsAllowedOperatorTypes).toEqual(["CSVScan"]);
        expect(agentService.updateAgentSettings).toHaveBeenCalledWith(AGENT_ID, { allowedOperatorTypes: ["CSVScan"] });
        expect(notification.success).toHaveBeenCalledWith("1 operators enabled");

        await flushAsyncRendering();
        flushOverlay();

        buttonWithText("Select All").click();
        flushOverlay();
        expect(component.settingsAllowedOperatorTypes).toEqual(["CSVScan", "PythonUDF"]);
        expect(notification.success).toHaveBeenCalledWith("2 operators enabled");

        buttonWithText("Deselect All").click();
        flushOverlay();
        expect(component.settingsAllowedOperatorTypes).toEqual([]);
        expect(agentService.updateAgentSettings).toHaveBeenCalledWith(AGENT_ID, { allowedOperatorTypes: [] });
        expect(notification.success).toHaveBeenCalledWith("All operators enabled");

        const search = document.querySelector("input[placeholder='Search operators...']") as HTMLInputElement;
        search.value = "python";
        search.dispatchEvent(new Event("input"));
        flushOverlay();

        expect(component.operatorTypeSearchQuery).toBe("python");
        expect(document.querySelectorAll("nz-switch").length).toBe(1);
        expect(document.body.textContent).toContain("PythonUDF");
      });

      // nz-modal emits nzVisibleChange when it closes on its own (NzModalService.closeAll,
      // for instance) rather than through the toolbar, and [(nzVisible)] has to carry
      // that back into the component.
      it("clears the modal flag when nz-modal reports that it closed", () => {
        component.showSystemInfo();
        flushOverlay();
        expect(component.isSystemInfoModalVisible).toBe(true);

        // The step-detail child renders an <nz-modal> of its own, so pick this one by title.
        const systemInfoModal = fixture.debugElement
          .queryAll(By.directive(NzModalComponent))
          .find(modal => modal.componentInstance.nzTitle === "Agent System Information");
        expect(systemInfoModal, "expected the system-info nz-modal to be in the template").toBeTruthy();

        systemInfoModal!.triggerEventHandler("nzVisibleChange", false);
        fixture.detectChanges();

        expect(component.isSystemInfoModalVisible).toBe(false);
      });
    });
  });
});
