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

import { CdkScrollable, ScrollDispatcher } from "@angular/cdk/scrolling";
import { ANIMATION_MODULE_TYPE, Component, EventEmitter, Input, Output } from "@angular/core";
import { ComponentFixture, TestBed } from "@angular/core/testing";
import { HttpClientTestingModule } from "@angular/common/http/testing";
import { NoopAnimationsModule } from "@angular/platform-browser/animations";
import { By } from "@angular/platform-browser";
import { CdkDrag, CdkDragHandle } from "@angular/cdk/drag-drop";
import { NzResizableDirective } from "ng-zorro-antd/resizable";
import { NzModalService } from "ng-zorro-antd/modal";
import { MarkdownModule } from "ngx-markdown";
import { Observable, Subject, of, throwError } from "rxjs";
import { AgentPanelComponent } from "./agent-panel.component";
import { AgentRegistrationComponent } from "./agent-registration/agent-registration.component";
import { AgentChatComponent } from "./agent-chat/agent-chat.component";
import { AgentInfo, AgentService, ModelType } from "../../../service/agent/agent.service";
import { AgentConnectionState, AgentState, ReActStep } from "../../../service/agent/agent-types";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { NotificationService } from "../../../../common/service/notification/notification.service";
import { WorkflowPersistService } from "../../../../common/service/workflow-persist/workflow-persist.service";
import { ComputingUnitStatusService } from "../../../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { ComputingUnitState } from "../../../../common/type/computing-unit-connection.interface";
import { Workflow } from "../../../../common/type/workflow";
import { commonTestProviders } from "../../../../common/testing/test-utils";

const CURRENT_WID = 42;
const USER_INFO = { uid: 1, name: "user", email: "user@example.com", role: "REGULAR" };

/**
 * Subject-backed double of AgentService (panel surface only). The panel loads the
 * agent list in ngOnInit and re-loads it whenever agentChange$ fires, so tests set
 * `agentList` and, for refreshes, push through `agentChangeSubject.next()`.
 */
class MockAgentService {
  public agentChangeSubject = new Subject<void>();
  public agentChange$ = this.agentChangeSubject.asObservable();
  public agentList: AgentInfo[] = [];

  public getAllAgents = vi.fn((): Observable<AgentInfo[]> => of(this.agentList));
  public activateAgent = vi.fn((): boolean => true);
  public deactivateAgent = vi.fn();
  public deleteAgent = vi.fn((): Observable<boolean> => of(true));
}

/**
 * Child components have their own specs (agent-chat, agent-registration); the panel
 * spec shallow-renders them via Recipe F stubs so the panel's template still renders
 * every tab (nzForceRender) without pulling in markdown / computing-unit machinery.
 */
@Component({
  selector: "texera-agent-registration",
  standalone: true,
  template: "",
})
class StubAgentRegistrationComponent {
  @Output() agentCreated = new EventEmitter<string>();
}

@Component({
  selector: "texera-agent-chat",
  standalone: true,
  template: "",
})
class StubAgentChatComponent {
  @Input() agentInfo?: AgentInfo;
  @Input() isActive = false;
}

function makeAgent(id: string, overrides: Partial<AgentInfo> = {}): AgentInfo {
  return {
    id,
    name: `Agent ${id}`,
    modelType: "gpt-test",
    ...overrides,
  };
}

function makeDelegateAgent(id: string, workflowId?: number): AgentInfo {
  return makeAgent(id, { delegate: { userInfo: USER_INFO, workflowId } });
}

describe("AgentPanelComponent", () => {
  let fixture: ComponentFixture<AgentPanelComponent>;
  let component: AgentPanelComponent;
  let agentService: MockAgentService;
  let workflowAction: { getWorkflowMetadata: ReturnType<typeof vi.fn> };
  let notification: Record<"success" | "error" | "warning" | "info", ReturnType<typeof vi.fn>>;
  // Element injected before the fixture so loadPanelSettings' getElementById("agent-container")
  // resolves to a style object the test controls (jsdom does not round-trip `transform`
  // through cssText, so the style is faked via defineProperty).
  let fakeContainer: HTMLDivElement | undefined;

  beforeEach(async () => {
    localStorage.clear();
    agentService = new MockAgentService();
    workflowAction = { getWorkflowMetadata: vi.fn().mockReturnValue({ wid: CURRENT_WID }) };
    notification = { success: vi.fn(), error: vi.fn(), warning: vi.fn(), info: vi.fn() };

    TestBed.overrideComponent(AgentPanelComponent, {
      remove: { imports: [AgentRegistrationComponent, AgentChatComponent] },
      add: { imports: [StubAgentRegistrationComponent, StubAgentChatComponent] },
    });

    await TestBed.configureTestingModule({
      imports: [AgentPanelComponent, HttpClientTestingModule, NoopAnimationsModule],
      providers: [
        { provide: AgentService, useValue: agentService },
        { provide: WorkflowActionService, useValue: workflowAction },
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
    fixture = undefined as unknown as ComponentFixture<AgentPanelComponent>;
    fakeContainer?.remove();
    fakeContainer = undefined;
    // ngOnDestroy persists panel settings; wipe them so specs stay independent.
    localStorage.clear();
    vi.restoreAllMocks();
  });

  function createComponent(agentIdToActivate?: string): AgentPanelComponent {
    fixture = TestBed.createComponent(AgentPanelComponent);
    component = fixture.componentInstance;
    if (agentIdToActivate !== undefined) {
      fixture.componentRef.setInput("agentIdToActivate", agentIdToActivate);
    }
    fixture.detectChanges();
    return component;
  }

  function installFakeContainer(style: { cssText: string }): void {
    fakeContainer = document.createElement("div");
    fakeContainer.id = "agent-container";
    Object.defineProperty(fakeContainer, "style", { value: style, configurable: true });
    // Insert at the front of <body> so getElementById resolves to this element,
    // not the panel's own #agent-container rendered later by the fixture.
    document.body.insertBefore(fakeContainer, document.body.firstChild);
  }

  describe("initialization and agent list wiring", () => {
    // An overlay opened inside (the agent chat's selects) follows this panel's scrolling only once
    // the scroller is registered with the CDK's ScrollDispatcher -- the registration, not the
    // directive's presence, is what the reposition strategy consults.
    it("registers its scrolling container with the CDK", () => {
      createComponent();
      const scroller = fixture.debugElement.query(By.css("#content")).injector.get(CdkScrollable);

      expect(TestBed.inject(ScrollDispatcher).scrollContainers.has(scroller)).toBe(true);
    });

    it("loads the agents once on init and renders one tab per agent plus the registration tab", () => {
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();

      expect(agentService.getAllAgents).toHaveBeenCalledTimes(1);
      expect(component.agents).toEqual(agentService.agentList);

      const text = fixture.nativeElement.textContent as string;
      expect(text).toContain("+ Agent");
      expect(text).toContain("2 agent(s)");
      const names = Array.from((fixture.nativeElement as HTMLElement).querySelectorAll(".agent-tab-name")).map(
        el => el.textContent
      );
      expect(names).toEqual(["Agent a", "Agent b"]);
    });

    it("shows only the registration tab and a zero count when there are no agents", () => {
      createComponent();
      expect(fixture.nativeElement.querySelectorAll(".agent-tab-name").length).toBe(0);
      expect(fixture.nativeElement.textContent).toContain("0 agent(s)");
    });

    it("reloads the agent list when the service signals an agent change", () => {
      const a = makeAgent("a");
      agentService.agentList = [a];
      createComponent();
      expect(component.agents).toEqual([a]);

      const b = makeAgent("b");
      agentService.agentList = [a, b];
      agentService.agentChangeSubject.next();

      expect(agentService.getAllAgents).toHaveBeenCalledTimes(2);
      expect(component.agents).toEqual([a, b]);
      fixture.detectChanges();
      expect(fixture.nativeElement.textContent).toContain("2 agent(s)");
    });

    it("feeds each agent-chat tab its agent and whether it is the active one", () => {
      const a = makeAgent("a");
      const b = makeAgent("b");
      agentService.agentList = [a, b];
      createComponent();

      const chats = () =>
        fixture.debugElement.queryAll(By.directive(StubAgentChatComponent)).map(d => d.componentInstance);
      expect(chats().map(c => c.agentInfo)).toEqual([a, b]);
      expect(chats().map(c => c.isActive)).toEqual([false, false]);

      component.onTabSelectChange(1);
      fixture.detectChanges();
      expect(chats().map(c => c.isActive)).toEqual([true, false]);
    });
  });

  describe("agentIdToActivate input", () => {
    it("opens the panel, activates the agent and selects its tab once agents load", () => {
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent("b");

      expect(component.width).toBe(400); // panel opened from docked state
      expect(component.activeAgentId).toBe("b");
      expect(agentService.activateAgent).toHaveBeenCalledWith("b");
      expect(component.selectedTabIndex).toBe(2); // tab 0 is registration
      expect(component.agentIdToActivate).toBeUndefined(); // consumed
    });

    it("ignores an id that matches no agent and keeps the input for a later retry", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent("ghost");

      expect(component.width).toBe(0);
      expect(component.selectedTabIndex).toBe(0);
      expect(agentService.activateAgent).not.toHaveBeenCalled();
      expect(component.agentIdToActivate).toBe("ghost");
    });

    it("defers activation until the agent list arrives through agentChange$", () => {
      createComponent("b"); // no agents yet: both ngOnChanges and ngOnInit bail out
      expect(agentService.activateAgent).not.toHaveBeenCalled();

      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      agentService.agentChangeSubject.next();

      expect(component.activeAgentId).toBe("b");
      expect(component.selectedTabIndex).toBe(2);
      expect(component.width).toBe(400);
    });

    it("deactivates the previously active agent and keeps an already-open panel width", () => {
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();
      component.onTabSelectChange(1); // activate "a"
      component.width = 640; // panel already open at a custom size

      fixture.componentRef.setInput("agentIdToActivate", "b");
      fixture.detectChanges(); // triggers ngOnChanges

      expect(agentService.deactivateAgent).toHaveBeenCalledWith("a");
      expect(component.activeAgentId).toBe("b");
      expect(component.selectedTabIndex).toBe(2);
      expect(component.width).toBe(640); // not reset to the minimum width
    });

    it("does nothing when the input change clears the id", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent("a");
      agentService.activateAgent.mockClear();

      fixture.componentRef.setInput("agentIdToActivate", undefined);
      fixture.detectChanges();

      expect(agentService.activateAgent).not.toHaveBeenCalled();
    });
  });

  describe("openPanel and docked state", () => {
    it("the docked button opens the panel and the minimize button docks it again", () => {
      createComponent();
      const content = fixture.nativeElement.querySelector("#content") as HTMLElement;
      expect(content.hidden).toBe(true);
      expect(fixture.nativeElement.querySelector("#return-button")).toBeNull();

      const dockedButton = fixture.nativeElement.querySelector("#agent-docked-button") as HTMLButtonElement;
      dockedButton.click();
      fixture.detectChanges();

      expect(component.width).toBe(400);
      expect(content.hidden).toBe(false);
      expect(fixture.nativeElement.querySelector("#agent-docked-button")).toBeNull();

      const minimize = fixture.nativeElement.querySelector("#return-button li") as HTMLElement;
      minimize.click();
      fixture.detectChanges();

      expect(component.width).toBe(0);
      expect(fixture.nativeElement.querySelector("#agent-docked-button")).toBeTruthy();
    });

    it("hides an agent's pane at once while docked, so it cannot stay over the registration tab", () => {
      // These specs run with NoopAnimationsModule; the app does not. With pane animations on,
      // ng-zorro hides an inactive pane only once its fade-out transition has ended, and none
      // ends inside the docked panel's hidden body (nor in jsdom). The pane then stayed,
      // invisible, over the registration tab and took every click.
      TestBed.overrideProvider(ANIMATION_MODULE_TYPE, { useValue: "BrowserAnimations" });
      agentService.agentList = [makeAgent("a")];
      createComponent();
      expect((fixture.nativeElement.querySelector("#content") as HTMLElement).hidden).toBe(true);

      const panes = Array.from(fixture.nativeElement.querySelectorAll(".ant-tabs-tabpane")) as HTMLElement[];
      expect(panes.length).toBe(2);
      expect(panes[0].classList.contains("ant-tabs-tabpane-active")).toBe(true);
      expect(panes[1].classList.contains("ant-tabs-tabpane-hidden")).toBe(true);
    });
  });

  describe("onAgentCreated", () => {
    it("activates the new agent and switches to its tab after refreshing the list", () => {
      const a = makeAgent("a");
      const b = makeAgent("b");
      agentService.agentList = [a];
      createComponent();

      agentService.agentList = [a, b];
      component.onAgentCreated("b");

      expect(agentService.deactivateAgent).not.toHaveBeenCalled(); // nothing was active
      expect(agentService.activateAgent).toHaveBeenCalledWith("b");
      expect(component.activeAgentId).toBe("b");
      expect(component.agents).toEqual([a, b]);
      expect(component.selectedTabIndex).toBe(2);
    });

    it("deactivates the previously active agent before activating the created one", () => {
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();
      component.onTabSelectChange(1); // activate "a"

      component.onAgentCreated("b");

      expect(agentService.deactivateAgent).toHaveBeenCalledWith("a");
      expect(component.activeAgentId).toBe("b");
    });

    it("leaves the tab selection alone when the created agent is missing from the refreshed list", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent();

      component.onAgentCreated("ghost");

      expect(component.activeAgentId).toBe("ghost");
      expect(agentService.activateAgent).toHaveBeenCalledWith("ghost");
      expect(component.selectedTabIndex).toBe(0);
    });

    it("is wired to the registration tab's agentCreated output", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent();

      const registration = fixture.debugElement.query(By.directive(StubAgentRegistrationComponent))
        .componentInstance as StubAgentRegistrationComponent;
      registration.agentCreated.emit("a");

      expect(agentService.activateAgent).toHaveBeenCalledWith("a");
      expect(component.selectedTabIndex).toBe(1);
    });
  });

  describe("onTabSelectChange", () => {
    it("selecting the registration tab deactivates the current agent", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent();

      component.onTabSelectChange(0); // nothing active yet: deactivation is a no-op
      expect(agentService.deactivateAgent).not.toHaveBeenCalled();

      component.onTabSelectChange(1); // activate "a"
      component.onTabSelectChange(0);

      expect(agentService.deactivateAgent).toHaveBeenCalledWith("a");
      expect(component.activeAgentId).toBeNull();
      expect(component.selectedTabIndex).toBe(0);
    });

    it("ignores a tab index beyond the agent list", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent();

      component.onTabSelectChange(5);

      expect(component.selectedTabIndex).toBe(0);
      expect(agentService.activateAgent).not.toHaveBeenCalled();
    });

    it("activates the agent behind the selected tab", () => {
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();

      component.onTabSelectChange(2);

      expect(agentService.activateAgent).toHaveBeenCalledWith("b");
      expect(component.activeAgentId).toBe("b");
      expect(component.selectedTabIndex).toBe(2);
    });

    it("selects the tab of an agent bound to a different workflow without activating it", () => {
      agentService.agentList = [makeAgent("local"), makeDelegateAgent("foreign", 99)];
      createComponent();
      component.onTabSelectChange(1); // "local" active

      component.onTabSelectChange(2);

      // An active agent loads its workflow into the canvas, here over the open one.
      expect(agentService.activateAgent).not.toHaveBeenCalledWith("foreign");
      expect(agentService.deactivateAgent).toHaveBeenCalledWith("local");
      expect(component.activeAgentId).toBeNull();
      expect(component.selectedTabIndex).toBe(2);
    });

    it("allows switching when the agent's workflow matches the current one", () => {
      agentService.agentList = [makeDelegateAgent("bound", CURRENT_WID)];
      createComponent();

      component.onTabSelectChange(1);

      expect(agentService.activateAgent).toHaveBeenCalledWith("bound");
      expect(component.selectedTabIndex).toBe(1);
    });

    it("treats workflowId 0 as unbound and allows the switch", () => {
      agentService.agentList = [makeDelegateAgent("unbound", 0)];
      createComponent();

      component.onTabSelectChange(1);

      expect(agentService.activateAgent).toHaveBeenCalledWith("unbound");
      expect(component.selectedTabIndex).toBe(1);
    });

    it("re-selecting the already-active agent tab is a no-op", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent();

      component.onTabSelectChange(1);
      component.onTabSelectChange(1);

      expect(agentService.activateAgent).toHaveBeenCalledTimes(1);
      expect(agentService.deactivateAgent).not.toHaveBeenCalled();
    });

    it("re-activates without deactivating when the same agent moved to a different tab", () => {
      const a = makeAgent("a");
      const b = makeAgent("b");
      agentService.agentList = [a, b];
      createComponent();
      component.onTabSelectChange(1); // activate "a" on tab 1

      agentService.agentList = [b, a]; // "a" is now behind tab 2
      agentService.agentChangeSubject.next();
      component.onTabSelectChange(2);

      expect(agentService.deactivateAgent).not.toHaveBeenCalled();
      expect(agentService.activateAgent).toHaveBeenCalledTimes(2);
      expect(agentService.activateAgent).toHaveBeenLastCalledWith("a");
      expect(component.selectedTabIndex).toBe(2);
    });
  });

  describe("isOnAnotherWorkflow", () => {
    it("is true only for an agent bound to a workflow other than the open one", () => {
      createComponent();
      expect(component.isOnAnotherWorkflow(makeAgent("plain"))).toBe(false);
      expect(component.isOnAnotherWorkflow(makeDelegateAgent("no-wid", undefined))).toBe(false);
      expect(component.isOnAnotherWorkflow(makeDelegateAgent("zero", 0))).toBe(false);
      expect(component.isOnAnotherWorkflow(makeDelegateAgent("same", CURRENT_WID))).toBe(false);
      expect(component.isOnAnotherWorkflow(makeDelegateAgent("other", 99))).toBe(true);
    });

    it("renders a lock icon and mismatch style only on agents from another workflow", () => {
      agentService.agentList = [makeAgent("local"), makeDelegateAgent("foreign", 99)];
      createComponent();

      expect(fixture.nativeElement.querySelectorAll(".workflow-lock-icon").length).toBe(1);
      const titles = fixture.nativeElement.querySelectorAll(".agent-tab-title");
      expect(titles[0].classList.contains("workflow-mismatch")).toBe(false);
      expect(titles[1].classList.contains("workflow-mismatch")).toBe(true);
    });

    it("gives an agent from another workflow a link to that workflow in place of a chat", () => {
      agentService.agentList = [
        makeAgent("local"),
        makeAgent("named", { delegate: { userInfo: USER_INFO, workflowId: 99, workflowName: "Orders" } }),
        makeDelegateAgent("unnamed", 7),
      ];
      createComponent();

      const chats = fixture.debugElement.queryAll(By.directive(StubAgentChatComponent));
      expect(chats.map(chat => chat.componentInstance.agentInfo.id)).toEqual(["local"]);

      const notices = Array.from(fixture.nativeElement.querySelectorAll(".other-workflow-notice")) as HTMLElement[];
      expect(notices.map(notice => notice.querySelector("p")?.textContent?.trim())).toEqual([
        "This agent is working on a different workflow: Orders.",
        "This agent is working on a different workflow: #7.",
      ]);
      expect(notices.map(notice => notice.querySelector("a")?.getAttribute("href"))).toEqual([
        "/user/workflow/99",
        "/user/workflow/7",
      ]);
    });
  });

  describe("deleteAgent", () => {
    it("stops the event and does nothing when the deletion is not confirmed", () => {
      vi.spyOn(window, "confirm").mockReturnValue(false);
      agentService.agentList = [makeAgent("a")];
      createComponent();

      const event = new Event("click");
      const stopPropagation = vi.spyOn(event, "stopPropagation");
      component.deleteAgent("a", event);

      expect(stopPropagation).toHaveBeenCalled();
      expect(agentService.deleteAgent).not.toHaveBeenCalled();
    });

    it("deactivates and deletes the active agent, returning to the registration tab", () => {
      vi.spyOn(window, "confirm").mockReturnValue(true);
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();
      component.onTabSelectChange(1); // "a" active on its own tab

      component.deleteAgent("a", new Event("click"));

      expect(agentService.deactivateAgent).toHaveBeenCalledWith("a");
      expect(component.activeAgentId).toBeNull();
      expect(agentService.deleteAgent).toHaveBeenCalledWith("a");
      expect(component.selectedTabIndex).toBe(0);
    });

    it("shifts the selected index down when deleting a tab before the current one", () => {
      vi.spyOn(window, "confirm").mockReturnValue(true);
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();
      component.onTabSelectChange(2); // "b" active on tab 2

      component.deleteAgent("a", new Event("click"));

      expect(agentService.deactivateAgent).not.toHaveBeenCalled(); // "b" stays active
      expect(component.activeAgentId).toBe("b");
      expect(component.selectedTabIndex).toBe(1);
    });

    it("keeps the selected index when deleting a tab after the current one", () => {
      vi.spyOn(window, "confirm").mockReturnValue(true);
      agentService.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();
      component.onTabSelectChange(1); // "a" active on tab 1

      component.deleteAgent("b", new Event("click"));

      expect(agentService.deleteAgent).toHaveBeenCalledWith("b");
      expect(component.selectedTabIndex).toBe(1);
    });

    it("logs and leaves the tabs untouched when the backend delete fails", () => {
      vi.spyOn(window, "confirm").mockReturnValue(true);
      const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
      agentService.agentList = [makeAgent("a")];
      agentService.deleteAgent.mockReturnValueOnce(throwError(() => new Error("boom")));
      createComponent();
      component.onTabSelectChange(1);

      component.deleteAgent("a", new Event("click"));

      expect(consoleError).toHaveBeenCalledWith("Failed to delete agent:", expect.any(Error));
      expect(component.selectedTabIndex).toBe(1);
    });

    it("the close button in a tab title asks for confirmation and deletes through the service", () => {
      const confirmSpy = vi.spyOn(window, "confirm").mockReturnValue(true);
      agentService.agentList = [makeAgent("a")];
      createComponent();

      (fixture.nativeElement.querySelector(".agent-tab-close") as HTMLButtonElement).click();

      expect(confirmSpy).toHaveBeenCalledWith("Are you sure you want to delete this agent?");
      expect(agentService.deleteAgent).toHaveBeenCalledWith("a");
    });
  });

  describe("panel geometry", () => {
    it("onResize coalesces updates through requestAnimationFrame", () => {
      createComponent();
      const raf = vi.spyOn(window, "requestAnimationFrame").mockImplementation(cb => {
        cb(0);
        return 123;
      });
      const caf = vi.spyOn(window, "cancelAnimationFrame").mockImplementation(() => {});

      component.onResize({ width: 640, height: 520 });
      expect(caf).toHaveBeenCalledWith(-1); // initial frame id
      expect(raf).toHaveBeenCalledTimes(1);
      expect(component.width).toBe(640);
      expect(component.height).toBe(520);
      expect(component.id).toBe(123);

      component.onResize({ width: 700, height: 560 });
      expect(caf).toHaveBeenLastCalledWith(123); // cancels the previous frame
      expect(component.width).toBe(700);
      expect(component.height).toBe(560);
    });
  });

  describe("panel settings persistence", () => {
    it("restores a saved width only when the panel was left undocked", () => {
      localStorage.setItem("agent-panel-width", "512");
      localStorage.setItem("agent-panel-docked", "false");
      createComponent();
      expect(component.width).toBe(512);
    });

    it("stays docked when the panel was saved docked, regardless of the saved width", () => {
      localStorage.setItem("agent-panel-width", "512");
      localStorage.setItem("agent-panel-docked", "true");
      createComponent();
      expect(component.width).toBe(0);
    });

    it("rejects a saved width below the minimum", () => {
      localStorage.setItem("agent-panel-width", "100");
      localStorage.setItem("agent-panel-docked", "false");
      createComponent();
      expect(component.width).toBe(0);
    });

    it("rejects a non-numeric saved width", () => {
      localStorage.setItem("agent-panel-width", "not-a-number");
      localStorage.setItem("agent-panel-docked", "false");
      createComponent();
      expect(component.width).toBe(0);
    });

    it("restores a saved height at or above the minimum", () => {
      localStorage.setItem("agent-panel-height", "600");
      createComponent();
      expect(component.height).toBe(600);
    });

    it("keeps the default height when the saved height is below the minimum", () => {
      localStorage.setItem("agent-panel-height", "300");
      createComponent();
      expect(component.height).toBe(Math.max(450, window.innerHeight * 0.7));
    });

    it("re-applies the saved container style", () => {
      const style = { cssText: "" };
      installFakeContainer(style);
      localStorage.setItem("agent-panel-style", "transform: translate3d(15px, 15px, 0px);");

      createComponent();

      expect(style.cssText).toBe("transform: translate3d(15px, 15px, 0px);");
    });

    it("persists dimensions, docked flag and container style, and deactivates the agent on destroy", () => {
      agentService.agentList = [makeAgent("a")];
      createComponent();
      component.onTabSelectChange(1); // "a" active
      component.openPanel(); // width 0 -> 400
      const height = component.height;

      fixture.destroy();

      expect(agentService.deactivateAgent).toHaveBeenCalledWith("a");
      expect(localStorage.getItem("agent-panel-width")).toBe("400");
      expect(localStorage.getItem("agent-panel-height")).toBe(String(height));
      expect(localStorage.getItem("agent-panel-docked")).toBe("false");
      // The panel's own #agent-container is still attached during ngOnDestroy.
      expect(localStorage.getItem("agent-panel-style")).not.toBeNull();
    });

    it("saves docked=true for a closed panel and skips the style when no container exists", () => {
      createComponent();
      vi.spyOn(document, "getElementById").mockReturnValue(null);

      fixture.destroy();

      expect(localStorage.getItem("agent-panel-width")).toBe("0");
      expect(localStorage.getItem("agent-panel-docked")).toBe("true");
      expect(localStorage.getItem("agent-panel-style")).toBeNull();
    });
  });

  /**
   * The blocks above stub the children with TestBed.overrideComponent. Any override
   * makes Angular re-JIT the panel from its decorator metadata, and the recompiled
   * template loses the source mapping back to agent-panel.component.html — the
   * bindings still run but none of them are attributed (issue #7458). This block
   * configures its own TestBed with no override, renders the real children, and
   * asserts on the DOM the panel template produces, so the stubbed tests above and
   * their assertions stay as they are.
   */
  describe("rendered template", () => {
    const MODEL: ModelType = { id: "gpt", name: "GPT", description: "desc", icon: "robot" };

    /**
     * Superset of MockAgentService covering the calls the real agent-chat and
     * agent-registration children make while initializing; the panel and both
     * children resolve the same AgentService token.
     */
    class FullMockAgentService extends MockAgentService {
      // agent-chat
      public ensureWorkflowPolling = vi.fn();
      public getAgentState = vi.fn((): Observable<AgentState> => of(AgentState.AVAILABLE));
      public getAgentStateObservable = vi.fn((): Observable<AgentState> => of(AgentState.AVAILABLE));
      public getConnectionStateObservable = vi.fn(
        (): Observable<AgentConnectionState> => of(AgentConnectionState.CONNECTED)
      );
      public getReActStepsObservable = vi.fn((): Observable<ReActStep[]> => of([]));
      public getHeadIdObservable = vi.fn((): Observable<string | null> => of(null));
      public getWorkflowObservable = vi.fn((): Observable<Workflow | null> => of(null));
      public setHoveredMessage = vi.fn();

      // agent-registration
      public fetchModelTypes = vi.fn((): Observable<ModelType[]> => of([MODEL]));
      public createAgent = vi.fn();
      public nextDefaultAgentName = vi.fn(() => "Agent 1");
    }

    let service: FullMockAgentService;

    beforeEach(async () => {
      TestBed.resetTestingModule();
      service = new FullMockAgentService();

      await TestBed.configureTestingModule({
        // MarkdownModule.forRoot() backs the <markdown> elements inside agent-chat and
        // NzModalService backs its declarative <nz-modal> (same wiring as its own spec).
        imports: [AgentPanelComponent, HttpClientTestingModule, NoopAnimationsModule, MarkdownModule.forRoot()],
        providers: [
          NzModalService,
          { provide: AgentService, useValue: service },
          { provide: WorkflowActionService, useValue: { ...workflowAction, reloadWorkflow: vi.fn() } },
          { provide: NotificationService, useValue: notification },
          { provide: WorkflowPersistService, useValue: { setWorkflowPersistFlag: vi.fn() } },
          { provide: ComputingUnitStatusService, useValue: { getStatus: () => of(ComputingUnitState.Running) } },
          ...commonTestProviders,
        ],
      }).compileComponents();
    });

    function container(): HTMLElement {
      return fixture.nativeElement.querySelector("#agent-container") as HTMLElement;
    }

    // A header click does not reach the panel in the same turn: NzTabSetComponent
    // queues the nzSelectedIndexChange emit as a microtask from its own
    // ngAfterContentChecked, so onTabSelectChange can run a turn after
    // detectChanges(). Yielding a macrotask turn drains it — Angular's whenStable()
    // is not an option here, since this fixture never reaches stability.
    const settle = (): Promise<void> => new Promise(resolve => setTimeout(resolve, 0));

    function tabHeaders(): HTMLElement[] {
      return Array.from(fixture.nativeElement.querySelectorAll(".ant-tabs-tab"));
    }

    function chats(): AgentChatComponent[] {
      return fixture.debugElement.queryAll(By.directive(AgentChatComponent)).map(d => d.componentInstance);
    }

    it("reveals the body and sizes it from the bound width and height when opened", () => {
      createComponent();
      const content = fixture.nativeElement.querySelector("#content") as HTMLElement;
      expect(content.hidden).toBe(true);
      expect(container().style.width).toBe("0px");

      (fixture.nativeElement.querySelector("#agent-docked-button") as HTMLButtonElement).click();
      fixture.detectChanges();

      expect(content.hidden).toBe(false);
      expect(container().style.width).toBe("400px");
      expect(container().style.height).toBe(`${component.height}px`);
      expect((fixture.nativeElement.querySelector("#title") as HTMLElement).textContent?.trim()).toBe("AI Agents");

      (fixture.nativeElement.querySelector("#return-button li") as HTMLElement).click();
      fixture.detectChanges();

      expect(content.hidden).toBe(true);
      expect(container().style.width).toBe("0px");
    });

    it("bounds the resizable box by the configured minimum and a fraction of the window", () => {
      createComponent();
      const resizable = fixture.debugElement
        .query(By.directive(NzResizableDirective))
        .injector.get(NzResizableDirective);

      expect(resizable.nzMinWidth).toBe(400);
      expect(resizable.nzMinHeight).toBe(450);
      expect(resizable.nzMaxWidth).toBe(window.innerWidth * 0.9);
      expect(resizable.nzMaxHeight).toBe(window.innerHeight * 0.85);
    });

    it("applies a resize reported by the resizable directive to the rendered box", () => {
      createComponent();
      vi.spyOn(window, "requestAnimationFrame").mockImplementation(cb => {
        cb(0);
        return 1;
      });
      const resizable = fixture.debugElement
        .query(By.directive(NzResizableDirective))
        .injector.get(NzResizableDirective);

      resizable.nzResize.emit({ width: 640, height: 520 });
      fixture.detectChanges();

      expect(container().style.width).toBe("640px");
      expect(container().style.height).toBe("520px");
    });

    it("drags from the title bar within the workspace", () => {
      createComponent();
      component.dragPosition = { x: 11, y: 22 };
      fixture.detectChanges();
      const dragDebug = fixture.debugElement.query(By.directive(CdkDrag));
      const drag = dragDebug.injector.get(CdkDrag);

      expect(dragDebug.nativeElement).toBe(container());
      expect(drag.boundaryElement).toBe("texera-workspace");
      expect(drag.freeDragPosition).toEqual({ x: 11, y: 22 });
      // The whole box is draggable but only the <h4> title is a handle.
      expect(fixture.debugElement.query(By.directive(CdkDragHandle)).nativeElement.id).toBe("title");
    });

    it("force-renders every tab body: the registration form and one chat per agent", () => {
      service.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();

      // The agent tabs are unselected here, so their bodies exist only because they are
      // force-rendered.
      const rendered = fixture.nativeElement.querySelectorAll("texera-agent-chat .agent-chat-container");
      expect(rendered.length).toBe(2);
      expect(chats().map(c => c.agentInfo?.id)).toEqual(["a", "b"]);

      // The registration form needs the mirror case: while tab 0 is selected it renders whether or
      // not it is force-rendered, so asserting it there pins nothing. Move off it first.
      component.selectedTabIndex = 1;
      fixture.detectChanges();
      expect(fixture.nativeElement.querySelectorAll("texera-agent-registration .model-card").length).toBe(1);
    });

    it("clicking an agent's tab header activates that agent and marks only its chat active", async () => {
      service.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();
      expect(chats().map(c => c.isActive)).toEqual([false, false]);

      // Header 0 is the registration tab, so agent "b" sits behind header 2.
      (tabHeaders()[2].querySelector(".ant-tabs-tab-btn") as HTMLElement).click();
      fixture.detectChanges();
      await settle();
      fixture.detectChanges();

      expect(service.activateAgent).toHaveBeenCalledWith("b");
      expect(chats().map(c => c.isActive)).toEqual([false, true]);
    });

    it("clicking the tab of an agent bound to another workflow shows the link to it, not a chat", async () => {
      service.agentList = [makeAgent("local"), makeDelegateAgent("foreign", 99)];
      createComponent();

      (tabHeaders()[2].querySelector(".ant-tabs-tab-btn") as HTMLElement).click();
      fixture.detectChanges();
      await settle();
      fixture.detectChanges();

      expect(component.selectedTabIndex).toBe(2);
      const selectedPane = fixture.nativeElement.querySelector(".ant-tabs-tabpane-active") as HTMLElement;
      expect(selectedPane.querySelector("a")?.getAttribute("href")).toBe("/user/workflow/99");
      expect(selectedPane.querySelector("texera-agent-chat")).toBeNull();
      // The agent stays inactive, and the only chat is that of the agent on this workflow.
      expect(service.activateAgent).not.toHaveBeenCalled();
      expect(chats().map(c => c.agentInfo.id)).toEqual(["local"]);
      expect(chats().map(c => c.isActive)).toEqual([false]);
    });

    it("the close button on a tab header deletes that agent without selecting its tab", () => {
      vi.spyOn(window, "confirm").mockReturnValue(true);
      service.agentList = [makeAgent("a"), makeAgent("b")];
      createComponent();

      const closeButtons = fixture.nativeElement.querySelectorAll(".agent-tab-close");
      expect(closeButtons.length).toBe(2);
      // Start on the FIRST agent's tab. Asserting from tab 0 with activateAgent never called
      // proves nothing: both hold with the stopPropagation deleted, because neither value moves.
      // From here, a click that propagated would activate agent "b".
      component.selectedTabIndex = 1;
      fixture.detectChanges();
      (service.activateAgent as unknown as { mock: { calls: unknown[] } }).mock.calls.length = 0;

      (closeButtons[1] as HTMLButtonElement).click();
      fixture.detectChanges();

      expect(service.deleteAgent).toHaveBeenCalledWith("b");
      // The click is stopped, so the tab underneath it never activates its agent.
      expect(service.activateAgent).not.toHaveBeenCalledWith("b");
    });

    it("offers resize handles on the left and bottom edges only", () => {
      createComponent();
      const handles = Array.from(
        fixture.nativeElement.querySelectorAll("nz-resize-handles .nz-resizable-handle") as NodeListOf<HTMLElement>
      ).map(el =>
        // Each handle also carries a cursor-type class; keep only the direction one.
        Array.from(el.classList)
          .filter(name => name.startsWith("nz-resizable-handle-") && !name.includes("cursor-type"))
          .map(name => name.replace("nz-resizable-handle-", ""))
          .join()
      );

      expect(handles).toEqual(["left", "bottom", "bottomLeft"]);
    });
  });
});
