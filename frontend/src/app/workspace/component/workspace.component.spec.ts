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

import { DatePipe, Location } from "@angular/common";
// TODO(coverage): this spec was set up in #5037 to render the workspace with
// stripped child imports + CUSTOM_ELEMENTS_SCHEMA so the @ViewChild on
// #codeEditor resolves while the deep child tree stays out of the bundle.
// Migrating it off NO_ERRORS_SCHEMA / set:{imports:[]} requires providing
// each child's transitive deps; tracking separately.
// eslint-disable-next-line no-restricted-imports
import { CUSTOM_ELEMENTS_SCHEMA, NO_ERRORS_SCHEMA } from "@angular/core";
import { ComponentFixture, TestBed } from "@angular/core/testing";
import { HttpClientTestingModule } from "@angular/common/http/testing";
import { By } from "@angular/platform-browser";
import { ActivatedRoute, Router } from "@angular/router";
import { NzMessageService } from "ng-zorro-antd/message";
import { MarkdownModule } from "ngx-markdown";
import { EMPTY, of, Subject, throwError } from "rxjs";

import { NotificationService } from "../../common/service/notification/notification.service";
import { UserService } from "../../common/service/user/user.service";
import { WorkflowPersistService } from "../../common/service/workflow-persist/workflow-persist.service";
import { Workflow } from "../../common/type/workflow";
import { CodeEditorService } from "../service/code-editor/code-editor.service";
import { WorkflowCompilingService } from "../service/compile-workflow/workflow-compiling.service";
import { OperatorMetadataService } from "../service/operator-metadata/operator-metadata.service";
import { UndoRedoService } from "../service/undo-redo/undo-redo.service";
import { WorkflowConsoleService } from "../service/workflow-console/workflow-console.service";
import { ExecuteWorkflowService } from "../service/execute-workflow/execute-workflow.service";
import { WorkflowResultService } from "../service/workflow-result/workflow-result.service";
import { ResultRestoreService } from "../service/workflow-result/result-restore.service";
import { WorkflowActionService } from "../service/workflow-graph/model/workflow-action.service";
import { OperatorReuseCacheStatusService } from "../service/workflow-status/operator-reuse-cache-status.service";
import { ComputingUnitStatusService } from "../../common/service/computing-unit/computing-unit-status/computing-unit-status.service";
import { MockComputingUnitStatusService } from "../../common/service/computing-unit/computing-unit-status/mock-computing-unit-status.service";
import { ComputingUnitState } from "../../common/type/computing-unit-connection.interface";
import { GuiConfigService } from "../../common/service/gui-config.service";
import { MockGuiConfigService } from "../../common/service/gui-config.service.mock";
import { EntityType, HubService } from "../../hub/service/hub.service";
import { commonTestProviders } from "../../common/testing/test-utils";
import { WorkflowMetadata } from "../../dashboard/type/workflow-metadata.interface";
import { AgentService } from "../service/agent/agent.service";
import { JupyterPanelService } from "../service/jupyter-panel/jupyter-panel.service";
import { AgentPanelComponent } from "./agent/agent-panel/agent-panel.component";
import { JupyterNotebookPanelComponent } from "./jupyter-notebook-panel/jupyter-notebook-panel.component";
import { MenuComponent } from "./menu/menu.component";
import { workflowEditorTestImports, workflowEditorTestProviders } from "./workflow-editor/workflow-editor.test-utils";
import { WorkspaceComponent } from "./workspace.component";
import { WorkflowVersionService } from "../../dashboard/service/user/workflow-version/workflow-version.service";
import { USER_WORKSPACE, workspaceFormUrl } from "../../app-routing.constant";

describe("WorkspaceComponent", () => {
  let component: WorkspaceComponent;
  let fixture: ComponentFixture<WorkspaceComponent>;

  let workflowActionService: any;
  let workflowPersistService: any;
  let operatorMetadataService: any;
  let userService: any;
  let undoRedoService: any;
  let notificationService: any;
  let hubService: any;
  let codeEditorService: any;
  let messageService: any;
  let routerMock: any;
  let locationMock: any;
  let computingUnitStatusService: any;
  let executeWorkflowService: any;
  let workflowConsoleService: any;
  let workflowResultService: any;
  let resultRestoreService: any;
  let workflowVersionService: any;
  let connectionResetSubject: Subject<void>;
  let metadataChangedSubject: Subject<void>;
  let stubGraph: { triggerCenterEvent: ReturnType<typeof vi.fn>; hasElementWithID: ReturnType<typeof vi.fn> };

  const stubWorkflow: Workflow = {
    wid: 42,
    name: "test",
    creationTime: 0,
    lastModifiedTime: 0,
    content: {
      operators: [],
      operatorPositions: {},
      links: [],
      commentBoxes: [],
      settings: { dataTransferBatchSize: 100 },
    },
  } as unknown as Workflow;

  function configureRoute(params: Record<string, any> = {}, queryParams: Record<string, any> = {}) {
    return {
      snapshot: { params, queryParams, fragment: null as string | null },
    };
  }

  async function createFixture(routeOverride: any = configureRoute()) {
    metadataChangedSubject = new Subject<void>();
    stubGraph = {
      triggerCenterEvent: vi.fn(),
      hasElementWithID: vi.fn().mockReturnValue(false),
    };

    workflowActionService = {
      setHighlightingEnabled: vi.fn(),
      resetAsNewWorkflow: vi.fn(),
      disableWorkflowModification: vi.fn(),
      enableWorkflowModification: vi.fn(),
      reloadWorkflow: vi.fn(),
      autoLayoutWorkflow: vi.fn(),
      setNewSharedModel: vi.fn(),
      setWorkflowMetadata: vi.fn(),
      clearWorkflow: vi.fn(),
      highlightElements: vi.fn(),
      getTexeraGraph: vi.fn().mockReturnValue(stubGraph),
      getWorkflow: vi.fn().mockReturnValue(stubWorkflow),
      getWorkflowMetadata: vi.fn().mockReturnValue({ wid: 42, readonly: false }),
      // Off by default: most specs open a workflow that is not already live, and so load it.
      hasWorkflowOpen: vi.fn().mockReturnValue(false),
      // The room the shared document is in; the hand-over on the way out is keyed on this.
      getOpenWorkflowId: vi.fn().mockReturnValue(42),
      // One stub object, so the spy on it is the same one the assertions read.
      getJointGraphWrapper: vi.fn().mockReturnValue({ setHeatmapView: vi.fn() }),
      workflowChanged: vi.fn().mockReturnValue(EMPTY),
      workflowMetaDataChanged: vi.fn().mockReturnValue(metadataChangedSubject.asObservable()),
      // As the real one does: the metadata it already holds, re-announced on the same stream.
      republishWorkflowMetadata: vi.fn(() => metadataChangedSubject.next()),
    };

    workflowPersistService = {
      isWorkflowPersistEnabled: vi.fn().mockReturnValue(true),
      persistWorkflow: vi.fn().mockReturnValue(of(stubWorkflow)),
      retrieveWorkflow: vi.fn().mockReturnValue(of(stubWorkflow)),
    };

    operatorMetadataService = {
      getOperatorMetadata: vi.fn().mockReturnValue(of({})),
    };

    userService = {
      isLogin: vi.fn().mockReturnValue(true),
      getCurrentUser: vi.fn().mockReturnValue({ uid: 7 }),
    };

    undoRedoService = {
      clearUndoStack: vi.fn(),
      clearRedoStack: vi.fn(),
    };

    notificationService = { error: vi.fn() };
    hubService = { postView: vi.fn().mockReturnValue(of(0)) };
    codeEditorService = { vc: undefined };
    messageService = { error: vi.fn() };

    // `getCurrentNavigation` answers what the page is being destroyed for: null stands for no
    // navigation in flight, so nothing to hand the session to. `serializeUrl` is the real
    // router's, turning a UrlTree back into a path; here the tests hand in the path itself.
    routerMock = {
      navigate: vi.fn(),
      getCurrentNavigation: vi.fn().mockReturnValue(null),
      serializeUrl: (url: unknown) => String(url),
    };
    locationMock = { go: vi.fn() };
    connectionResetSubject = new Subject<void>();
    computingUnitStatusService = {
      disconnect: vi.fn(),
      getConnectionResetStream: () => connectionResetSubject.asObservable(),
    };
    executeWorkflowService = {
      resetExecutionAndWorkers: vi.fn(),
      // As the real one does: reapplies the lock its current state implies, and says nothing on
      // the state stream, which carries transitions rather than a current value.
      reapplyExecutionLock: vi.fn(),
    };
    workflowConsoleService = { clearConsoleMessages: vi.fn() };
    workflowResultService = { clearResults: vi.fn(), hasRestoredResults: vi.fn(() => false) };
    resultRestoreService = { restoreLatestResults: vi.fn() };
    workflowVersionService = { discardOpenVersionDisplay: vi.fn() };

    // Drop the standalone component's child imports and allow unknown elements via
    // CUSTOM_ELEMENTS_SCHEMA. The template still renders, so `<ng-template #codeEditor>`
    // is wired up and the @ViewChild query resolves to a real ViewContainerRef, while
    // the children's transitive dependencies stay out of these isolated unit tests.
    // Because any overrideComponent re-JITs WorkspaceComponent without template source
    // maps (issue #7458), workspace.component.html is covered by the un-overridden
    // rendered-template suite below.
    /* eslint-disable no-restricted-syntax */
    TestBed.overrideComponent(WorkspaceComponent, {
      set: { imports: [], providers: [], schemas: [CUSTOM_ELEMENTS_SCHEMA] },
    });
    /* eslint-enable no-restricted-syntax */

    await TestBed.configureTestingModule({
      imports: [WorkspaceComponent, HttpClientTestingModule],
      providers: [
        { provide: WorkflowActionService, useValue: workflowActionService },
        { provide: WorkflowPersistService, useValue: workflowPersistService },
        { provide: OperatorMetadataService, useValue: operatorMetadataService },
        { provide: UserService, useValue: userService },
        { provide: UndoRedoService, useValue: undoRedoService },
        { provide: NotificationService, useValue: notificationService },
        { provide: HubService, useValue: hubService },
        { provide: CodeEditorService, useValue: codeEditorService },
        { provide: NzMessageService, useValue: messageService },
        { provide: Router, useValue: routerMock },
        { provide: Location, useValue: locationMock },
        { provide: ActivatedRoute, useValue: routeOverride },
        // The three services listed in the constructor only to force their
        // initialization aren't exercised by any test here; provide stubs.
        { provide: WorkflowCompilingService, useValue: {} },
        { provide: WorkflowConsoleService, useValue: workflowConsoleService },
        { provide: OperatorReuseCacheStatusService, useValue: {} },
        { provide: ComputingUnitStatusService, useValue: computingUnitStatusService },
        { provide: ExecuteWorkflowService, useValue: executeWorkflowService },
        { provide: WorkflowResultService, useValue: workflowResultService },
        { provide: ResultRestoreService, useValue: resultRestoreService },
        { provide: WorkflowVersionService, useValue: workflowVersionService },
        ...commonTestProviders,
      ],
      schemas: [NO_ERRORS_SCHEMA],
    }).compileComponents();

    fixture = TestBed.createComponent(WorkspaceComponent);
    component = fixture.componentInstance;
    // ngOnDestroy clears the ViewContainerRef bound to `#codeEditor`. Tests that
    // exercise individual methods skip change detection, so the @ViewChild query
    // is never resolved; assign a stub to keep TestBed teardown from throwing.
    // Tests that exercise `fixture.detectChanges()` will overwrite this with
    // the live ViewContainerRef during ngAfterViewInit.
    component.codeEditorViewRef = { clear: vi.fn() } as any;
  }

  describe("ngOnInit", () => {
    it("enables highlighting on the workflow action service", async () => {
      await createFixture();
      component.ngOnInit();
      expect(workflowActionService.setHighlightingEnabled).toHaveBeenCalledWith(true);
    });
  });

  describe("ngAfterViewInit", () => {
    it("cold start (no wid in route): does not flip isLoading and registers metadata listener", async () => {
      await createFixture(configureRoute({}));
      fixture.detectChanges(); // triggers ngOnInit + ngAfterViewInit
      expect(component.isLoading).toBe(false);
      expect(workflowActionService.disableWorkflowModification).not.toHaveBeenCalled();
      expect(operatorMetadataService.getOperatorMetadata).toHaveBeenCalled();
    });

    it("warm start (wid in route): sets isLoading=true and disables modification before load", async () => {
      await createFixture(configureRoute({ id: "42" }));
      // retrieveWorkflow is consumed inside loadWorkflowWithId — keep it pending so
      // we can observe the pre-completion loading state.
      workflowPersistService.retrieveWorkflow.mockReturnValue(new Subject());
      // Drive the lifecycle hooks directly. Going through fixture.detectChanges()
      // would re-render `[nzSpinning]="isLoading"` mid-cycle (isLoading flips from
      // false to true inside ngAfterViewInit) and Angular's dev-mode stability
      // check would throw NG0100.
      component.ngOnInit();
      component.ngAfterViewInit();
      expect(component.isLoading).toBe(true);
      expect(workflowActionService.disableWorkflowModification).toHaveBeenCalled();
    });

    // The Form View hands this workflow over still live: the same graph, already in the same
    // co-editing room. Clearing it and fetching it again would undo exactly what was handed over.
    // Only the lock the Form View put on the graph is lifted, since editing is what a canvas is for.
    it("attaches to a workflow the Form View handed over, instead of loading it again", async () => {
      await createFixture(configureRoute({ id: "42" }));
      workflowActionService.hasWorkflowOpen.mockReturnValue(true);

      component.ngOnInit();
      component.ngAfterViewInit();

      expect(workflowActionService.resetAsNewWorkflow).not.toHaveBeenCalled();
      expect(workflowPersistService.retrieveWorkflow).not.toHaveBeenCalled();
      expect(workflowActionService.setNewSharedModel).not.toHaveBeenCalled();
      expect(workflowActionService.reloadWorkflow).not.toHaveBeenCalled();
      expect(component.isLoading).toBe(false);
      expect(stubGraph.triggerCenterEvent).toHaveBeenCalled();
    });

    // The results came over with the workflow, so there is nothing to restore.
    it("keeps the results the Form View handed over instead of restoring any", async () => {
      await createFixture(configureRoute({ id: "42" }));
      workflowActionService.hasWorkflowOpen.mockReturnValue(true);

      component.ngOnInit();
      component.ngAfterViewInit();

      expect(resultRestoreService.restoreLatestResults).not.toHaveBeenCalled();
    });

    // Not an unconditional unlock: a run may still be in flight, and the execute service reapplies
    // its state-to-lock rule only when the state changes, so unlocking outright here left a running
    // workflow editable until its run happened to end.
    it("asks the execute service to reapply its lock rather than unlocking the graph outright", async () => {
      await createFixture(configureRoute({ id: "42" }));
      workflowActionService.hasWorkflowOpen.mockReturnValue(true);

      component.ngOnInit();
      component.ngAfterViewInit();

      expect(executeWorkflowService.reapplyExecutionLock).toHaveBeenCalled();
      expect(workflowActionService.enableWorkflowModification).not.toHaveBeenCalled();
    });

    // This page is new and so is everything on it, but the metadata was set by the view that was
    // here before, and the stream carrying it does not replay. Everything that shows the workflow
    // -- the menu's name and id, the computing unit picker, this page's own write access -- would
    // otherwise sit at its initial value until some later edit happened to save.
    it("re-announces the metadata for the subscribers this page has only just mounted", async () => {
      await createFixture(configureRoute({ id: "42" }));
      workflowActionService.hasWorkflowOpen.mockReturnValue(true);
      expect(component.writeAccess).toBe(false);

      component.ngOnInit();
      component.ngAfterViewInit();

      expect(component.writeAccess).toBe(true);
    });
  });

  describe("loadWorkflowWithId", () => {
    it("on success: hands the workflow to the action service, clears undo/redo, and turns off loading", async () => {
      await createFixture(configureRoute({ id: "42" }));
      fixture.detectChanges();
      expect(workflowActionService.setNewSharedModel).toHaveBeenCalledWith(42, { uid: 7 });
      expect(workflowActionService.reloadWorkflow).toHaveBeenCalledWith(stubWorkflow, undefined);
      expect(undoRedoService.clearUndoStack).toHaveBeenCalled();
      expect(undoRedoService.clearRedoStack).toHaveBeenCalled();
      expect(component.isLoading).toBe(false);
    });

    it("on success: restores the latest finished run's results", async () => {
      await createFixture(configureRoute({ id: "42" }));
      fixture.detectChanges();
      expect(resultRestoreService.restoreLatestResults).toHaveBeenCalledTimes(1);
    });

    it("on failure: resets to a new workflow, surfaces an access error, and turns off loading", async () => {
      await createFixture(configureRoute({ id: "42" }));
      workflowPersistService.retrieveWorkflow.mockReturnValue(throwError(() => new Error("403")));
      fixture.detectChanges();
      expect(workflowActionService.resetAsNewWorkflow).toHaveBeenCalled();
      expect(workflowActionService.enableWorkflowModification).toHaveBeenCalled();
      expect(messageService.error).toHaveBeenCalledWith(expect.stringContaining("don't have access"));
      expect(component.isLoading).toBe(false);
    });

    it("flags broken workflows via NotificationService.error but still loads them", async () => {
      const brokenWorkflow = {
        ...stubWorkflow,
        content: {
          ...stubWorkflow.content,
          // link references operator IDs that aren't in `operators: []` → broken.
          links: [{ source: { operatorID: "ghost-a" }, target: { operatorID: "ghost-b" } }],
        },
      } as unknown as Workflow;
      await createFixture(configureRoute({ id: "42" }));
      workflowPersistService.retrieveWorkflow.mockReturnValue(of(brokenWorkflow));
      fixture.detectChanges();
      expect(notificationService.error).toHaveBeenCalledWith(expect.stringContaining("broken"));
      // Workflow still flows through reload — the error is informational, not blocking.
      expect(workflowActionService.reloadWorkflow).toHaveBeenCalledWith(brokenWorkflow, undefined);
    });

    it("with autolayout=1: renders synchronously and lays the workflow out once", async () => {
      await createFixture(configureRoute({ id: "42" }, { autolayout: "1" }));
      const registerSpy = vi.spyOn(component, "registerAutoPersistWorkflow");
      fixture.detectChanges();
      // asyncRendering=false so the operators exist in the graph before layout runs.
      expect(workflowActionService.reloadWorkflow).toHaveBeenCalledWith(stubWorkflow, false);
      expect(workflowActionService.autoLayoutWorkflow).toHaveBeenCalledTimes(1);
      // Auto-persistence must be registered before the layout runs, otherwise the layout's
      // position-change events fire into no subscriber and the tidied layout is never saved.
      expect(registerSpy.mock.invocationCallOrder[0]).toBeLessThan(
        workflowActionService.autoLayoutWorkflow.mock.invocationCallOrder[0]
      );
    });

    it("without autolayout: uses the default rendering and does not lay out", async () => {
      await createFixture(configureRoute({ id: "42" }));
      fixture.detectChanges();
      expect(workflowActionService.reloadWorkflow).toHaveBeenCalledWith(stubWorkflow, undefined);
      expect(workflowActionService.autoLayoutWorkflow).not.toHaveBeenCalled();
    });

    it("when URL fragment matches an element in the graph, highlights it", async () => {
      const route = configureRoute({ id: "42" });
      route.snapshot.fragment = "operator-1";
      await createFixture(route);
      stubGraph.hasElementWithID.mockReturnValue(true);
      fixture.detectChanges();
      expect(stubGraph.hasElementWithID).toHaveBeenCalledWith("operator-1");
      expect(workflowActionService.highlightElements).toHaveBeenCalledWith(false, "operator-1");
    });

    it("when URL fragment does not match any element, surfaces an error and clears the fragment", async () => {
      const route = configureRoute({ id: "42" });
      route.snapshot.fragment = "stale-id";
      await createFixture(route);
      // Default mock already returns false, but state explicitly for clarity.
      stubGraph.hasElementWithID.mockReturnValue(false);
      fixture.detectChanges();
      expect(notificationService.error).toHaveBeenCalledWith(expect.stringContaining("stale-id"));
      // Two router.navigate calls: one preserving fragment, one clearing it.
      expect(routerMock.navigate).toHaveBeenLastCalledWith([], { relativeTo: route });
    });
  });

  describe("triggerCenter", () => {
    it("delegates to the texera graph", async () => {
      await createFixture();
      component.triggerCenter();
      expect(stubGraph.triggerCenterEvent).toHaveBeenCalledTimes(1);
    });
  });

  describe("registerAutoPersistWorkflow", () => {
    it("is idempotent — only subscribes to workflowChanged once across repeated calls", async () => {
      await createFixture();
      component.registerAutoPersistWorkflow();
      component.registerAutoPersistWorkflow();
      component.registerAutoPersistWorkflow();
      expect(workflowActionService.workflowChanged).toHaveBeenCalledTimes(1);
    });

    it("updates the URL via location.go to /user/workflow/<wid> (no /dashboard prefix) when the persisted wid differs", async () => {
      vi.useFakeTimers();
      try {
        const workflowChanged$ = new Subject<void>();
        await createFixture();
        workflowActionService.workflowChanged.mockReturnValue(workflowChanged$.asObservable());
        // Persist returns a workflow with a different wid than what's currently
        // on the metadata (wid: 42 in the stub). That mismatch is the trigger
        // for the URL update.
        const persistedWorkflow = { ...stubWorkflow, wid: 99 } as Workflow;
        workflowPersistService.persistWorkflow.mockReturnValue(of(persistedWorkflow));

        component.registerAutoPersistWorkflow();
        workflowChanged$.next();
        // Flush the debounceTime(SAVE_DEBOUNCE_TIME_IN_MS).
        vi.advanceTimersByTime(5000);

        expect(locationMock.go).toHaveBeenCalledWith(`${USER_WORKSPACE}/99`);
        expect(USER_WORKSPACE).toBe("/user/workflow");
      } finally {
        vi.useRealTimers();
      }
    });

    it("skips the URL update when the persisted wid matches the current metadata", async () => {
      vi.useFakeTimers();
      try {
        const workflowChanged$ = new Subject<void>();
        await createFixture();
        workflowActionService.workflowChanged.mockReturnValue(workflowChanged$.asObservable());
        // Metadata wid is 42, persisted wid is also 42 → no URL update.
        workflowPersistService.persistWorkflow.mockReturnValue(of(stubWorkflow));

        component.registerAutoPersistWorkflow();
        workflowChanged$.next();
        vi.advanceTimersByTime(5000);

        expect(locationMock.go).not.toHaveBeenCalled();
        // Metadata is still synced even when the URL doesn't change.
        expect(workflowActionService.setWorkflowMetadata).toHaveBeenCalledWith(stubWorkflow);
      } finally {
        vi.useRealTimers();
      }
    });

    it("does not persist an edit made by a signed-out visitor", async () => {
      // A guest can still edit the canvas; persisting on their behalf would write to whatever
      // workflow id the URL happens to carry.
      vi.useFakeTimers();
      try {
        const workflowChanged$ = new Subject<void>();
        await createFixture();
        workflowActionService.workflowChanged.mockReturnValue(workflowChanged$.asObservable());
        userService.isLogin.mockReturnValue(false);
        workflowPersistService.isWorkflowPersistEnabled.mockReturnValue(true);

        component.registerAutoPersistWorkflow();
        workflowChanged$.next();
        vi.advanceTimersByTime(5000);

        expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
      }
    });

    it("does not persist when workflow persistence is switched off", async () => {
      // The other half of the same guard. A deployment can turn persistence off, and while it is
      // off a signed-in user's edits must not be written back either.
      vi.useFakeTimers();
      try {
        const workflowChanged$ = new Subject<void>();
        await createFixture();
        workflowActionService.workflowChanged.mockReturnValue(workflowChanged$.asObservable());
        userService.isLogin.mockReturnValue(true);
        workflowPersistService.isWorkflowPersistEnabled.mockReturnValue(false);

        component.registerAutoPersistWorkflow();
        workflowChanged$.next();
        vi.advanceTimersByTime(5000);

        expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
      }
    });
  });

  describe("updateViewCount", () => {
    it("posts a view event with the route's wid and the current user's uid", async () => {
      const route = configureRoute({ id: "42" });
      await createFixture(route);
      fixture.detectChanges();
      expect(hubService.postView).toHaveBeenCalledWith("42", 7, EntityType.Workflow);
    });

    it("falls back to uid=0 when no user is signed in", async () => {
      const route = configureRoute({ id: "42" });
      await createFixture(route);
      userService.getCurrentUser.mockReturnValue(undefined);
      // Re-trigger after mutating the mock; createFixture has already wired it.
      component.updateViewCount();
      expect(hubService.postView).toHaveBeenCalledWith("42", 0, EntityType.Workflow);
    });
  });

  describe("onWIDChange", () => {
    it("syncs writeAccess from metadata.readonly each time the metadata changes", async () => {
      await createFixture();
      fixture.detectChanges();
      expect(component.writeAccess).toBe(false); // default before any emission

      workflowActionService.getWorkflowMetadata.mockReturnValue({ wid: 42, readonly: false });
      metadataChangedSubject.next();
      expect(component.writeAccess).toBe(true);

      workflowActionService.getWorkflowMetadata.mockReturnValue({ wid: 42, readonly: true });
      metadataChangedSubject.next();
      expect(component.writeAccess).toBe(false);
    });

    it("ignores metadata emissions that have no wid yet", async () => {
      await createFixture();
      fixture.detectChanges();
      workflowActionService.getWorkflowMetadata.mockReturnValue({ wid: undefined, readonly: false });
      metadataChangedSubject.next();
      // writeAccess stays at its initial false — no metadata.wid means we don't know
      // whether the workflow is editable yet.
      expect(component.writeAccess).toBe(false);
    });
  });

  describe("ngOnDestroy", () => {
    it("persists the workflow on destroy when the user is signed in and persist is enabled", async () => {
      await createFixture();
      fixture.detectChanges();
      component.ngOnDestroy();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledWith(stubWorkflow);
      expect(workflowActionService.clearWorkflow).toHaveBeenCalled();
    });

    it("skips the persist call when the user is not signed in", async () => {
      await createFixture();
      fixture.detectChanges();
      userService.isLogin.mockReturnValue(false);
      component.ngOnDestroy();
      expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
      // Cleanup of the workflow state still happens regardless.
      expect(workflowActionService.clearWorkflow).toHaveBeenCalled();
    });

    it("tears down every piece of websocket-derived state when leaving the workspace (issue #3120)", async () => {
      await createFixture();
      fixture.detectChanges();
      component.ngOnDestroy();
      expect(computingUnitStatusService.disconnect).toHaveBeenCalled();
      expect(executeWorkflowService.resetExecutionAndWorkers).toHaveBeenCalled();
      expect(workflowConsoleService.clearConsoleMessages).toHaveBeenCalled();
      expect(workflowResultService.clearResults).toHaveBeenCalled();
    });

    it("drops a version preview left open, after the workflow is cleared (issue #9354)", async () => {
      await createFixture();
      fixture.detectChanges();

      component.ngOnDestroy();

      expect(workflowVersionService.discardOpenVersionDisplay).toHaveBeenCalled();
      // Cleared first, so the clear still runs with saving off.
      expect(workflowActionService.clearWorkflow.mock.invocationCallOrder[0]).toBeLessThan(
        workflowVersionService.discardOpenVersionDisplay.mock.invocationCallOrder[0]
      );
    });

    // Leaving the document (a refresh, a closed tab, a URL typed over this one) fires beforeunload,
    // and the browser may then keep the document in its back/forward cache instead of discarding
    // it. The Form View switch used to be such a navigation and routes now. Coming back restores the JavaScript
    // state as it was left and re-runs nothing, so anything torn down here stays torn down: the
    // graph came back empty, the workflow id came back as the default, and the still-subscribed
    // autosave then wrote that default out as a new, blank workflow (issue #8599).
    // Dispatching the DOM event, rather than calling the handler, is what would catch the host
    // binding being removed or miswired.
    it("saves on beforeunload and tears nothing down, so a page restored from the cache still works", async () => {
      await createFixture();
      fixture.detectChanges();

      window.dispatchEvent(new Event("beforeunload"));

      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledWith(stubWorkflow);
      expect(workflowActionService.clearWorkflow).not.toHaveBeenCalled();
      expect(computingUnitStatusService.disconnect).not.toHaveBeenCalled();
      expect(executeWorkflowService.resetExecutionAndWorkers).not.toHaveBeenCalled();
      expect(workflowConsoleService.clearConsoleMessages).not.toHaveBeenCalled();
      expect(workflowResultService.clearResults).not.toHaveBeenCalled();
    });

    // Handing the workflow to its own Form View is not leaving it. The session below the two
    // views -- the shared document and its room, the computing unit, the running execution --
    // is the same one, and dropping it here would cost the Form View a reconnect for nothing.
    it("keeps the session when this workflow's Form View takes over", async () => {
      await createFixture();
      fixture.detectChanges();
      routerMock.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceFormUrl(42) });

      component.ngOnDestroy();

      expect(workflowActionService.clearWorkflow).not.toHaveBeenCalled();
      expect(workflowVersionService.discardOpenVersionDisplay).not.toHaveBeenCalled();
      expect(computingUnitStatusService.disconnect).not.toHaveBeenCalled();
      expect(executeWorkflowService.resetExecutionAndWorkers).not.toHaveBeenCalled();
      expect(workflowConsoleService.clearConsoleMessages).not.toHaveBeenCalled();
      expect(workflowResultService.clearResults).not.toHaveBeenCalled();
    });

    it("skips even the save on beforeunload when the user is not signed in", async () => {
      await createFixture();
      fixture.detectChanges();
      userService.isLogin.mockReturnValue(false);

      component.onBeforeUnload();

      expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
    });

    // A workflow created in this session has an id in its metadata after the first autosave, but
    // its shared document stayed in the private room it was seeded with. Keyed on the metadata,
    // this side handed such a workflow over while the arriving side, keyed on the room, declined
    // it and reloaded -- so both key on the room, and this one is rebuilt on its first switch.
    it("tears it down when the document is in no workflow's room, even bound for this one's form", async () => {
      await createFixture();
      fixture.detectChanges();
      workflowActionService.getOpenWorkflowId.mockReturnValue(undefined);
      routerMock.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceFormUrl(42) });

      component.ngOnDestroy();

      expect(workflowActionService.clearWorkflow).toHaveBeenCalled();
    });

    // The heat-map overlay's view lives in the root-provided wrapper. It used to be reset by the
    // editor on destroy, which the switch turned into "off again on every switch", after the
    // arriving menu had just restored it (#8552). It goes with the metrics now: reset on leaving,
    // kept on a hand-over.
    it("resets the heat-map view on leaving and keeps it on a hand-over", async () => {
      await createFixture();
      fixture.detectChanges();
      const setHeatmapView = workflowActionService.getJointGraphWrapper().setHeatmapView;

      routerMock.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceFormUrl(42) });
      component.ngOnDestroy();
      expect(setHeatmapView).not.toHaveBeenCalled();

      routerMock.getCurrentNavigation.mockReturnValue(null);
      component.ngOnDestroy();
      expect(setHeatmapView).toHaveBeenCalledWith(null);
    });

    it("tears it down when the destination is another workflow's Form View", async () => {
      await createFixture();
      fixture.detectChanges();
      routerMock.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceFormUrl(43) });

      component.ngOnDestroy();

      expect(workflowActionService.clearWorkflow).toHaveBeenCalled();
      expect(computingUnitStatusService.disconnect).toHaveBeenCalled();
    });

    it("clears the workflow session state when the computing unit is switched in-canvas (issue #3120)", async () => {
      await createFixture();
      fixture.detectChanges();
      // Switching to a different unit emits on the connection-reset stream.
      connectionResetSubject.next();
      expect(executeWorkflowService.resetExecutionAndWorkers).toHaveBeenCalled();
      expect(workflowConsoleService.clearConsoleMessages).toHaveBeenCalled();
      expect(workflowResultService.clearResults).toHaveBeenCalled();
    });

    // They are the workflow's latest finished run, not the unit's switched away from.
    it("keeps results restored from result-service when the computing unit is switched in-canvas", async () => {
      await createFixture();
      fixture.detectChanges();
      workflowResultService.hasRestoredResults.mockReturnValue(true);

      connectionResetSubject.next();

      expect(executeWorkflowService.resetExecutionAndWorkers).toHaveBeenCalled();
      expect(workflowConsoleService.clearConsoleMessages).toHaveBeenCalled();
      expect(workflowResultService.clearResults).not.toHaveBeenCalled();
    });

    it("clears restored results too when leaving the workspace", async () => {
      await createFixture();
      fixture.detectChanges();
      workflowResultService.hasRestoredResults.mockReturnValue(true);
      routerMock.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceFormUrl(43) });

      component.ngOnDestroy();

      expect(workflowResultService.clearResults).toHaveBeenCalled();
    });
  });

  describe("copilotEnabled", () => {
    it("passes through to GuiConfigService.env.copilotEnabled", async () => {
      await createFixture();
      // MockGuiConfigService defaults `copilotEnabled` to false.
      expect(component.copilotEnabled).toBe(false);
    });
  });

  // Exercises the rendered template: the `<ng-template #codeEditor>` outlet is
  // present, so the @ViewChild query resolves to a live ViewContainerRef and
  // ngAfterViewInit can publish it to CodeEditorService.
  describe("child rendering side effects", () => {
    it("publishes the resolved ViewContainerRef to CodeEditorService.vc on view init", async () => {
      codeEditorService.vc = undefined;
      await createFixture();
      fixture.detectChanges();
      // createEmbeddedView is present on a real ViewContainerRef but not on the
      // pre-fixture stub, so checking it distinguishes the resolved query from
      // the placeholder.
      expect(codeEditorService.vc).toBe(component.codeEditorViewRef);
      expect(typeof codeEditorService.vc.createEmbeddedView).toBe("function");
    });
  });
});

// The suite above strips WorkspaceComponent's child imports via `TestBed.overrideComponent`,
// and any override makes Angular re-JIT WorkspaceComponent from its retained decorator
// metadata; the recompiled template loses its source map back to workspace.component.html,
// so every binding still executes but none is attributed (issue #7458). This suite stands up
// its own TestBed with the real children and asserts on the rendered DOM and child inputs,
// leaving the 40 isolated unit tests above untouched.
describe("WorkspaceComponent rendered template", () => {
  let fixture: ComponentFixture<WorkspaceComponent>;
  let component: WorkspaceComponent;
  let guiConfigService: MockGuiConfigService;
  let workflowActionService: WorkflowActionService;
  let codeEditorService: CodeEditorService;

  const host = (): HTMLElement => fixture.nativeElement as HTMLElement;

  async function render(opts: { copilotEnabled?: boolean; agentIdToActivate?: string } = {}): Promise<void> {
    TestBed.resetTestingModule();
    localStorage.clear();

    await TestBed.configureTestingModule({
      imports: [WorkspaceComponent, ...workflowEditorTestImports, MarkdownModule.forRoot()],
      providers: [
        ...workflowEditorTestProviders,
        DatePipe,
        {
          provide: ComputingUnitStatusService,
          useValue: Object.assign(new MockComputingUnitStatusService(), {
            getStatus: () => of(ComputingUnitState.NoComputingUnit),
            getConnectionResetStream: () => EMPTY,
            disconnect: vi.fn(),
          }),
        },
        {
          // Stubbed so the debounced compile request of the real service does not outlive the test injector.
          provide: WorkflowCompilingService,
          useValue: { getCompilationStateInfoChangedStream: () => EMPTY },
        },
        { provide: HubService, useValue: { postView: vi.fn(() => of(0)) } },
        {
          provide: JupyterPanelService,
          useValue: {
            jupyterNotebookPanelVisible$: new Subject<boolean>(),
            setIframeRef: vi.fn(),
            deleteJupyterNotebook: vi.fn(),
            minimizeJupyterNotebookPanel: vi.fn(),
            getJupyterIframeURLForWorkflow: vi.fn().mockResolvedValue(""),
          },
        },
        {
          provide: AgentService,
          useValue: {
            agentChange$: EMPTY,
            operatorExecutionSummaries$: EMPTY,
            getActivelyConnectedAgentIds: vi.fn(() => []),
            getAllAgents: vi.fn(() => of([])),
            activateAgent: vi.fn(() => true),
            deactivateAgent: vi.fn(),
            deleteAgent: vi.fn(() => of(true)),
            fetchModelTypes: vi.fn(() => of([])),
            createAgent: vi.fn(),
            nextDefaultAgentName: vi.fn(() => "Agent 1"),
          },
        },
        { provide: ActivatedRoute, useValue: { snapshot: { params: {}, queryParams: {}, fragment: null } } },
      ],
    }).compileComponents();

    guiConfigService = TestBed.inject(GuiConfigService) as unknown as MockGuiConfigService;
    if (opts.copilotEnabled !== undefined) {
      guiConfigService.setConfig({ copilotEnabled: opts.copilotEnabled });
    }
    workflowActionService = TestBed.inject(WorkflowActionService);
    codeEditorService = TestBed.inject(CodeEditorService);

    fixture = TestBed.createComponent(WorkspaceComponent);
    component = fixture.componentInstance;
    if (opts.agentIdToActivate !== undefined) {
      component.agentIdToActivate = opts.agentIdToActivate;
    }
    // ngAfterViewInit calls resetAsNewWorkflow(), which synchronously pushes the default
    // metadata to MenuComponent (workflowId: undefined -> 0) after the child view has been
    // checked, triggering dev-mode NG0100 on the first pass; skip checkNoChanges on mount.
    fixture.detectChanges(false);
    fixture.detectChanges();
  }

  afterEach(() => {
    fixture?.destroy();
    localStorage.clear();
  });

  it("renders the real workspace children and wires the code-editor outlet", async () => {
    await render();

    // Inner child elements confirm each real child component rendered rather than an empty stub.
    expect(host().querySelector("#result texera-result-panel #result-buttons")).not.toBeNull();
    expect(host().querySelector("texera-workflow-editor #workflow-editor")).not.toBeNull();
    expect(host().querySelector("texera-menu input.workflow-name")).not.toBeNull();
    expect(host().querySelector("texera-mini-map.box #minimap-button")).not.toBeNull();
    expect(host().querySelector("texera-left-panel #docked-buttons")).not.toBeNull();
    expect(host().querySelector("texera-property-editor #docked-buttons")).not.toBeNull();
    expect(fixture.debugElement.query(By.directive(JupyterNotebookPanelComponent))).not.toBeNull();
    expect(codeEditorService.vc).toBe(component.codeEditorViewRef);
    expect(typeof codeEditorService.vc?.createEmbeddedView).toBe("function");
  });

  it("shows a large loading spinner with the workflow tip only while isLoading is true", async () => {
    await render();

    expect(host().querySelector(".spinner-container .ant-spin-spinning")).toBeNull();

    component.isLoading = true;
    fixture.detectChanges();

    const spinner = host().querySelector(".spinner-container .ant-spin-spinning");
    expect(spinner).not.toBeNull();
    expect(spinner!.classList.contains("ant-spin-lg")).toBe(true);
    expect(host().querySelector(".spinner-container .ant-spin-text")?.textContent?.trim()).toBe("Loading workflow...");

    component.isLoading = false;
    fixture.detectChanges();
    expect(host().querySelector(".spinner-container .ant-spin-spinning")).toBeNull();
  });

  it("forwards writeAccess to the menu when workflow metadata changes", async () => {
    await render();
    const menu = fixture.debugElement.query(By.directive(MenuComponent)).componentInstance as MenuComponent;
    expect(menu.writeAccess).toBe(false);

    workflowActionService.setWorkflowMetadata({
      wid: 42,
      name: "test",
      description: "",
      readonly: false,
    } as WorkflowMetadata);
    fixture.detectChanges();
    expect(menu.writeAccess).toBe(true);

    workflowActionService.setWorkflowMetadata({
      wid: 42,
      name: "test",
      description: "",
      readonly: true,
    } as WorkflowMetadata);
    fixture.detectChanges();
    expect(menu.writeAccess).toBe(false);
  });

  it("hides the agent panel when copilotEnabled is false", async () => {
    await render({ copilotEnabled: false });

    expect(host().querySelector("texera-agent-panel")).toBeNull();
  });

  it("renders the real agent panel with agentIdToActivate when copilotEnabled is true", async () => {
    await render({ copilotEnabled: true, agentIdToActivate: "agent-42" });

    expect(host().querySelector("texera-agent-panel #agent-container")).not.toBeNull();
    const agentPanel = fixture.debugElement.query(By.directive(AgentPanelComponent))
      .componentInstance as AgentPanelComponent;
    expect(agentPanel.agentIdToActivate).toBe("agent-42");
  });
});
