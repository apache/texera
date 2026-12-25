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

import { FormArray, FormControl, FormGroup, Validators } from "@angular/forms";
import { Router } from "@angular/router";
import { of, Subject, throwError } from "rxjs";
import { Workflow } from "../../../common/type/workflow";

import { WorkflowFormComponent } from "./workflow-form.component";
import { setupHarness, formViewWorkflow, resolved } from "./workflow-form.spec-harness";
import { USER_WORKFLOW, workspaceCanvasUrl } from "../../../app-routing.constant";
import { DefaultView } from "../../../dashboard/type/workflow-metadata.interface";
import { FORM_DEBOUNCE_TIME_MS } from "../../service/execute-workflow/execute-workflow.service";
import { ExecutionState } from "../../types/execute-workflow.interface";
import { ComputingUnitState } from "../../../common/type/computing-unit-connection.interface";

/**
 * These exercise the page's own decisions -- what a reader is shown, where an ordinary
 * workflow is sent, and how the title bar renames and saves -- without standing up the JointJS
 * canvas. The component is built directly (not through TestBed) with the shared spec harness's
 * mocks; the read-only preview, inputs, running and results are added, with their own tests, by
 * later PRs.
 */
describe("WorkflowFormComponent", () => {
  let component: WorkflowFormComponent;
  let h: ReturnType<typeof setupHarness>;
  let router: ReturnType<typeof setupHarness>["router"];
  let workflowActionService: any;
  let workflowPersistService: any;
  let formBindingService: any;

  const build = (workflow: any) => {
    h.useWorkflow(workflow);
    component = new WorkflowFormComponent(
      h.coeditorPresenceService as any,
      h.route as any,
      h.router as unknown as Router,
      h.workflowActionService as any,
      h.workflowPersistService as any,
      h.operatorMetadataService as any,
      h.formBindingService as any,
      h.executeWorkflowService as any,
      h.workflowResultService as any,
      h.notificationService as any,
      h.userService as any,
      h.markdownService as any,
      h.formlyJsonschema as any,
      h.cdr as any,
      h.dynamicSchemaService as any,
      h.workflowCompilingService as any,
      h.computingUnitStatusService as any,
      h.workflowConsoleService as any,
      h.workflowWebsocketService as any,
      h.host as any,
      h.datePipe as any,
      h.panelResizeService as any,
      h.validationWorkflowService as any,
      h.config as any,
      h.warehouseService as any,
      h.uiUdfParametersSyncService as any,
      h.resultRestoreService as any
    );
    return component;
  };

  beforeEach(() => {
    h = setupHarness();
    router = h.router;
    workflowActionService = h.workflowActionService;
    workflowPersistService = h.workflowPersistService;
    formBindingService = h.formBindingService;
  });

  describe("who this page is for", () => {
    it("opens the form for a workflow that opens in it", () => {
      build(formViewWorkflow).ngOnInit();

      expect(component.wid).toBe(7);
      expect(component.workflowName).toBe("scGPT");
      expect(component.loading).toBe(false);
      expect(router.navigate).not.toHaveBeenCalled();
    });

    it("restores the latest finished run's results once it has opened the workflow", () => {
      build(formViewWorkflow).ngOnInit();

      expect(h.resultRestoreService.restoreLatestResults).toHaveBeenCalledTimes(1);
    });

    // A bad URL id should not try to load anything.
    it("goes back to the workflow list when the URL carries no valid id", () => {
      h.route.snapshot.params.id = "not-a-number";

      build(formViewWorkflow).ngOnInit();

      expect(router.navigate).toHaveBeenCalledWith([USER_WORKFLOW]);
      expect(workflowActionService.reloadWorkflow).not.toHaveBeenCalled();
    });

    // The flag, not the workflow, gates the form: with it on, the form renders for any
    // workflow -- default_view only picks the landing view (settled on #8011), so a
    // canvas-default workflow opens here too rather than being bounced to the canvas.
    it("renders the form for any workflow while the flag is on, whatever its default view", () => {
      build({ ...formViewWorkflow, defaultView: DefaultView.CANVAS }).ngOnInit();

      expect(router.navigate).not.toHaveBeenCalled();
      expect(workflowActionService.reloadWorkflow).toHaveBeenCalled();
      expect(component.loading).toBe(false);
    });

    // With the feature turned off, the form does not exist at all -- even for a form-default
    // workflow, the page hands over to the canvas without loading anything, so a failing
    // request cannot strand the visitor on an error instead.
    it("hands over to the canvas when the feature flag is off, without loading", () => {
      h.config.env.formViewEnabled = false;

      build(formViewWorkflow).ngOnInit();

      expect(router.navigateByUrl).toHaveBeenCalledWith(workspaceCanvasUrl(7), { replaceUrl: true });
      expect(workflowPersistService.retrieveWorkflow).not.toHaveBeenCalled();
      expect(workflowActionService.resetAsNewWorkflow).not.toHaveBeenCalled();
    });

    it("shows the workflow read-only, since editing belongs to the other view", () => {
      build(formViewWorkflow).ngOnInit();

      expect(workflowActionService.disableWorkflowModification).toHaveBeenCalled();
      expect(workflowActionService.enableWorkflowModification).not.toHaveBeenCalled();
      expect(workflowActionService.setNewSharedModel).toHaveBeenCalled();
      expect(workflowActionService.reloadWorkflow).toHaveBeenCalled();
    });

    /** The clamp runs a microtask after the unlock emission (observeOn asap); let that microtask run. */
    const afterTheUnlockingCall = async () => {
      await Promise.resolve();
      await Promise.resolve();
    };

    it("puts the lock back whenever something else unlocks the graph while the page is not in edit mode", async () => {
      // The lock is a root-level flag with writers that know nothing of this page: the execute service
      // unlocks it when a run ends, the computing-unit selector when it finds no run on the chosen
      // unit. A writer merely viewing must stay locked, or the preview's view-result command would
      // write the shared graph without them ever entering edit mode.
      build(formViewWorkflow).ngOnInit();
      const before = workflowActionService.disableWorkflowModification.mock.calls.length;

      h.modificationEnabled.next(true);

      // Not inside the unlocking call: enableWorkflowModification enables undo/redo after it emits and
      // the stream still has other subscribers to reach, so a nested disable would leave them on the
      // stale "true". The clamp waits until that call has finished, then has the last word.
      expect(workflowActionService.disableWorkflowModification.mock.calls.length).toBe(before);
      await afterTheUnlockingCall();
      expect(workflowActionService.disableWorkflowModification.mock.calls.length).toBe(before + 1);
      expect(workflowActionService.enableWorkflowModification).not.toHaveBeenCalled();
    });

    it("ends up unlocked in edit mode once the run has ended, in the execute service's real order", async () => {
      // In edit mode the canvas rule applies unchanged: the graph is unlocked once the run ends. The
      // execute service flips the lock BEFORE it emits the new state; by the time the clamp looks, the
      // state handler has re-applied the rule with the final state, so the unlock stands.
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.executionStateStream.next({ current: { state: ExecutionState.Running } });
      workflowActionService.enableWorkflowModification.mockClear();
      const before = workflowActionService.disableWorkflowModification.mock.calls.length;

      h.modificationEnabled.next(true); // the execute service unlocks first...
      h.executionStateStream.next({ current: { state: ExecutionState.Completed } }); // ...then emits
      await afterTheUnlockingCall();

      expect(workflowActionService.enableWorkflowModification).toHaveBeenCalled();
      expect(workflowActionService.disableWorkflowModification.mock.calls.length).toBe(before);
    });

    it("keeps the graph locked when edit mode is entered mid-run, until the run ends", async () => {
      // The canvas locks the graph while a run is in flight; entering edit mode must not undo that
      // (the live panel and the view-result command would otherwise edit a running workflow). An
      // unlock arriving mid-run is clamped; once the run ends the page unlocks.
      build(formViewWorkflow).ngOnInit();
      h.executionStateStream.next({ current: { state: ExecutionState.Running } });

      component.toggleAuthoring();

      expect(component.authoring).toBe(true);
      expect(workflowActionService.enableWorkflowModification).not.toHaveBeenCalled();
      const before = workflowActionService.disableWorkflowModification.mock.calls.length;
      h.modificationEnabled.next(true); // something unlocks while the run is still in flight
      await afterTheUnlockingCall();
      expect(workflowActionService.disableWorkflowModification.mock.calls.length).toBe(before + 1);
      expect(workflowActionService.enableWorkflowModification).not.toHaveBeenCalled();
      h.executionStateStream.next({ current: { state: ExecutionState.Completed } });
      expect(workflowActionService.enableWorkflowModification).toHaveBeenCalledTimes(1);
    });

    it("closes the step panel on Done while the frame is still an editor, so the editing marker is cleared", () => {
      // The property editor clears the "currently editing" marker only while it acts as an editor;
      // remounting it as a viewer clears nothing. So Done dismisses the panel first, then leaves
      // edit mode, and co-editors stop seeing this session as editing the step.
      build(formViewWorkflow).ngOnInit();
      component.toggleAuthoring();
      component.selectedOperatorId = "op-1";
      h.highlightedIds.push("op-1");
      let authoringWhenDismissed: boolean | undefined;
      workflowActionService.unhighlightOperators.mockImplementationOnce(() => {
        authoringWhenDismissed = component.authoring;
      });

      component.toggleAuthoring();

      expect(workflowActionService.unhighlightOperators).toHaveBeenCalledWith("op-1");
      expect(authoringWhenDismissed).toBe(true);
      expect(component.selectedOperatorId).toBeUndefined();
      expect(component.authoring).toBe(false);
    });

    it("goes back to the list when the workflow cannot be opened", () => {
      build(formViewWorkflow);
      workflowPersistService.retrieveWorkflow.mockReturnValue(throwError(() => new Error("denied")));

      component.ngOnInit();

      expect(h.notificationService.error).toHaveBeenCalled();
      expect(router.navigate).toHaveBeenCalledWith([USER_WORKFLOW]);
    });

    // Write access decides whether a filled-in value writes back and whether the page saves.
    it("has write access for a writable workflow and none for a read-only one", () => {
      build(formViewWorkflow).ngOnInit();
      expect(component.canEdit).toBe(true);

      build({ ...formViewWorkflow, readonly: true }).ngOnInit();
      expect(component.canEdit).toBe(false);
    });
  });

  describe("leaving the page", () => {
    // Both views drive the same singleton services, so the page must release them on the way
    // out or they follow the user to the next page.
    it("releases the shared services on destroy", () => {
      build(formViewWorkflow).ngOnInit();

      component.ngOnDestroy();

      expect(workflowActionService.clearWorkflow).toHaveBeenCalled();
      expect(h.computingUnitStatusService.disconnect).toHaveBeenCalled();
      expect(h.executeWorkflowService.resetExecutionAndWorkers).toHaveBeenCalled();
      expect(h.workflowConsoleService.clearConsoleMessages).toHaveBeenCalled();
      expect(h.workflowResultService.clearResults).toHaveBeenCalled();
    });

    // The switch used to be a full-page navigation, and the browser may keep this document in its
    // back/forward cache. Coming back restores the JavaScript state as it was left and re-runs
    // nothing, so anything torn down on the way out would stay torn down on a page that still
    // looks live (issue #8599). The switch routes now, but leaving the app altogether still
    // unloads, and that is what this covers.
    it("tears nothing down on beforeunload, so a page restored from the cache still works", () => {
      build(formViewWorkflow).ngOnInit();

      component.onBeforeUnload();

      expect(workflowActionService.clearWorkflow).not.toHaveBeenCalled();
      expect(h.computingUnitStatusService.disconnect).not.toHaveBeenCalled();
      expect(h.executeWorkflowService.resetExecutionAndWorkers).not.toHaveBeenCalled();
      expect(h.workflowConsoleService.clearConsoleMessages).not.toHaveBeenCalled();
      expect(h.workflowResultService.clearResults).not.toHaveBeenCalled();
    });

    // Handing the workflow to its own operator canvas is not leaving it. The session below the
    // two views -- the shared document and its room, the computing unit, the running execution --
    // is the same one, and dropping it here would cost the canvas a reconnect for nothing.
    it("keeps the shared services when this workflow's operator canvas takes over", () => {
      build(formViewWorkflow).ngOnInit();
      router.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceCanvasUrl(7) });

      component.ngOnDestroy();

      expect(workflowActionService.clearWorkflow).not.toHaveBeenCalled();
      expect(h.computingUnitStatusService.disconnect).not.toHaveBeenCalled();
      expect(h.executeWorkflowService.resetExecutionAndWorkers).not.toHaveBeenCalled();
      expect(h.workflowConsoleService.clearConsoleMessages).not.toHaveBeenCalled();
      expect(h.workflowResultService.clearResults).not.toHaveBeenCalled();
    });

    // Keyed on the room the document is in, not the metadata's id, so that both views answer the
    // hand-over question the same way for a workflow created in this session (see the canvas).
    it("releases them when the document is in no workflow's room, even bound for this one's canvas", () => {
      build(formViewWorkflow).ngOnInit();
      workflowActionService.getOpenWorkflowId.mockReturnValue(undefined);
      router.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceCanvasUrl(7) });

      component.ngOnDestroy();

      expect(workflowActionService.clearWorkflow).toHaveBeenCalled();
    });

    // The heat-map overlay's view lives in the root-provided wrapper. The editor used to reset it on
    // destroy, which the switch turned into "off again on every switch", after the arriving view had
    // just restored it (#8552). It goes with the metrics now: reset on leaving, kept on a hand-over.
    it("resets the heat-map view on leaving and keeps it on a hand-over", () => {
      const setHeatmapView = workflowActionService.getJointGraphWrapper().setHeatmapView;

      build(formViewWorkflow).ngOnInit();
      router.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceCanvasUrl(7) });
      component.ngOnDestroy();
      expect(setHeatmapView).not.toHaveBeenCalled();

      build(formViewWorkflow).ngOnInit();
      router.getCurrentNavigation.mockReturnValue(null);
      component.ngOnDestroy();
      expect(setHeatmapView).toHaveBeenCalledWith(null);
    });

    // Another workflow's canvas is a different workflow: nothing here belongs to it.
    it("releases them when the destination is a different workflow", () => {
      build(formViewWorkflow).ngOnInit();
      router.getCurrentNavigation.mockReturnValue({ finalUrl: workspaceCanvasUrl(8) });

      component.ngOnDestroy();

      expect(workflowActionService.clearWorkflow).toHaveBeenCalled();
      expect(h.computingUnitStatusService.disconnect).toHaveBeenCalled();
    });
  });

  describe("arriving with the workflow already open", () => {
    // The operator canvas hands this workflow over still live: the same graph, already in the
    // same co-editing room. Loading it again would destroy the document and rejoin the room,
    // which is the whole cost the hand-over exists to avoid.
    beforeEach(() => {
      workflowActionService.hasWorkflowOpen.mockReturnValue(true);
    });

    // The execution-state stream is a plain Subject too, so a page handed a session mid-run hears
    // nothing about the run until it changes state: it showed Run for a workflow that was running,
    // and the lock rule, which reads isRunning, would have let edit mode unlock a graph mid-run.
    it("arrives knowing a run is already in flight", () => {
      h.execution.state = ExecutionState.Running;

      build(formViewWorkflow).ngOnInit();

      expect(component.executionState).toBe(ExecutionState.Running);
    });

    // The backend sends the duration event twice in a whole run, and the old per-view timer sat
    // downstream of it, so a page that mounted in between never received one and never started
    // counting. It reads the service's clock now, which replays where the run has got to.
    it("arrives with the clock the run is already at", () => {
      h.execution.state = ExecutionState.Running;
      h.durationTicks.next(42_000);

      build(formViewWorkflow).ngOnInit();

      expect(component.executionDuration).toBe(42_000);
    });

    // Restoring the state enum alone left the banner off: no transition follows the hand-over, so
    // the subscriber that raises it never runs, and the form showed nothing while the canvas it
    // came from still showed the failure.
    it("arrives showing a failure the retained run already had", () => {
      h.execution.state = ExecutionState.Failed;
      h.execution.errorMessages = [{ message: "boom" }];

      build(formViewWorkflow).ngOnInit();

      expect(component.runError).toContain("boom");
    });

    it("takes what it needs from the open workflow instead of loading it", () => {
      build(formViewWorkflow).ngOnInit();

      expect(workflowPersistService.retrieveWorkflow).not.toHaveBeenCalled();
      expect(workflowActionService.resetAsNewWorkflow).not.toHaveBeenCalled();
      expect(workflowActionService.setNewSharedModel).not.toHaveBeenCalled();
      expect(workflowActionService.reloadWorkflow).not.toHaveBeenCalled();
      expect(component.workflowName).toBe("scGPT");
      expect(component.loading).toBe(false);
    });

    // The results came over with the workflow, so there is nothing to restore.
    it("keeps the results the open workflow has instead of restoring any", () => {
      build(formViewWorkflow).ngOnInit();

      expect(h.resultRestoreService.restoreLatestResults).not.toHaveBeenCalled();
    });

    it("shows it read-only all the same, since editing still belongs to the other view", () => {
      build(formViewWorkflow).ngOnInit();

      expect(workflowActionService.disableWorkflowModification).toHaveBeenCalled();
    });

    // The fields this page reads off the open workflow are its own. Everything else it mounts
    // that shows the workflow -- the computing unit picker under the form, which restores the
    // unit this workflow last ran on -- learns it from a stream that does not replay, and this
    // page never sets the metadata, because what is already open is already right.
    it("re-announces the metadata for the subscribers it has only just mounted", () => {
      const seen: unknown[] = [];
      h.workflowMetaDataChangedStream.subscribe(m => seen.push(m));

      build(formViewWorkflow).ngOnInit();

      expect(seen).toHaveLength(1);
    });
  });

  describe("handing over to the operator canvas", () => {
    it("routes there rather than reloading the page", () => {
      build(formViewWorkflow).ngOnInit();

      (component as any).openCanvasPage();

      expect(router.navigateByUrl).toHaveBeenCalledWith(workspaceCanvasUrl(7));
    });

    // save() runs its callback even for a workflow it declined to save, so this is reachable
    // on a page that never got an id, and there is no canvas to go to.
    it("goes nowhere when the page never got an id", () => {
      build(formViewWorkflow).ngOnInit();
      component.wid = undefined;

      (component as any).openCanvasPage();

      expect(router.navigateByUrl).not.toHaveBeenCalled();
    });
  });

  describe("title bar and saving", () => {
    const enableSave = () => {
      h.userService.isLogin.mockReturnValue(true);
      h.workflowPersistService.isWorkflowPersistEnabled.mockReturnValue(true);
    };

    it("shows the last-saved time from the workflow's metadata", () => {
      build(formViewWorkflow).ngOnInit();

      expect(component.autoSaveState).toBe("Saved at 01/01/2026 00:00:00");
    });

    it("shows no saved state when the workflow has never been saved", () => {
      workflowActionService.getWorkflowMetadata = () => ({ name: "x", lastModifiedTime: undefined });

      build(formViewWorkflow).ngOnInit();

      expect(component.autoSaveState).toBe("");
    });

    it("renames through the workflow action service and saves", () => {
      enableSave();
      build(formViewWorkflow).ngOnInit();
      component.workflowName = "New name";

      component.onRenameWorkflow();

      expect(workflowActionService.setWorkflowName).toHaveBeenCalledWith("New name");
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalled();
    });

    // The title bar is refreshed from one place: a rename or save -- here or by a co-editor --
    // updates the shown name and the saved-at state, so the two views never drift apart. This
    // is also where onRenameWorkflow's normalised name is read back.
    it("follows the workflow metadata: refreshes the name and saved state when it changes", () => {
      vi.useFakeTimers();
      build(formViewWorkflow).ngOnInit();
      component.workflowName = "stale";
      workflowActionService.getWorkflowMetadata = () => ({ name: "Renamed", lastModifiedTime: 1767225600000 });

      h.workflowMetaDataChangedStream.next(undefined);
      vi.runAllTimers();

      expect(component.workflowName).toBe("Renamed");
      expect(component.autoSaveState).toBe("Saved at 01/01/2026 00:00:00");
      vi.useRealTimers();
    });

    it("persists the workflow, filling in a position for every operator", () => {
      enableSave();
      workflowActionService.getWorkflow.mockReturnValue({
        wid: 7,
        content: {
          operators: [{ operatorID: "op-1" }, { operatorID: "op-2" }],
          operatorPositions: { "op-1": { x: 5, y: 6 } },
        },
      });
      build(formViewWorkflow).ngOnInit();

      (component as any).save();

      const saved = workflowPersistService.persistWorkflow.mock.calls.at(-1)[0];
      expect(saved.content.operatorPositions).toEqual({ "op-1": { x: 5, y: 6 }, "op-2": { x: 0, y: 0 } });
    });

    // The graph is read-only here, but a co-editor can still move operators on the canvas; a save
    // must carry those live positions, not revert them to where they sat when this page opened.
    it("saves the live positions, not the load-time snapshot", () => {
      enableSave();
      build({ ...formViewWorkflow, content: { operatorPositions: { "op-1": { x: 1, y: 1 } } } }).ngOnInit();
      // a co-editor has since dragged op-1; the shared graph reflects the new spot
      workflowActionService.getWorkflow.mockReturnValue({
        wid: 7,
        content: { operators: [{ operatorID: "op-1" }], operatorPositions: { "op-1": { x: 9, y: 9 } } },
      });

      (component as any).save();

      const saved = workflowPersistService.persistWorkflow.mock.calls.at(-1)[0];
      expect(saved.content.operatorPositions).toEqual({ "op-1": { x: 9, y: 9 } });
    });

    // The canvas advances "Saved at ..." by feeding the persist response back into the metadata;
    // the form must do the same, or the saved-at state never moves past the moment it opened.
    it("feeds the persist response back into the workflow metadata", () => {
      enableSave();
      build(formViewWorkflow).ngOnInit();
      const updated = { wid: 7, name: "scGPT", lastModifiedTime: 999, content: {} };
      workflowPersistService.persistWorkflow.mockReturnValue(of(updated));

      (component as any).save();

      expect(workflowActionService.setWorkflowMetadata).toHaveBeenCalledWith(updated);
    });

    it("does not save when the user is not logged in", () => {
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();

      (component as any).save();

      expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
    });

    it("does not save when persistence is disabled", () => {
      h.userService.isLogin.mockReturnValue(true);
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();

      (component as any).save();

      expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
    });

    it("does not save when the viewer only has read access", () => {
      h.userService.isLogin.mockReturnValue(true);
      h.workflowPersistService.isWorkflowPersistEnabled.mockReturnValue(true);
      build({ ...formViewWorkflow, readonly: true }).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();

      (component as any).save();

      expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
    });

    it("does not save a workflow that is not the one this page opened", () => {
      enableSave();
      workflowActionService.getWorkflow.mockReturnValue({ wid: 99, content: { operators: [], operatorPositions: {} } });
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();

      (component as any).save();

      expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
    });

    it("reports a failed save so a lost edit is not silent", () => {
      enableSave();
      build(formViewWorkflow).ngOnInit();
      // set after build(): build()'s useWorkflow() resets the persist mock
      workflowPersistService.persistWorkflow.mockReturnValue(throwError(() => new Error("no")));

      (component as any).save();

      expect(h.notificationService.error).toHaveBeenCalled();
    });

    it("saves on any workflow change, debounced", () => {
      vi.useFakeTimers();
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();

      h.workflowChangedStream.next(undefined);
      vi.runAllTimers();

      expect(workflowPersistService.persistWorkflow).toHaveBeenCalled();
      vi.useRealTimers();
    });

    it("saves, then hands over to the operator canvas only once the save has completed", () => {
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      component.openRegularCanvas();

      // The full-page load aborts a request still in flight, so the navigation waits for the save
      // to complete (the persist mock completes synchronously here).
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalled();
      expect(navigate).toHaveBeenCalledTimes(1);
    });

    it("sends the switch's save only after an autosave already in flight, and navigates after both", () => {
      // Two persists in flight at once can land out of order and the older content would win. The
      // queue holds the switch's save until the autosave has completed, snapshots the workflow then,
      // and hands over only once that later save has completed too.
      vi.useFakeTimers();
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      const autosave$ = new Subject<Workflow>();
      const switchSave$ = new Subject<Workflow>();
      workflowPersistService.persistWorkflow.mockReturnValueOnce(autosave$).mockReturnValueOnce(switchSave$);
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      h.workflowChangedStream.next(undefined);
      vi.runAllTimers();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(1); // the autosave, in flight

      component.openRegularCanvas();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(1); // the switch's save waits
      expect(navigate).not.toHaveBeenCalled();

      autosave$.complete();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(2); // now it goes out
      expect(navigate).not.toHaveBeenCalled();

      switchSave$.complete();
      expect(navigate).toHaveBeenCalledTimes(1);
      vi.useRealTimers();
    });

    it("hands over only once a save queued behind the switch's has completed too", () => {
      // The page stays interactive while the switch's save is in flight, so an edit made then gets its
      // own autosave queued behind it. Navigating on the switch's save alone would abort that newer
      // save with the full-page load; the hand-over waits for the queue to drain.
      vi.useFakeTimers();
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      const switchSave$ = new Subject<Workflow>();
      const laterSave$ = new Subject<Workflow>();
      workflowPersistService.persistWorkflow.mockReturnValueOnce(switchSave$).mockReturnValueOnce(laterSave$);
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      component.openRegularCanvas();
      h.workflowChangedStream.next(undefined); // an edit while the switch's save is in flight
      vi.runAllTimers();
      switchSave$.complete();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(2);
      expect(navigate).not.toHaveBeenCalled(); // the later save is still out

      laterSave$.complete();
      expect(navigate).toHaveBeenCalledTimes(1);
      vi.useRealTimers();
    });

    it("flushes an edit still waiting in the autosave debounce before handing over", () => {
      // An edit made after the switch click enters the debounce, not the queue: when the switch's
      // save completes the queue is empty, and navigating then would kill the debounce with the
      // full-page load and lose the edit. The drain flushes it as one more save first.
      vi.useFakeTimers();
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      const switchSave$ = new Subject<Workflow>();
      workflowPersistService.persistWorkflow.mockReturnValueOnce(switchSave$).mockReturnValue(of(formViewWorkflow));
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      component.openRegularCanvas();
      h.workflowChangedStream.next(undefined); // an edit after the click; its debounce has NOT elapsed
      switchSave$.complete(); // the queue drains while that edit still sits in the debounce

      // The flush went out at once (no 5-second wait), and only its completion handed over.
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(2);
      expect(navigate).toHaveBeenCalledTimes(1);
      vi.useRealTimers();
    });

    it("stays on the form when a save queued behind the switch's fails", () => {
      vi.useFakeTimers();
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      const laterSave$ = new Subject<Workflow>();
      workflowPersistService.persistWorkflow.mockReturnValueOnce(of(formViewWorkflow)).mockReturnValueOnce(laterSave$);
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      // The switch's save completes at once, but by then an edit's autosave is already queued: without
      // the queued edit the switch would have navigated here.
      h.workflowChangedStream.next(undefined);
      vi.runAllTimers();
      component.openRegularCanvas();
      // (the autosave, first in the queue, was the synchronous one; the switch's save is the later$)
      laterSave$.error(new Error("nope"));

      expect(navigate).not.toHaveBeenCalled();
      expect(h.notificationService.error).toHaveBeenCalledWith(
        "Could not save. Your latest changes are not stored yet."
      );
      vi.useRealTimers();
    });

    it("keeps saving after a failed save: the queue does not stop, and only that save reports", () => {
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      workflowPersistService.persistWorkflow
        .mockReturnValueOnce(throwError(() => new Error("nope")))
        .mockReturnValueOnce(of(formViewWorkflow));
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      component.onRenameWorkflow(); // a save that fails
      component.openRegularCanvas(); // the next one still goes out, and completes

      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(2);
      expect(h.notificationService.error).toHaveBeenCalledTimes(1);
      expect(navigate).toHaveBeenCalledTimes(1);
    });

    it("stays on the form and reports it when the save before the switch fails", () => {
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockReturnValue(throwError(() => new Error("nope")));
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      component.openRegularCanvas();

      expect(navigate).not.toHaveBeenCalled();
      expect(h.notificationService.error).toHaveBeenCalledWith(
        "Could not save. Your latest changes are not stored yet."
      );
    });

    it("hands a reader with nothing to save straight over to the canvas", () => {
      build({ ...formViewWorkflow, readonly: true }).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      const navigate = vi.spyOn(component as any, "openCanvasPage").mockImplementation(() => {});

      component.openRegularCanvas();

      expect(workflowPersistService.persistWorkflow).not.toHaveBeenCalled();
      expect(navigate).toHaveBeenCalledTimes(1);
    });

    it("saves once more on the way out", () => {
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();

      component.ngOnDestroy();

      expect(workflowPersistService.persistWorkflow).toHaveBeenCalled();
    });

    it("sends the final save behind an autosave still in flight, after the page is gone", () => {
      // The queue outlives the component: the save on the way out waits for the autosave already on
      // its way, so the older snapshot can never commit after the final one. The snapshot is taken
      // when the save is asked for, before ngOnDestroy clears the graph.
      vi.useFakeTimers();
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockClear();
      const autosave$ = new Subject<Workflow>();
      workflowPersistService.persistWorkflow.mockReturnValueOnce(autosave$).mockReturnValueOnce(of(formViewWorkflow));
      h.workflowChangedStream.next(undefined);
      vi.runAllTimers();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(1); // the autosave, in flight

      // What the graph holds as the page goes: ngOnDestroy clears it right after asking for the final
      // save, so the save must carry the snapshot taken before that, not what the graph holds later.
      const content = { operators: [], operatorPositions: {} };
      workflowActionService.getWorkflow.mockReturnValue({ wid: 7, name: "as left", content });
      workflowActionService.clearWorkflow.mockImplementation(() =>
        workflowActionService.getWorkflow.mockReturnValue({ wid: 7, name: "cleared", content })
      );
      component.ngOnDestroy();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(1); // the final save waits
      workflowActionService.setWorkflowMetadata.mockClear();

      autosave$.next({ ...formViewWorkflow, wid: 7 } as any);
      autosave$.complete();
      expect(workflowPersistService.persistWorkflow).toHaveBeenCalledTimes(2); // now it goes out
      expect(workflowPersistService.persistWorkflow.mock.calls.at(-1)[0].name).toBe("as left");
      // Responses landing after the page is gone repaint nothing and do not refill the cleared graph.
      expect(workflowActionService.setWorkflowMetadata).not.toHaveBeenCalled();
      vi.useRealTimers();
    });

    it("reports a failed save on the way out instead of throwing", () => {
      // The final save goes through the queue like any other, so its failure is reported the same
      // way: the notification fires, and nothing is thrown out of ngOnDestroy.
      enableSave();
      build(formViewWorkflow).ngOnInit();
      workflowPersistService.persistWorkflow.mockReturnValue(throwError(() => new Error("nope")));

      expect(() => component.ngOnDestroy()).not.toThrow();

      expect(h.notificationService.error).toHaveBeenCalledWith(
        "Could not save. Your latest changes are not stored yet."
      );
    });

    it("measures the name field after load, and no-ops when it is not in the DOM", () => {
      vi.useFakeTimers();
      const query = vi.spyOn(h.host.nativeElement, "querySelector");
      build(formViewWorkflow).ngOnInit();

      vi.runAllTimers();

      expect(query).toHaveBeenCalledWith("input.wf-name");
      vi.useRealTimers();
    });

    it("stops a deferred name measurement once the page is gone", () => {
      vi.useFakeTimers();
      build(formViewWorkflow).ngOnInit();
      const query = vi.spyOn(h.host.nativeElement, "querySelector");
      component.ngOnDestroy();

      vi.runAllTimers();

      expect(query).not.toHaveBeenCalled();
      vi.useRealTimers();
    });
  });

  // JointJS measures the paper once, when the editor is created. Creating it in the same pass
  // that uncollapses the strip races the browser's layout, and losing that race draws links up
  // and over the boxes -- so the strip opens first, and the canvas is built a frame later.
  describe("the workflow preview", () => {
    const frame = () => new Promise(r => requestAnimationFrame(() => r(null)));

    it("opens the strip but does not build the canvas in the same pass", () => {
      build(formViewWorkflow).ngOnInit();

      component.toggleWorkflow();

      expect(component.workflowOpen).toBe(true);
      expect(component.workflowEverOpened).toBe(false);
    });

    it("builds the canvas a frame after the strip opens, then centres it", async () => {
      build(formViewWorkflow).ngOnInit();

      component.toggleWorkflow();
      await frame();
      expect(component.workflowEverOpened).toBe(true);

      await frame();
      expect(h.triggerCenterEvent).toHaveBeenCalled();
    });

    it("closes the strip again without rebuilding the canvas", () => {
      build(formViewWorkflow).ngOnInit();
      component.toggleWorkflow();

      component.toggleWorkflow();

      expect(component.workflowOpen).toBe(false);
    });

    // Opening then immediately collapsing must not build the children into a hidden (0-sized)
    // strip -- the mini-map has no resize observer and would be stuck blank on the next open.
    it("does not build the canvas if the strip is collapsed again before the frame", async () => {
      build(formViewWorkflow).ngOnInit();

      component.toggleWorkflow(); // open -> schedules the deferred build
      component.toggleWorkflow(); // collapse again in the same tick, before the frame
      await frame();

      expect(component.workflowEverOpened).toBe(false);
    });

    // Leaving for the dashboard is an ordinary in-app navigation, so a reader can walk out in the
    // frame between opening the strip and the canvas being built; that deferred build must not run
    // on a page that is gone (detectChanges would throw on a destroyed view).
    it("does not build the canvas for a page that has been left", async () => {
      build(formViewWorkflow).ngOnInit();

      component.toggleWorkflow();
      component.ngOnDestroy();
      await frame();

      expect(component.workflowEverOpened).toBe(false);
    });
  });

  // The heart of this slice: turn each exposed binding into its operator's own formly field, and
  // write a filled-in value straight back to the operator.
  describe("the exposed inputs", () => {
    // Put op-1 on the graph and expose one of its properties, then read the config.
    const renderOne = (id: string, extra: any = {}) => {
      h.hasOperatorIds.add("op-1");
      formBindingService.resolveFields.mockReturnValue([resolved(id, id, extra)]);
      (component as any).readConfig();
    };

    it("renders a healthy input as a real formly field keyed by its property, as the panel does", () => {
      build(formViewWorkflow).ngOnInit();

      renderOne("n_hvg");

      expect(component.rendered).toHaveLength(1);
      // The property's own key, not the binding's: a widget that reaches itself or a sibling by key
      // (the HuggingFace picker resetting `modelId` on a task change) finds the same keys here.
      expect(component.rendered[0].fields[0].key).toBe("n_hvg");
    });

    // The operator an input belongs to rides on its field: a shared widget that needs it (the
    // ui-udf-parameters renderer, adding a declared parameter to the operator's code) reads it
    // there, since nothing is highlighted on the form; the same mark tells it which host it is on.
    it("marks every field with the operator it belongs to", () => {
      build(formViewWorkflow).ngOnInit();

      renderOne("n_hvg");

      const card = component.rendered[0];
      expect((card.fields[0].props as any).operatorID).toBe(card.resolved.binding.operatorID);
    });

    // A Python UDF's code declares its UI parameters; the parser announces them and the step
    // panel's frame writes them for the operator it shows live. A parameter added from a card
    // changes the code with the panel closed or on another step, so the form is the writer then.
    describe("UI parameters a Python UDF's code declares", () => {
      const declared = [{ attribute: { attributeName: "n", attributeType: "integer" }, value: "3" }];
      const announce = () => h.uiParametersChanged.next({ operatorId: "op-1", parameters: declared });

      /** Render one card for an operator's `uiParameters`, the card the declaration shows up on. */
      const renderParameterCard = (operatorID = "op-1", value: unknown = "seed") => {
        h.formlyJsonschema.toFieldConfig = () => ({
          fieldGroup: [{ key: "uiParameters", props: { label: "Parameters" } }],
        });
        h.hasOperatorIds.add(operatorID);
        formBindingService.resolveFields.mockReturnValue([
          resolved("uiParameters", "Parameters", {
            binding: { id: "uiParameters", operatorID, propertyKey: "uiParameters", displayName: "Parameters" },
            value,
          }),
        ]);
        (component as any).readConfig();
      };

      beforeEach(() => {
        h.hasOperatorIds.add("op-1");
        h.graphOperators.push({
          operatorID: "op-1",
          operatorType: "PythonUDFV2",
          operatorProperties: { code: "x", uiParameters: [] },
        });
        h.graphOperators.push({
          operatorID: "op-2",
          operatorType: "PythonUDFV2",
          operatorProperties: { code: "y", uiParameters: [] },
        });
      });

      it("writes them onto the operator for a writer, when the step panel is not editing that step", () => {
        build(formViewWorkflow).ngOnInit();

        announce();

        expect(h.workflowActionService.setOperatorProperty).toHaveBeenCalledWith("op-1", {
          code: "x",
          uiParameters: declared,
        });
      });

      it("writes them when the panel shows that step read-only, since the frame does not then", () => {
        build(formViewWorkflow).ngOnInit();
        component.selectedOperatorId = "op-1";
        vi.spyOn(component, "panelLive", "get").mockReturnValue(false);

        announce();

        expect(h.workflowActionService.setOperatorProperty).toHaveBeenCalledTimes(1);
      });

      it("writes nothing for a reader", () => {
        build({ ...formViewWorkflow, readonly: true }).ngOnInit();

        announce();

        expect(h.workflowActionService.setOperatorProperty).not.toHaveBeenCalled();
      });

      it("writes nothing for an operator that is gone", () => {
        build(formViewWorkflow).ngOnInit();
        h.hasOperatorIds.delete("op-1");

        announce();

        expect(h.workflowActionService.setOperatorProperty).not.toHaveBeenCalled();
      });

      // The card showing the parameters would otherwise keep its old rows until the compilation
      // result rebuilds it, and a value typed into it meanwhile would go back with the old rows,
      // dropping the one just declared. The rebuild waits for the tick to end: the step panel's
      // frame, subscribed after this page, writes after this page's handler has run.
      it("rebuilds the cards after the current tick once the parameters are written, when a card shows that step's parameters", () => {
        vi.useFakeTimers();
        build(formViewWorkflow).ngOnInit();
        renderParameterCard();
        expect(component.rendered).toHaveLength(1);
        const order: string[] = [];
        h.uiParametersChanged.subscribe(() => order.push("frame wrote"));
        const readConfig = vi.spyOn(component as any, "readConfig").mockImplementation(() => order.push("rebuilt"));

        announce();
        expect(order).toEqual(["frame wrote"]);
        vi.runAllTimers();

        expect(order).toEqual(["frame wrote", "rebuilt"]);
        expect(readConfig).toHaveBeenCalledTimes(1);
        vi.useRealTimers();
      });

      // What the rebuild is for: it goes through buildForm, which announces on formsRebuilt -- that
      // cuts off the cards built with the old rows, whose write-back would otherwise put them back
      // -- and the card ends up holding the declared rows, so a value typed into it next writes
      // them back rather than the list it was built with.
      it("rebuilds through buildForm, so the old cards are cut off and the card holds the newly declared rows", () => {
        vi.useFakeTimers();
        build(formViewWorkflow).ngOnInit();
        renderParameterCard();
        expect(component.rendered[0].model["uiParameters"]).toBe("seed");
        const cutOff = vi.fn();
        (component as any).formsRebuilt.subscribe(cutOff);
        // The operator now has the declared rows, so this is what the next resolve reads back.
        formBindingService.resolveFields.mockReturnValue([
          resolved("uiParameters", "Parameters", {
            binding: { id: "uiParameters", operatorID: "op-1", propertyKey: "uiParameters", displayName: "Parameters" },
            value: declared,
          }),
        ]);

        announce();
        vi.runAllTimers();

        expect(cutOff).toHaveBeenCalled();
        expect(component.rendered[0].model["uiParameters"]).toEqual(declared);
        vi.useRealTimers();
      });

      // The frame is the writer for the step it shows live (the same write twice is churn), and the
      // card still has to follow the rows the frame wrote.
      it("leaves the write to the step panel's frame while it shows that step live, and still rebuilds the card", () => {
        vi.useFakeTimers();
        build(formViewWorkflow).ngOnInit();
        renderParameterCard();
        component.selectedOperatorId = "op-1";
        vi.spyOn(component, "panelLive", "get").mockReturnValue(true);
        const readConfig = vi.spyOn(component as any, "readConfig");

        announce();
        vi.runAllTimers();

        expect(h.workflowActionService.setOperatorProperty).not.toHaveBeenCalled();
        expect(readConfig).toHaveBeenCalledTimes(1);
        vi.useRealTimers();
      });

      // Held while the reader is typing, like every other rebuild here: a half-entered value under
      // the cursor is not thrown away, and the hold is given back when the focus leaves.
      it("holds the rebuild while the reader is typing, and runs it once the focus leaves", () => {
        vi.useFakeTimers();
        build(formViewWorkflow).ngOnInit();
        renderParameterCard();
        const typing = vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
        const readConfig = vi.spyOn(component as any, "readConfig");

        announce();
        vi.runAllTimers();
        expect(readConfig).not.toHaveBeenCalled();

        typing.mockReturnValue(false);
        component.onFocusOut();
        vi.runAllTimers();

        expect(readConfig).toHaveBeenCalledTimes(1);
        vi.useRealTimers();
      });

      it("leaves the cards alone when none shows that step's parameters: another input, or another step's", () => {
        vi.useFakeTimers();
        build(formViewWorkflow).ngOnInit();
        renderOne("n_hvg");
        const readConfig = vi.spyOn(component as any, "readConfig");

        announce();
        vi.runAllTimers();
        expect(readConfig).not.toHaveBeenCalled();

        renderParameterCard("op-2");
        expect(component.rendered).toHaveLength(1);
        readConfig.mockClear();
        announce();
        vi.runAllTimers();
        expect(readConfig).not.toHaveBeenCalled();
        vi.useRealTimers();
      });
    });

    it("renders nothing for an input whose operator is no longer on the graph", () => {
      build(formViewWorkflow).ngOnInit();
      // op-1 deliberately not added to the graph.
      formBindingService.resolveFields.mockReturnValue([resolved("n_hvg", "Genes")]);

      (component as any).readConfig();

      expect(component.rendered).toHaveLength(0);
    });

    it("skips an exposed property that has no matching schema field", () => {
      build(formViewWorkflow).ngOnInit();

      renderOne("nonesuch");

      expect(component.rendered).toHaveLength(0);
    });

    it("leaves broken inputs out of what a reader sees", () => {
      build(formViewWorkflow).ngOnInit();
      h.hasOperatorIds.add("op-1");
      formBindingService.resolveFields.mockReturnValue([
        resolved("n_hvg", "Genes"),
        resolved("gone", "Gone", { brokenReason: "the step it belonged to was removed" }),
      ]);

      (component as any).readConfig();

      expect(component.visibleFields).toHaveLength(1);
      expect(component.rendered).toHaveLength(1);
    });

    it("gives an exposed property its custom widget instead of a text box", () => {
      build(formViewWorkflow).ngOnInit();

      renderOne("datasetVersionPath");

      expect(component.rendered[0].fields[0].type).toBe("datasetversionselector");
    });

    it("uses the operator type to pick a widget (the HuggingFace model picker)", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorType: "HuggingFace" });

      renderOne("modelId");

      expect(component.rendered[0].fields[0].type).toBe("huggingface");
    });

    // Projection's column list is the drag-reorder widget on the canvas; the form renders the same
    // widget, with its drag, rather than falling back to a plain list (#8761).
    it("renders Projection's attributes through the drag-reorder widget, as the canvas does", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorType: "Projection" });
      (component as any).formlyJsonschema = {
        toFieldConfig: (_schema: any, opts: any) => ({
          fieldGroup: [{ key: "attributes", type: "array", props: { label: "Attributes" } }].map(opts.map),
        }),
      };

      renderOne("attributes");

      expect(component.rendered[0].fields[0].type).toBe("repeat-section-dnd");
    });

    it("renders a file property through its own picker type", () => {
      build(formViewWorkflow).ngOnInit();

      renderOne("fileName");

      expect(component.rendered[0].fields[0].type).toBe("inputautocomplete");
    });

    it("seeds the field model with the operator's other properties, as controls too, like the panel", () => {
      build(formViewWorkflow).ngOnInit();
      h.hasOperatorIds.add("op-1");
      // A HuggingFace operator whose model picker (modelId) needs the sibling `task` to work.
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { task: "image-classification", modelId: "seed" },
      });
      formBindingService.resolveFields.mockReturnValue([resolved("modelId", "Model")]);

      (component as any).readConfig();

      const card = component.rendered[0];
      // The sibling context is present (so the widget reads the right task) ...
      expect(card.model.task).toBe("image-classification");
      // ... alongside this input's own value, under the property's own key, as on the panel.
      expect(card.model["modelId"]).toBe("seed");
      // The siblings ride along as controls too, so the widget finds `task` on the card's form the
      // way it finds it on the panel's.
      expect(card.form.get("task")?.value).toBe("image-classification");
    });

    // A widget may change a sibling the way it does on the panel (the HuggingFace picker writes
    // `task` and resets the task-scoped fields on a task change); the card writes it back with the
    // bound value, as one edit, the way the panel does.
    it("writes back a sibling a widget changed, along with the bound value", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { task: "image-classification", modelId: "seed" },
      });
      renderOne("modelId");
      const card = component.rendered[0];
      vi.useFakeTimers();

      // The widget's task change, as it makes it: the sibling through its control, its own value
      // reset in the model (a dirtied control, so the blank is an edit, not formly's build default).
      card.form.get("task")!.setValue("text-generation");
      card.model["modelId"] = "";
      card.form.markAsDirty();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).toHaveBeenCalledWith("op-1", { task: "text-generation", modelId: "" });
    });

    // The patch is what this card changed since it was built, not every difference from the
    // operator as it is now: a sibling someone else changed in the meantime is not this card's to
    // send back, or the older value would land on top of the newer one (Copilot on #8839).
    it("writes only what this card changed, leaving a sibling someone else changed alone", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { task: "image-classification", modelId: "seed" },
      });
      renderOne("modelId");
      const card = component.rendered[0];
      vi.useFakeTimers();

      // The canvas, a co-editor or another card changes the sibling after this card was built.
      h.graphOperators[0].operatorProperties = { task: "text-generation", modelId: "seed" };
      // This card changes only its own value.
      card.model["modelId"] = "gpt2";
      card.form.markAsDirty();
      card.form.get("task")!.updateValueAndValidity();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).toHaveBeenCalledWith("op-1", { modelId: "gpt2" });
    });

    it("advances its baseline after a write, so a second edit sends only the second change", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { task: "image-classification", modelId: "seed" },
      });
      renderOne("modelId");
      const card = component.rendered[0];
      vi.useFakeTimers();

      card.form.get("task")!.setValue("text-generation");
      card.form.markAsDirty();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      expect(formBindingService.writeProperties).toHaveBeenLastCalledWith("op-1", { task: "text-generation" });

      card.model["modelId"] = "gpt2";
      card.form.get("task")!.updateValueAndValidity();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      // The task it already wrote is not sent again.
      expect(formBindingService.writeProperties).toHaveBeenLastCalledWith("op-1", { modelId: "gpt2" });
      expect(formBindingService.writeProperties).toHaveBeenCalledTimes(2);
    });

    // The schema may declare a property the operator has no value for yet; the widget still finds a
    // control for it, empty, and nothing is written for it unless something changes it.
    it("gives a schema property without a value an empty control, and leaves it out of a write-back", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { task: "image-classification", modelId: "seed" },
      });
      (component as any).dynamicSchemaService = {
        getDynamicSchema: () => ({ jsonSchema: { properties: { modelId: {}, task: {}, hfApiToken: {} } } }),
      };
      renderOne("modelId");
      const card = component.rendered[0];
      expect(card.form.get("hfApiToken")?.value).toBeNull();
      vi.useFakeTimers();

      card.form.get("task")!.setValue("text-generation");
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).toHaveBeenCalledWith("op-1", { task: "text-generation" });
    });

    it("lands a sibling control's change in the model, which is what is written back", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { task: "image-classification", modelId: "seed" },
      });
      renderOne("modelId");
      const card = component.rendered[0];

      card.form.get("task")!.setValue("text-generation");

      expect(card.model.task).toBe("text-generation");
    });

    it("writes nothing when a sibling control re-emits an unchanged value", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { task: "image-classification", modelId: "seed" },
      });
      renderOne("modelId");
      const card = component.rendered[0];
      vi.useFakeTimers();

      card.form.get("task")!.setValue("image-classification");
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).not.toHaveBeenCalled();
    });

    it("prefers the per-instance schema, falling back to the static one when it is unavailable", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorType: "X" });
      (component as any).dynamicSchemaService = {
        getDynamicSchema: () => {
          throw new Error("no dynamic schema");
        },
      };
      (component as any).operatorMetadataService = {
        getOperatorSchema: () => ({ jsonSchema: { properties: { n_hvg: {} } } }),
      };

      renderOne("n_hvg");

      expect(component.rendered).toHaveLength(1);
    });

    it("renders nothing when neither the per-instance nor the static schema is available", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorType: "X" });
      (component as any).dynamicSchemaService = {
        getDynamicSchema: () => {
          throw new Error("no dynamic schema");
        },
      };
      (component as any).operatorMetadataService = {
        getOperatorSchema: () => {
          throw new Error("no static schema");
        },
      };

      renderOne("n_hvg");

      expect(component.rendered).toHaveLength(0);
    });

    it("identifies a rendered card by its binding id", () => {
      build(formViewWorkflow);

      const key = component.trackByRendered(0, { resolved: { binding: { id: "b-1" } } } as any);

      expect(key).toBe("b-1");
    });

    it("locks the inputs for a read-only viewer", () => {
      build({ ...formViewWorkflow, readonly: true }).ngOnInit();

      renderOne("n_hvg");

      expect(component.canEdit).toBe(false);
      // The field carries props.disabled, which is what actually disables the control formly builds
      // (a form.disable() on the still-empty group does not, and does not persist). It cascades to
      // a nested property's sub-fields.
      expect((component.rendered[0].fields[0].props as any).disabled).toBe(true);
    });

    it("writes a dirtied value back to the operator", () => {
      build(formViewWorkflow).ngOnInit();
      renderOne("n_hvg");
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      vi.useFakeTimers();

      card.model[key] = "typed";
      card.form.addControl(key, new FormControl("typed"));
      card.form.markAsDirty();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).toHaveBeenCalled();
    });

    it("keeps a still-set value when a control emits an absent value before an edit", () => {
      build(formViewWorkflow).ngOnInit();
      formBindingService.readValue.mockReturnValue("seed");
      renderOne("n_hvg");
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      vi.useFakeTimers();

      card.model[key] = undefined;
      card.form.addControl(key, new FormControl(null));
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).not.toHaveBeenCalled();
    });

    it("ignores an unchanged form emission", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorProperties: { n_hvg: "seed" } });
      renderOne("n_hvg");
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      vi.useFakeTimers();

      card.model[key] = "seed";
      card.form.addControl(key, new FormControl("seed"));
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).not.toHaveBeenCalled();
    });

    it("keeps a still-set value when formly emits a blank before an edit", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorProperties: { n_hvg: "seed" } });
      renderOne("n_hvg");
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      vi.useFakeTimers();

      card.model[key] = "";
      card.form.addControl(key, new FormControl(""));
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).not.toHaveBeenCalled();
    });

    // formly fills a blank for a string the operator never had; writing that back on every build
    // put an empty property on the operator that the canvas's own form had left out.
    it("writes nothing when formly's blank meets a property the operator never had", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorProperties: { other: 1 } });
      renderOne("n_hvg");
      const card = component.rendered[0];
      vi.useFakeTimers();

      card.model["n_hvg"] = "";
      card.form.addControl("n_hvg", new FormControl(""));
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).not.toHaveBeenCalled();
    });

    // A widget clearing a task-scoped sibling the operator never had writes a blank where there was
    // nothing: to an operator those are the same, so nothing is sent.
    it("takes a blank for a property the operator never had as no change", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { modelId: "seed", task: "image-classification" },
      });
      renderOne("modelId");
      const card = component.rendered[0];
      vi.useFakeTimers();

      card.model["promptColumn"] = "";
      card.form.get("task")!.updateValueAndValidity();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).not.toHaveBeenCalled();
    });

    it("refreshes the card's snapshot after a write-back", () => {
      build(formViewWorkflow).ngOnInit();
      renderOne("n_hvg");
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      // The re-read after a write returns the new value on the same binding.
      formBindingService.resolveFields.mockReturnValue([resolved("n_hvg", "n_hvg", { value: "typed" })]);
      vi.useFakeTimers();

      card.model[key] = "typed";
      card.form.addControl(key, new FormControl("typed"));
      card.form.markAsDirty();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(component.rendered[0].resolved.value).toBe("typed");
    });

    it("leaves the card unchanged when the re-read no longer carries the binding", () => {
      build(formViewWorkflow).ngOnInit();
      renderOne("n_hvg");
      const card = component.rendered[0];
      const before = card.resolved;
      const key = card.resolved.binding.propertyKey;
      // The write succeeds, but the following resolve returns nothing for this binding.
      formBindingService.resolveFields.mockReturnValue([]);
      vi.useFakeTimers();

      card.model[key] = "typed";
      card.form.addControl(key, new FormControl("typed"));
      card.form.markAsDirty();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).toHaveBeenCalled();
      expect(component.rendered[0].resolved).toBe(before);
    });

    it("labels an unnamed input by its schema title, not the raw key", () => {
      build(formViewWorkflow).ngOnInit();
      h.hasOperatorIds.add("op-1");
      formBindingService.resolveFields.mockReturnValue([
        resolved("n_hvg", "", {
          binding: { id: "b", operatorID: "op-1", propertyKey: "n_hvg", displayName: "" } as any,
        }),
      ]);

      (component as any).readConfig();

      // The schema's own title ("N"), not "n_hvg".
      expect((component.rendered[0].fields[0].props as any).label).toBe("N");
    });
  });

  // A nested (object) or repeated (array) property carries sub-fields; the author can rename and
  // hide each one, and the schema's own per-field notes are dropped so only the author's help text
  // guides a reader. Overrides are keyed by field path, array indices dropped.
  describe("nested and array sub-fields", () => {
    // Expose one property of op-1 with the given binding, then read the config.
    const expose = (bindingExtra: any) => {
      h.hasOperatorIds.add("op-1");
      formBindingService.resolveFields.mockReturnValue([resolved("x", "x", { binding: bindingExtra })]);
      (component as any).readConfig();
      return component.rendered[0].fields[0] as any;
    };

    // The shared array widget prints its label at the bottom beside its add button, so a repeated
    // input's title would sit above the rows in edit mode and jump below them on Done. A reader gets
    // the same static title above instead, and the widget's own label is blanked.
    it("gives a repeated input its title above in reader mode, not the array widget's bottom label", () => {
      build(formViewWorkflow).ngOnInit();
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          {
            key: "predicates",
            type: "array",
            props: { label: "Predicates" },
            fieldArray: () => ({ fieldGroup: [{ key: "alias", props: { label: "Alias" } }] }),
          },
        ],
      });

      const field = expose({ id: "p", operatorID: "op-1", propertyKey: "predicates", displayName: "Predicate" });

      expect(field.wrappers).toContain("editable-label-wrapper");
      expect(field.props.authoring).toBe(false);
      expect(field.props.authorName).toBe("Predicate");
      expect(field.props.schemaLabel).toBe("Predicates");
      expect(field.props.label).toBe("");
    });

    it("leaves a scalar input's label to formly in reader mode", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({ id: "n", operatorID: "op-1", propertyKey: "n_hvg", displayName: "How many" });

      // Above the control already, with formly's required marker; nothing to wrap.
      expect(field.wrappers ?? []).not.toContain("editable-label-wrapper");
      expect(field.props.label).toBe("How many");
    });

    it("renames and hides an overridden sub-field of an object property", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({
        id: "n",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { sub: { displayName: "Renamed sub", hidden: true } },
      });

      const sub = field.fieldGroup[0];
      expect(sub.key).toBe("sub");
      expect(sub.props.label).toBe("Renamed sub");
      // Published on the input's own field as well, for a widget that draws its own headers rather
      // than going through formly's wrapper (ui-udf-parameters); see sub-field-view.
      expect(field.props.subFieldView.sub).toEqual({ label: "Renamed sub", shown: false });
      expect(sub.hide).toBe(true);
      // Hidden must not strip the value: formly's resetFieldOnHide default would otherwise clear it
      // from the model on render, and the card writes the whole nested object back -- deleting the
      // author's pinned value. resetOnHide=false keeps it.
      expect(sub.resetOnHide).toBe(false);
    });

    it("renames a sub-field that formly built without any props", () => {
      build(formViewWorkflow).ngOnInit();
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [{ key: "nested", fieldGroup: [{ key: "sub" }] }],
      });

      const field = expose({
        id: "n",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { sub: { displayName: "Renamed sub" } },
      });

      const sub = field.fieldGroup[0];
      expect(sub.props.label).toBe("Renamed sub");
      expect(field.props.subFieldView.sub).toEqual({ label: "Renamed sub", shown: true });
    });

    // The name box writes into the published view so a widget drawing its own headers follows the
    // typing. A wrapper left over from before a rebuild names a path the current view has never
    // heard of; it must not plant an entry no walk produced.
    it("ignores a rename for a sub-field path the published view does not carry", () => {
      build(formViewWorkflow).ngOnInit();
      const field = expose({
        id: "n",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { sub: { displayName: "Renamed sub" } },
      });

      expect(() => (component as any).onSubFieldNamed("n", "gone", "Whatever")).not.toThrow();

      expect(field.props.subFieldView.gone).toBeUndefined();
      expect(field.props.subFieldView.sub).toEqual({ label: "Renamed sub", shown: true });
    });

    // The name box writes on every keystroke, into the object the field already carries, so a widget
    // drawing its own headers follows the typing without the rebuild a rename deliberately avoids.
    it("writes a name being typed into the published view, on the field itself", () => {
      build(formViewWorkflow).ngOnInit();
      const field = expose({
        id: "n",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { sub: { displayName: "Renamed sub" } },
      });
      const published = field.props.subFieldView;

      (component as any).onSubFieldNamed("n", "sub", "Threshold");

      expect(published.sub).toEqual({ label: "Threshold", shown: true });
      expect(field.props.subFieldView).toBe(published);

      // Emptied, the override goes; the widget falls back to the name it would have drawn itself.
      (component as any).onSubFieldNamed("n", "sub", "");
      expect(published.sub.label).toBe("");
    });

    // An author keeps a hidden sub-field on screen, to bring it back; only a reader loses sight of
    // it. A widget drawing its own headers has to be told the same thing.
    it("tells an author a hidden sub-field is still in view, and a reader that it is not", () => {
      build(formViewWorkflow).ngOnInit();
      const binding = {
        id: "n",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { sub: { hidden: true } },
      };

      expect(expose(binding).props.subFieldView.sub.shown).toBe(false);

      component.authoring = true;
      expect(expose(binding).props.subFieldView.sub.shown).toBe(true);
    });

    // Only the author's name is published. A widget drawing its own chrome has a heading of its own
    // for the part (the parameter table's "Type"), which it keeps rather than printing the schema's.
    it("publishes no name for a sub-field the author did not rename", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({
        id: "n",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { sub: { hidden: true } },
      });

      expect(field.props.subFieldView.sub).toEqual({ label: "", shown: false });
    });

    it("renames and hides an overridden sub-field of a repeated section, per row", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({
        id: "p",
        operatorID: "op-1",
        propertyKey: "predicates",
        displayName: "Predicates",
        overrides: { alias: { displayName: "Renamed", hidden: true } },
      });

      // Formly builds a repeated section's rows on demand; invoke the wrapped builder so the walk
      // decorates the row's sub-fields (every row formly ever makes comes out decorated).
      const row = field.fieldArray({});
      const alias = row.fieldGroup[0];
      expect(alias.key).toBe("alias");
      expect(alias.props.label).toBe("Renamed");
      expect(alias.hide).toBe(true);
      expect(alias.resetOnHide).toBe(false);
    });

    it("while authoring, gives a repeated section's controls to its first row only; later rows follow", () => {
      // Every row shares one override, so a name box and an eye on each row would be that many copies
      // of one control, none following the others. The first row carries the controls; later rows
      // show the same name and hidden state statically and follow the first row's edits at once.
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          {
            key: "predicates",
            type: "array",
            props: { label: "Predicates" },
            fieldArray: () => ({ fieldGroup: [{ key: "alias", props: { label: "Alias" } }] }),
          },
        ],
      });

      const field = expose({
        id: "p",
        operatorID: "op-1",
        propertyKey: "predicates",
        displayName: "Predicates",
        overrides: { alias: { displayName: "Renamed", hidden: true } },
      });
      const first = field.fieldArray({}).fieldGroup[0];
      const second = field.fieldArray({}).fieldGroup[0];

      expect(first.props.authoring).toBe(true);
      expect(first.props.renameField).toBeTypeOf("function");
      expect(first.props.setFieldHidden).toBeTypeOf("function");
      expect(second.props.authoring).toBe(false); // static: no box, no eye
      expect(second.props.renameField).toBeUndefined();
      expect(second.props.authorName).toBe("Renamed");
      expect(second.props.authorHidden).toBe(true);

      first.props.renameField("New alias");
      first.props.setFieldHidden(false);
      expect(second.props.authorName).toBe("New alias");
      expect(second.props.authorHidden).toBe(false);

      // A rebuild replaces the rows: the old followers go with them and the new rows register anew,
      // so an edit on the rebuilt first row reaches the rebuilt rows, not the stale ones.
      const rebuilt = expose({
        id: "p",
        operatorID: "op-1",
        propertyKey: "predicates",
        displayName: "Predicates",
        overrides: { alias: { displayName: "Renamed", hidden: true } },
      });
      const rebuiltFirst = rebuilt.fieldArray({}).fieldGroup[0];
      const rebuiltSecond = rebuilt.fieldArray({}).fieldGroup[0];
      rebuiltFirst.props.renameField("Again");
      expect(rebuiltSecond.props.authorName).toBe("Again");
      expect(second.props.authorName).toBe("New alias");
    });

    // A section whose widget tells its rows apart (the UDF parameters table, by parameter name) may
    // give each row its own name and eye; the form stores those under `<section path>[<row id>]`
    // and leaves a reader for them on the section, since the rows exist only once formly built them.
    it("leaves a per-row override reader on a repeated section: authoring writes the row's own path", () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          {
            key: "parameters",
            type: "array",
            props: { label: "Parameters" },
            fieldArray: () => ({ fieldGroup: [{ key: "value", props: { label: "Value" } }] }),
          },
        ],
      });

      const field = expose({
        id: "p",
        operatorID: "op-1",
        propertyKey: "parameters",
        displayName: "Parameters",
        overrides: { "[n_hvg]": { displayName: "Genes", hidden: true } },
      });

      const rowOf = field.props.rowOverrideOf;
      expect(rowOf("input_file")).toEqual(expect.objectContaining({ authoring: true, name: "", hidden: false }));
      expect(rowOf("n_hvg")).toEqual(expect.objectContaining({ authoring: true, name: "Genes", hidden: true }));

      // The root section's path is "", so a row's path is just its bracketed id -- and a row's
      // name and eye write it, not the column path the per-column controls use.
      rowOf("input_file").rename("Input file");
      expect(h.formBindingService.setFieldOverride).toHaveBeenCalledWith("p", "[input_file]", {
        displayName: "Input file",
      });
      rowOf("input_file").setHidden(true);
      expect(h.formBindingService.setFieldOverride).toHaveBeenCalledWith("p", "[input_file]", { hidden: true });
    });

    it("keys a nested section's rows under the section's own path, for a static row template too", () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          {
            key: "nested",
            fieldGroup: [
              {
                key: "rows",
                type: "array",
                props: { label: "Rows" },
                // A template object rather than a builder: the reader is for the section, whichever
                // way its rows are made.
                fieldArray: { fieldGroup: [{ key: "value", props: { label: "Value" } }] },
              },
            ],
          },
        ],
      });

      const field = expose({
        id: "p",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { "rows[x]": { hidden: true } },
      });

      const rowOf = field.fieldGroup[0].props.rowOverrideOf;
      expect(rowOf("x")).toEqual(expect.objectContaining({ hidden: true }));
      rowOf("y").rename("Y");
      expect(h.formBindingService.setFieldOverride).toHaveBeenCalledWith("p", "rows[y]", { displayName: "Y" });
      // Only a section gets one: a scalar sub-field has no rows to tell apart.
      expect(field.props.rowOverrideOf).toBeUndefined();
    });

    it("hands a reader a row's stored name and hidden state, with nothing to call", () => {
      build(formViewWorkflow).ngOnInit();
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          {
            key: "parameters",
            type: "array",
            props: { label: "Parameters" },
            fieldArray: () => ({ fieldGroup: [{ key: "value", props: { label: "Value" } }] }),
          },
        ],
      });

      const field = expose({
        id: "p",
        operatorID: "op-1",
        propertyKey: "parameters",
        displayName: "Parameters",
        overrides: { "[n_hvg]": { displayName: "Genes", hidden: true } },
      });

      expect(field.props.rowOverrideOf("n_hvg")).toEqual({
        authoring: false,
        name: "Genes",
        hidden: true,
        rename: undefined,
        setHidden: undefined,
      });
      expect(field.props.rowOverrideOf("other")).toEqual(expect.objectContaining({ name: "", hidden: false }));
    });

    it("keeps the schema's own label as the name box's fallback when the sub-field is already renamed", () => {
      // The placeholder and the "Empty keeps ..." tooltip promise what clearing the box yields; an
      // empty name deletes the override, so that is the schema label, not the old override.
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;

      const field = expose({
        id: "n",
        operatorID: "op-1",
        propertyKey: "nested",
        displayName: "Nested",
        overrides: { sub: { displayName: "Renamed sub" } },
      });

      const sub = field.fieldGroup[0];
      expect(sub.props.authorName).toBe("Renamed sub");
      expect(sub.props.schemaLabel).toBe("Sub");
    });

    it("walks a scalar array's rows as rows, so the input's title box appears once, above them", () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          {
            key: "tags",
            type: "array",
            props: { label: "Tags" },
            fieldArray: () => ({ type: "input", props: { label: "Tag" } }),
          },
        ],
      });

      const field = expose({ id: "t", operatorID: "op-1", propertyKey: "tags", displayName: "Tags" });
      const row = field.fieldArray({});

      expect(field.props.authoring).toBe(true); // the input itself carries the one title box...
      expect(field.props.labelsGroup).toBe(true); // ...naming the rows as a group
      expect(row.wrappers ?? []).not.toContain("editable-label-wrapper"); // no second title box per row
      expect(row.props.description).toBe("");
    });

    it("does not rebuild the form on its own presentation writes, though each is announced; a structural change still does", () => {
      // Every config write announces on formBindingChanged$ (the harness emits like the real service).
      // A name, a hide flag or help text is already shown by the control that took it, and the eye is
      // a button (the typing hold does not cover it), so a rebuild would replace the control mid-click
      // and drop the focus. Expose/remove/reorder rebuild as before.
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      const field = expose({ id: "n", operatorID: "op-1", propertyKey: "nested", displayName: "Nested" });
      const rebuild = vi.spyOn(component as any, "readConfig");
      const sub = field.fieldGroup[0];

      sub.props.setFieldHidden(true);
      sub.props.renameField("Other");
      field.props.renameField("Whole input");
      component.onEditHelpText(resolved("n", "N", {}), "help");

      expect(h.formBindingService.setFieldOverride).toHaveBeenCalledTimes(2);
      expect(h.formBindingService.updateBinding).toHaveBeenCalledTimes(2);
      expect(rebuild).not.toHaveBeenCalled();

      h.formBindingChanged.next(undefined); // e.g. the panel exposing a property
      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    it("drops the schema's own descriptions on the field and its sub-fields", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({ id: "n", operatorID: "op-1", propertyKey: "nested", displayName: "Nested" });

      expect(field.props.description).toBe("");
      expect(field.fieldGroup[0].props.description).toBe("");
    });

    it("leaves a sub-field untouched when the author set no override for it", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({ id: "n", operatorID: "op-1", propertyKey: "nested", displayName: "Nested" });

      const sub = field.fieldGroup[0];
      // No override: keeps the schema label and stays visible.
      expect(sub.props.label).toBe("Sub");
      expect(sub.hide).toBeUndefined();
      // A visible field is never opted out of reset-on-hide -- the switch rides with the hide.
      expect(sub.resetOnHide).toBeUndefined();
    });

    it("drops the description on a scalar array's row template", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({ id: "t", operatorID: "op-1", propertyKey: "tags", displayName: "Tags" });

      // The row template is a leaf (no sub-fields); its schema description is dropped like the rest.
      expect(field.fieldArray.props.description).toBe("");
    });

    it("drops the description on a builder-backed scalar array's leaf row", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({ id: "tf", operatorID: "op-1", propertyKey: "tagsFn", displayName: "Tags" });
      // Invoke the wrapped builder: it returns a leaf row (no fieldGroup), which the walk decorates.
      const row = field.fieldArray({});

      expect(row.props.description).toBe("");
    });

    it("drops the description on a builder-backed object row without reprinting its title", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({ id: "p", operatorID: "op-1", propertyKey: "predicates", displayName: "Predicates" });
      // An object row (fieldGroup): its container is not walked as a root (that would reprint the
      // array's title), but its own items.description would still render once per row, so it is
      // dropped; the row's sub-field is walked as before.
      const row = field.fieldArray({});

      expect(row.props.description).toBe("");
      expect(row.fieldGroup[0].props.description).toBe("");
    });

    it("drops the description on a static object-array's row template", () => {
      build(formViewWorkflow).ngOnInit();

      const field = expose({ id: "r", operatorID: "op-1", propertyKey: "rules", displayName: "Rules" });

      // The template container (fieldArray with a fieldGroup) carries items.description; it is
      // dropped, and its sub-fields are still walked (their descriptions dropped too).
      expect(field.fieldArray.props.description).toBe("");
      expect(field.fieldArray.fieldGroup[0].props.description).toBe("");
    });
  });

  describe("keeping the inputs in step with the workflow", () => {
    // Put op-1 on the graph with one exposed property holding `value`, and build its card.
    const renderCard = (id: string, value: unknown) => {
      h.hasOperatorIds.add("op-1");
      formBindingService.resolveFields.mockReturnValue([resolved(id, id, { value })]);
      formBindingService.readValue.mockReturnValue(value);
      (component as any).readConfig();
    };
    const compiled = async () => {
      h.compilationChanged.next("Succeeded");
      await new Promise(r => setTimeout(r, FORM_DEBOUNCE_TIME_MS + 50));
    };
    // Compilation wrote column enums into op-1's schema: the card was built from a schema without them.
    const changeSchema = () => {
      (component as any).dynamicSchemaService = {
        getDynamicSchema: () => ({ jsonSchema: { properties: { n_hvg: { enum: ["a", "b"] } } } }),
      };
    };

    // A compilation changes nothing for most cards -- the one a card's own write triggers, for one.
    // Rebuilding them anyway redrew every control, dropped the focus and lost a click made just
    // before the rebuild; the canvas panel redraws only for a schema change, and so does the form.
    it("leaves the cards alone when compilation changed nothing they show, as the canvas panel does", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const card = component.rendered[0];
      const rebuild = vi.spyOn(component as any, "readConfig");
      const choices = vi.spyOn(component as any, "rebuildResultChoices");

      await compiled();

      expect(rebuild).not.toHaveBeenCalled();
      expect(component.rendered[0]).toBe(card);
      // The result picker still follows the graph the compilation came from.
      expect(choices).toHaveBeenCalledTimes(1);
    });

    it("rebuilds the inputs when compilation changed a card's operator schema (the column enums)", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      changeSchema();

      await compiled();

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    it("rebuilds the inputs when a card's operator left the graph", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      h.hasOperatorIds.delete("op-1");

      await compiled();

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    it("rebuilds the inputs when an operator's value changed under a card (a co-editor's edit)", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      formBindingService.readValue.mockReturnValue("3000");

      await compiled();

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    // A card is seeded with its operator's other properties as widget context (the HuggingFace
    // picker reads `task` to decide which models to load). Nothing but a rebuild re-seeds that, so
    // a change the canvas or a co-editor makes to a sibling has to count as a change the card shows.
    it("rebuilds the inputs when another property of a card's operator changed (the widget context)", async () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { n_hvg: "2000", task: "image-classification" },
      });
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      h.graphOperators[0].operatorProperties = { n_hvg: "2000", task: "text-generation" };

      await compiled();

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    // The sibling a card itself wrote is not a change to its context: the HuggingFace picker writes
    // `task`, and the compilation that write triggers rebuilt the card -- recreating the picker,
    // which keeps its per-task state on the instance, so switching the task back blanked the model
    // as a first visit does, where the panel's picker (which survives) restored it (kunwp1). The
    // context key advances with the baseline, so only someone else's change counts.
    it("keeps the card when the sibling that changed is the one it just wrote", async () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { modelId: "seed", task: "image-classification" },
      });
      // The write lands on the operator, as the real one does.
      formBindingService.writeProperties.mockImplementation((_id: string, patch: Record<string, unknown>) => {
        h.graphOperators[0].operatorProperties = { ...h.graphOperators[0].operatorProperties, ...patch };
      });
      renderCard("modelId", "seed");
      const card = component.rendered[0];
      const rebuild = vi.spyOn(component as any, "readConfig");

      card.form.get("task")!.setValue("text-generation");
      card.form.markAsDirty();
      // The debounced write runs ...
      await new Promise(r => setTimeout(r, FORM_DEBOUNCE_TIME_MS + 50));
      expect(formBindingService.writeProperties).toHaveBeenCalledWith("op-1", { task: "text-generation" });
      // ... and the compilation it triggers comes back.
      await compiled();

      expect(rebuild).not.toHaveBeenCalled();
      expect(component.rendered[0]).toBe(card);

      // A sibling someone else changes afterwards still counts.
      h.graphOperators[0].operatorProperties = { ...h.graphOperators[0].operatorProperties, task: "summarization" };
      await compiled();

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    // The operator's other cards take the write too (kunwp1): a picker's task change resets a
    // sibling another card is bound to, and a card left holding the old value -- in its context key
    // and in its model -- read as stale to the compilation the write triggers, which rebuilt every
    // card, the picker's included. Nothing crosses to another operator's card.
    it("hands a card's write to the operator's other cards, and keeps all of them", async () => {
      build(formViewWorkflow).ngOnInit();
      h.hasOperatorIds.add("op-1");
      h.hasOperatorIds.add("op-2");
      h.graphOperators.push(
        {
          operatorID: "op-1",
          operatorType: "HuggingFace",
          operatorProperties: { modelId: "seed", task: "image-classification", promptColumn: "p" },
        },
        { operatorID: "op-2", operatorType: "Filter", operatorProperties: { task: "other" } }
      );
      const operator = (id: string) => h.graphOperators.find(o => o.operatorID === id);
      formBindingService.writeProperties.mockImplementation((id: string, patch: Record<string, unknown>) => {
        operator(id).operatorProperties = { ...operator(id).operatorProperties, ...patch };
      });
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          { key: "modelId", props: { label: "Model" } },
          { key: "promptColumn", props: { label: "Prompt" } },
          { key: "task", props: { label: "Task" } },
        ],
      });
      formBindingService.resolveFields.mockReturnValue([
        resolved("modelId", "modelId", { value: "seed" }),
        resolved("promptColumn", "promptColumn", { value: "p" }),
        resolved("task", "task", {
          value: "other",
          binding: { id: "task", operatorID: "op-2", propertyKey: "task", displayName: "task" } as any,
        }),
      ]);
      formBindingService.readValue.mockImplementation(
        (id: string, key: string) => operator(id).operatorProperties[key]
      );
      (component as any).readConfig();
      expect(component.rendered).toHaveLength(3);
      const [model, prompt, elsewhere] = component.rendered;
      const rebuild = vi.spyOn(component as any, "readConfig");

      // The picker's task change, as it makes it: the task, and the task-scoped sibling reset.
      model.form.get("task")!.setValue("text-generation");
      model.form.get("promptColumn")!.setValue("");
      model.form.markAsDirty();
      await new Promise(r => setTimeout(r, FORM_DEBOUNCE_TIME_MS + 50));
      expect(formBindingService.writeProperties).toHaveBeenCalledWith("op-1", {
        task: "text-generation",
        promptColumn: "",
      });

      // The prompt card holds the written values: its own, and the sibling its controls carry.
      expect(prompt.model.promptColumn).toBe("");
      expect(prompt.model.task).toBe("text-generation");
      expect(prompt.form.get("task")!.value).toBe("text-generation");
      expect(prompt.pendingWrite).toBe(false);
      // The other operator's card is untouched.
      expect(elsewhere.model.task).toBe("other");

      await compiled();

      expect(rebuild).not.toHaveBeenCalled();
      expect(component.rendered).toEqual([model, prompt, elsewhere]);
    });

    // Two inputs from one step: each card's own property is the other card's sibling, so counting
    // bound properties as context would make one card's edit rebuild the other -- and with it the
    // card being edited, which is the churn this PR exists to stop (Copilot).
    it("leaves both cards alone when one of two inputs from the same step is edited", async () => {
      build(formViewWorkflow).ngOnInit();
      h.hasOperatorIds.add("op-1");
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "Projection",
        operatorProperties: { attributes: ["a"], isDrop: false },
      });
      h.formlyJsonschema.toFieldConfig = () => ({
        fieldGroup: [
          { key: "attributes", props: { label: "Columns" } },
          { key: "isDrop", props: { label: "Drop" } },
        ],
      });
      formBindingService.resolveFields.mockReturnValue([
        resolved("attributes", "attributes", { value: ["a"] }),
        resolved("isDrop", "isDrop", { value: false }),
      ]);
      formBindingService.readValue.mockImplementation((_op: string, key: string) =>
        key === "attributes" ? ["a"] : false
      );
      (component as any).readConfig();
      expect(component.rendered).toHaveLength(2);
      const cards = [...component.rendered];
      const rebuild = vi.spyOn(component as any, "readConfig");

      // One card's edit reaches the operator, and the compilation it triggers comes back.
      h.graphOperators[0].operatorProperties = { attributes: ["a", "b"], isDrop: false };
      formBindingService.readValue.mockImplementation((_op: string, key: string) =>
        key === "attributes" ? ["a", "b"] : false
      );
      cards[0].model["attributes"] = ["a", "b"];

      await compiled();

      expect(rebuild).not.toHaveBeenCalled();
      expect(component.rendered[0]).toBe(cards[0]);
      expect(component.rendered[1]).toBe(cards[1]);
    });

    it("leaves the cards alone when the operator's properties only came back in another order", async () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { n_hvg: "2000", task: "image-classification", device: "cpu" },
      });
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      // The same properties, the two siblings swapped: a rewrite that reorders keys is not a change.
      h.graphOperators[0].operatorProperties = { device: "cpu", task: "image-classification", n_hvg: "2000" };

      await compiled();

      expect(rebuild).not.toHaveBeenCalled();
    });

    // Every bound property is compared against the card that shows it, so none of them is context:
    // the card's own stays the card's to resolve while its edit is on its way.
    it("leaves the card's own property out of the context, so a pending edit still wins", async () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({
        operatorID: "op-1",
        operatorType: "HuggingFace",
        operatorProperties: { n_hvg: "2000", task: "image-classification" },
      });
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      component.rendered[0].pendingWrite = true;
      h.graphOperators[0].operatorProperties = { n_hvg: "9999", task: "image-classification" };
      formBindingService.readValue.mockReturnValue("9999");

      await compiled();

      expect(rebuild).not.toHaveBeenCalled();
    });

    // The graph throws for an operator that is gone, so the context is read behind a hasOperator
    // guard. A card whose operator went is already a changed set of inputs, so this is the guard
    // speaking for a state the rebuild check does not otherwise reach.
    it("reads no context for an operator that is no longer on the graph", () => {
      build(formViewWorkflow).ngOnInit();

      expect((component as any).contextKeyFor("gone", "n_hvg")).toBe("[]");
    });

    it("takes formly's blank and an absent operator value as the same value", () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", undefined);
      const card = component.rendered[0];

      card.model[card.resolved.binding.propertyKey] = "";
      expect((component as any).cardsNeedRebuild()).toBe(false);

      card.model[card.resolved.binding.propertyKey] = undefined;
      formBindingService.readValue.mockReturnValue("");
      expect((component as any).cardsNeedRebuild()).toBe(false);
    });

    it("rebuilds the inputs when the set of inputs changed (one more exposed)", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      formBindingService.resolveFields.mockReturnValue([
        resolved("n_hvg", "n_hvg", { value: "2000" }),
        resolved("tags", "tags", { value: [] }),
      ]);

      await compiled();

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    it("rebuilds the inputs when a shown card's operator was deleted (the card turns broken)", async () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      renderCard("n_hvg", "2000");
      const rebuild = vi.spyOn(component as any, "readConfig");
      // Same input, same id, same value on the operator; only its brokenReason is new.
      formBindingService.resolveFields.mockReturnValue([
        resolved("n_hvg", "n_hvg", { value: "2000", brokenReason: "The step was removed" }),
      ]);

      await compiled();

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    it("leaves an author's broken card alone: it has no schema to follow", async () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.hasOperatorIds.add("op-1");
      formBindingService.resolveFields.mockReturnValue([
        resolved("n_hvg", "n_hvg", { value: "2000", brokenReason: "The step was removed" }),
      ]);
      (component as any).readConfig();
      const rebuild = vi.spyOn(component as any, "readConfig");

      await compiled();

      expect(rebuild).not.toHaveBeenCalled();
    });

    // A binding's id is its own, not the property it writes to, and a card's model is the operator's
    // properties keyed by property (so a widget reaching a sibling finds the panel's keys). Reading
    // the card's value under the id found nothing and read every card as out of step.
    it("compares a card's value under the property it is bound to, not under the binding's id", async () => {
      build(formViewWorkflow).ngOnInit();
      h.hasOperatorIds.add("op-1");
      formBindingService.resolveFields.mockReturnValue([
        resolved("field-7", "HVG count", {
          binding: { id: "field-7", operatorID: "op-1", propertyKey: "n_hvg", displayName: "HVG count" },
          value: "2000",
        }),
      ]);
      formBindingService.readValue.mockReturnValue("2000");
      (component as any).readConfig();

      expect(component.rendered[0].model["n_hvg"]).toBe("2000");
      expect((component as any).cardsNeedRebuild()).toBe(false);
    });

    it("does not rebuild for the card's own edit still on its way to the operator, nor once it is written", () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      vi.useFakeTimers();

      // The first change marks the edit pending; the operator still holds the old value.
      card.model[key] = "2500";
      card.form.addControl(key, new FormControl("2500"));
      card.form.markAsDirty();
      expect(card.pendingWrite).toBe(true);
      expect((component as any).cardsNeedRebuild()).toBe(false);

      // Written after the debounce: the operator now holds it, so the two agree.
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();
      expect(formBindingService.writeProperties).toHaveBeenCalledWith(card.resolved.binding.operatorID, {
        [key]: "2500",
      });
      expect(card.pendingWrite).toBe(false);
      formBindingService.readValue.mockReturnValue("2500");
      expect((component as any).cardsNeedRebuild()).toBe(false);
    });

    it("writes a card's unwritten edit before a rebuild replaces the card, so the rebuild cannot lose it", () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      vi.useFakeTimers();
      card.model[key] = "2500";
      card.form.addControl(key, new FormControl("2500"));
      card.form.markAsDirty();
      expect(formBindingService.writeProperties).not.toHaveBeenCalled();

      // A rebuild from any source (a step renamed, the definition edited) before the debounce fires.
      (component as any).readConfig();
      vi.advanceTimersByTime(FORM_DEBOUNCE_TIME_MS + 50);
      vi.useRealTimers();

      expect(formBindingService.writeProperties).toHaveBeenCalledTimes(1);
      expect(formBindingService.writeProperties).toHaveBeenCalledWith(card.resolved.binding.operatorID, {
        [key]: "2500",
      });
      expect(card.pendingWrite).toBe(false);
    });

    it("has no write to flush on a read-only viewer's card", () => {
      build({ ...formViewWorkflow, readonly: true }).ngOnInit();
      renderCard("n_hvg", "2000");
      const card = component.rendered[0];
      card.pendingWrite = true;

      expect(card.flushWrite).toBeUndefined();
      expect(() => (component as any).readConfig()).not.toThrow();
      expect(formBindingService.writeProperties).not.toHaveBeenCalled();
    });

    it("rebuilds the inputs when a step is renamed, so each card's attribution follows", () => {
      // A rename in the live panel (or a co-editor's) reaches no other stream: no compilation, no
      // config change. Without this the "From ..." line on the step's cards would keep the old name.
      build(formViewWorkflow).ngOnInit();
      const rebuild = vi.spyOn(component as any, "readConfig");

      h.displayNameChanged.next({});

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    // Closing an nz-select leaves the focus in its search box, so no focusout fires: a rebuild held
    // while the list was open would have waited for an unrelated event (Copilot on #8839).
    it("runs a held rebuild on a click, which is what closing a dropdown gives it", async () => {
      build(formViewWorkflow).ngOnInit();
      // A compilation that changed a card's schema, so there is a rebuild to hold in the first place.
      renderCard("n_hvg", "2000");
      changeSchema();
      const typing = vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
      const rebuild = vi.spyOn(component as any, "readConfig");

      h.compilationChanged.next("Succeeded");
      await new Promise(r => setTimeout(r, FORM_DEBOUNCE_TIME_MS + 50));
      expect(rebuild).not.toHaveBeenCalled();

      // The click that closed the list; by the time the re-check runs, it is no longer open.
      typing.mockReturnValue(false);
      component.onInteraction();
      await new Promise(r => setTimeout(r, 10));

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    // Accepting an option with Enter both changes the form and closes the list, so the keyup runs
    // the held rebuild straight away -- before the card's debounced write-back has fired. The
    // rebuild writes that pending edit first (see buildForm), so the selection reaches the operator
    // instead of being cancelled with the card's subscription (Copilot).
    it("writes a selection made while a rebuild was held, rather than losing it to the rebuild", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      changeSchema();
      const typing = vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);

      h.compilationChanged.next("Succeeded");
      await new Promise(r => setTimeout(r, FORM_DEBOUNCE_TIME_MS + 50));

      // The option accepted with Enter, its write-back not yet due.
      const card = component.rendered[0];
      const key = card.resolved.binding.propertyKey;
      card.model[key] = "2500";
      card.form.addControl(key, new FormControl("2500"));
      card.form.markAsDirty();
      expect(card.pendingWrite).toBe(true);

      // The same keypress closed the list, so the held rebuild runs now.
      typing.mockReturnValue(false);
      component.onInteraction();
      await new Promise(r => setTimeout(r, 10));

      expect(formBindingService.writeProperties).toHaveBeenCalledWith(card.resolved.binding.operatorID, {
        [key]: "2500",
      });
    });

    it("leaves a click alone while the list is still open, so a filter being typed is not thrown away", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      changeSchema();
      vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
      const rebuild = vi.spyOn(component as any, "readConfig");

      h.compilationChanged.next("Succeeded");
      await new Promise(r => setTimeout(r, FORM_DEBOUNCE_TIME_MS + 50));
      component.onInteraction();
      await new Promise(r => setTimeout(r, 10));

      expect(rebuild).not.toHaveBeenCalled();
    });

    // Typing into a card while a rebuild is held is a keyup per character, each of which asks for
    // the same re-check (Copilot on #8839): one is queued for the burst, and it runs once.
    it("queues one re-check for a burst of keys while a rebuild is held, not one per key", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      changeSchema();
      const typing = vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
      const rebuild = vi.spyOn(component as any, "readConfig");
      const queued = vi.spyOn(component as any, "later");
      const burst = (keys: number) => {
        const before = queued.mock.calls.length;
        for (let i = 0; i < keys; i++) {
          component.onInteraction();
        }
        return queued.mock.calls.length - before;
      };

      h.compilationChanged.next("Succeeded");
      await new Promise(r => setTimeout(r, FORM_DEBOUNCE_TIME_MS + 50));
      expect(burst(5)).toBe(1);

      // The last key closed the list: the one re-check runs the held rebuild, once.
      typing.mockReturnValue(false);
      await new Promise(r => setTimeout(r, 10));
      expect(rebuild).toHaveBeenCalledTimes(1);

      // With nothing held a key queues nothing, and the next hold gets a re-check of its own.
      expect(burst(1)).toBe(0);
      typing.mockReturnValue(true);
      h.formBindingChanged.next(undefined);
      expect(burst(3)).toBe(1);
      typing.mockReturnValue(false);
      await new Promise(r => setTimeout(r, 10));
      expect(rebuild).toHaveBeenCalledTimes(2);
    });

    it("holds a rebuild while someone is typing and runs it once the focus leaves", async () => {
      build(formViewWorkflow).ngOnInit();
      renderCard("n_hvg", "2000");
      const typing = vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
      const rebuild = vi.spyOn(component as any, "readConfig");
      changeSchema();

      await compiled();
      expect(rebuild).not.toHaveBeenCalled();

      // The cursor leaves the field: the held rebuild runs, once. Held rather than dropped, or the
      // compiled schema would never reach the cards until something else rebuilt them.
      typing.mockReturnValue(false);
      component.onFocusOut();
      await new Promise(r => setTimeout(r, 10));

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    it("keeps a held rebuild held when the focus only moves to another text field", async () => {
      build(formViewWorkflow).ngOnInit();
      vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
      const rebuild = vi.spyOn(component as any, "readConfig");
      h.formBindingChanged.next(undefined);

      component.onFocusOut(); // tabbed to the next input: still typing when the check runs
      await new Promise(r => setTimeout(r, 10));

      expect(rebuild).not.toHaveBeenCalled();
    });

    it("rebuilds nothing on a focusout with no rebuild held", async () => {
      build(formViewWorkflow).ngOnInit();
      const rebuild = vi.spyOn(component as any, "readConfig");

      component.onFocusOut();
      await new Promise(r => setTimeout(r, 10));

      expect(rebuild).not.toHaveBeenCalled();
    });

    // Leaving the text field by clicking a tick box: focusout queues the held rebuild, then the tick
    // box's own change rebuilds at once and clears the hold. The queued callback must notice and
    // not rebuild the same cards a second time.
    it("does not rebuild twice when the control that took the focus already rebuilt", async () => {
      build(formViewWorkflow).ngOnInit();
      const typing = vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
      const rebuild = vi.spyOn(component as any, "readConfig");
      h.formBindingChanged.next(undefined); // held
      component.onFocusOut(); // queued

      typing.mockReturnValue(false);
      h.formBindingChanged.next(undefined); // the tick box's own change: rebuilds now
      expect(rebuild).toHaveBeenCalledTimes(1);
      await new Promise(r => setTimeout(r, 10)); // the queued callback fires

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    it("re-reads the config when a property is exposed or un-exposed", () => {
      build(formViewWorkflow).ngOnInit();
      const before = formBindingService.resolveFields.mock.calls.length;

      h.formBindingChanged.next(undefined);

      expect(formBindingService.resolveFields.mock.calls.length).toBeGreaterThan(before);
    });

    // Once #8351 makes this stream fire for a co-editor's change, a rebuild under the cursor would
    // discard a half-entered value -- so the binding path holds it while typing, like the
    // compilation path, and runs it when the focus leaves.
    it("holds a binding-change rebuild while the reader is typing, then runs it on focusout", async () => {
      build(formViewWorkflow).ngOnInit();
      const typing = vi.spyOn(component as any, "isTypingInTheForm").mockReturnValue(true);
      const rebuild = vi.spyOn(component as any, "readConfig");

      h.formBindingChanged.next(undefined);
      expect(rebuild).not.toHaveBeenCalled();

      typing.mockReturnValue(false);
      component.onFocusOut();
      await new Promise(r => setTimeout(r, 10));

      expect(rebuild).toHaveBeenCalledTimes(1);
    });

    // The bug this guards against: ticking a property in the step panel focuses the tick box, an
    // <input type="checkbox"> inside this page. Counted as typing, the rebuild that should add the
    // card was held back, so the tick looked like it did nothing until something else rebuilt.
    it("does not count a focused tick box as typing", () => {
      build(formViewWorkflow).ngOnInit();
      const box = document.createElement("input");
      box.type = "checkbox";
      document.body.appendChild(box);
      (component as any).host = { nativeElement: { contains: () => true, querySelector: () => null } };
      box.focus();

      expect((component as any).isTypingInTheForm()).toBe(false);

      document.body.removeChild(box);
    });

    it("reports typing when a form field inside the page is focused", () => {
      build(formViewWorkflow).ngOnInit();
      const input = document.createElement("input");
      document.body.appendChild(input);
      (component as any).host = { nativeElement: { contains: () => true, querySelector: () => null } };
      input.focus();

      expect((component as any).isTypingInTheForm()).toBe(true);

      document.body.removeChild(input);
    });

    // A dropdown (nz-select) leaves the focus on its search box after a pick. Counted as typing,
    // every rebuild was held while the box kept the focus, so a change made on the canvas never
    // reached the form until the reader clicked elsewhere. Typing it is only while the list is open.
    it("does not count a closed dropdown's focused search box as typing, but an open one's", () => {
      build(formViewWorkflow).ngOnInit();
      const dropdown = document.createElement("div");
      dropdown.className = "ant-select ant-select-single";
      const search = document.createElement("input");
      search.className = "ant-select-selection-search-input";
      dropdown.appendChild(search);
      document.body.appendChild(dropdown);
      (component as any).host = { nativeElement: { contains: () => true, querySelector: () => null } };
      search.focus();

      expect((component as any).isTypingInTheForm()).toBe(false);

      dropdown.classList.add("ant-select-open");
      expect((component as any).isTypingInTheForm()).toBe(true);

      document.body.removeChild(dropdown);
    });

    it("reports no typing when the focus is outside the page", () => {
      build(formViewWorkflow).ngOnInit();
      (component as any).host = { nativeElement: { contains: () => false, querySelector: () => null } };

      expect((component as any).isTypingInTheForm()).toBe(false);
    });

    it("reports typing when a content-editable element inside the page is focused", () => {
      build(formViewWorkflow).ngOnInit();
      const editable = document.createElement("div");
      editable.tabIndex = 0;
      // jsdom does not derive isContentEditable from the attribute; set it directly.
      Object.defineProperty(editable, "isContentEditable", { value: true });
      document.body.appendChild(editable);
      (component as any).host = { nativeElement: { contains: () => true, querySelector: () => null } };
      editable.focus();

      expect((component as any).isTypingInTheForm()).toBe(true);

      document.body.removeChild(editable);
    });
  });

  describe("the author's instruction", () => {
    it("shows the instruction as rendered markdown when there is one", async () => {
      formBindingService.getConfig.mockReturnValue({
        instruction: { title: "Read me", body: "**bold**" },
        fields: [],
      });
      build(formViewWorkflow).ngOnInit();
      // renderInstruction resolves the parsed markdown on a microtask; let it settle.
      await Promise.resolve();

      expect(component.hasInstruction).toBe(true);
      expect(component.instructionTitle).toBe("Read me");
      // The markdown mock returns its input; the point is renderInstruction populated the html.
      expect(component.instructionPreviewHtml).toBe("**bold**");
    });

    it("has no instruction when the body is blank", async () => {
      formBindingService.getConfig.mockReturnValue({
        instruction: { title: "T", body: "   " },
        fields: [],
      });
      build(formViewWorkflow).ngOnInit();
      await Promise.resolve();

      expect(component.hasInstruction).toBe(false);
      expect(component.instructionPreviewHtml).toBe("");
    });

    it("discards a stale instruction render when the body changed while parsing", async () => {
      build(formViewWorkflow).ngOnInit();
      (component as any).instructionBody = "first";
      const pending = (component as any).renderInstruction();
      // A newer readConfig sets a different body before the parse microtask resolves.
      (component as any).instructionBody = "second";
      await pending;

      // The stale "first" result is dropped rather than overwriting the newer body's render.
      expect(component.instructionPreviewHtml).not.toBe("first");
    });

    it("toggles the instruction open and closed", () => {
      build(formViewWorkflow).ngOnInit();
      expect(component.instructionOpen).toBe(true);

      component.toggleInstruction();

      expect(component.instructionOpen).toBe(false);
    });
  });

  describe("the run button, mirroring the operator canvas", () => {
    // Put the page in a ready-to-run state: a WRITE-access unit is up, the socket is connected, the
    // graph valid.
    const makeReady = () => {
      h.workflowWebsocketService.isConnected = true;
      h.statusStream.next(ComputingUnitState.Running);
      (component as any).selectedUnit = { accessPrivilege: "WRITE" };
      h.validationStream.next({ errors: {}, workflowEmpty: false });
    };

    it("stores the selected unit from the status service so Run can gate on write access", () => {
      build(formViewWorkflow).ngOnInit();

      h.selectedUnitStream.next({ accessPrivilege: "WRITE" });

      expect((component as any).selectedUnit).toEqual({ accessPrivilege: "WRITE" });
    });

    it("names the missing computing unit before one is chosen", () => {
      build(formViewWorkflow).ngOnInit();

      expect(component.runButtonState).toEqual({ label: "Computing Unit", icon: "plus-circle", disabled: true });
    });

    it("names the missing warehouse instead of offering a run that would be refused (#8591)", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      h.config.env.warehouseEnabled = true;
      h.warehouseService.selectWarehouse(undefined);

      expect(component.runButtonState).toEqual({ label: "Warehouse", icon: "plus-circle", disabled: true });
    });

    it("says 'No access' before the warehouse, since picking one would not unblock a reader", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      (component as any).selectedUnit = { accessPrivilege: "READ" };
      h.config.env.warehouseEnabled = true;
      h.warehouseService.selectWarehouse(undefined);

      expect(component.runButtonState).toEqual({ label: "No access", icon: "lock", disabled: true });
    });

    it("runs once a warehouse is picked", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      h.config.env.warehouseEnabled = true;
      h.warehouseService.selectWarehouse(7);

      expect(component.runButtonState).toEqual({ label: "Run", icon: "caret-right", disabled: false });
    });

    it("offers Run once a unit is up and the graph is valid", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();

      expect(component.runButtonState.label).toBe("Run");
      expect(component.runButtonState.disabled).toBe(false);
    });

    it("shows Stop while running", () => {
      build(formViewWorkflow).ngOnInit();
      h.executionStateStream.next({ current: { state: ExecutionState.Running } });

      expect(component.isRunning).toBe(true);
      expect(component.runButtonState).toEqual({ label: "Stop", icon: "stop", disabled: false });
    });

    it("disables and says Invalid for a broken graph", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      h.validationStream.next({ errors: { op: {} }, workflowEmpty: false });

      expect(component.runButtonState).toEqual({ label: "Invalid", icon: "warning", disabled: true });
    });

    it("disables and says Empty for an empty graph", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      h.validationStream.next({ errors: {}, workflowEmpty: true });

      expect(component.runButtonState).toEqual({ label: "Empty", icon: "info-circle", disabled: true });
    });

    it("disables and says Connecting while the unit's socket comes up", () => {
      build(formViewWorkflow).ngOnInit();
      h.statusStream.next(ComputingUnitState.Running);
      h.validationStream.next({ errors: {}, workflowEmpty: false });
      h.workflowWebsocketService.isConnected = false;

      expect(component.runButtonState).toEqual({ label: "Connecting", icon: "loading", disabled: true });
    });

    it("disables with No access when the chosen unit is shared read-only", () => {
      build(formViewWorkflow).ngOnInit();
      h.workflowWebsocketService.isConnected = true;
      h.statusStream.next(ComputingUnitState.Running);
      h.validationStream.next({ errors: {}, workflowEmpty: false });
      (component as any).selectedUnit = { accessPrivilege: "READ" };

      expect(component.runButtonState).toEqual({ label: "No access", icon: "lock", disabled: true });
    });

    it("does not offer a dead Stop when the socket drops mid-run", () => {
      build(formViewWorkflow).ngOnInit();
      h.statusStream.next(ComputingUnitState.Running); // a unit is selected
      h.executionStateStream.next({ current: { state: ExecutionState.Running } }); // a run is in flight
      h.workflowWebsocketService.isConnected = false; // its socket drops

      // Still "running", but the button must not offer a Stop that would kill through a dead socket.
      expect(component.isRunning).toBe(true);
      expect(component.runButtonState).toEqual({ label: "Connecting", icon: "loading", disabled: true });
    });

    it("asks for a unit instead of a dead Stop when the selected unit vanishes mid-run", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady(); // a valid workflow runs on a unit the reader can write to
      h.executionStateStream.next({ current: { state: ExecutionState.Running } }); // a run is in flight
      h.statusStream.next(ComputingUnitState.NoComputingUnit); // the selected unit left the list
      h.workflowWebsocketService.isConnected = false; // and its socket is gone

      // The run never looks finished, so the button must name the problem instead of a dead Stop.
      expect(component.isRunning).toBe(true);
      expect(component.runButtonState).toEqual({ label: "Computing Unit", icon: "plus-circle", disabled: true });
    });

    it("still offers a deliverable Stop when the selected unit vanishes mid-run but its socket is up", () => {
      build(formViewWorkflow).ngOnInit();
      h.statusStream.next(ComputingUnitState.NoComputingUnit);
      h.executionStateStream.next({ current: { state: ExecutionState.Running } });
      h.workflowWebsocketService.isConnected = true;

      expect(component.runButtonState).toEqual({ label: "Stop", icon: "stop", disabled: false });
    });

    it.each([
      [ComputingUnitState.Terminating, { label: "Shutting Down", icon: "loading", disabled: true }],
      [ComputingUnitState.Failed, { label: "Unavailable", icon: "warning", disabled: true }],
      [ComputingUnitState.Unknown, { label: "Unavailable", icon: "warning", disabled: true }],
    ])("names a %s unit instead of a dead Stop when it dies mid-run", (state, expected) => {
      build(formViewWorkflow).ngOnInit();
      makeReady(); // a valid workflow runs on a unit the reader can write to
      h.executionStateStream.next({ current: { state: ExecutionState.Running } }); // a run is in flight
      h.statusStream.next(state); // the unit dies
      h.workflowWebsocketService.isConnected = false; // and its socket goes with it

      // The run never looks finished, so the button must name the problem instead of a dead Stop.
      expect(component.isRunning).toBe(true);
      expect(component.runButtonState).toEqual(expected);
    });

    it.each([ComputingUnitState.Terminating, ComputingUnitState.Failed, ComputingUnitState.Unknown])(
      "still offers a deliverable Stop when a run is in flight on a %s unit whose socket is up",
      state => {
        build(formViewWorkflow).ngOnInit();
        h.statusStream.next(state);
        h.executionStateStream.next({ current: { state: ExecutionState.Running } });
        h.workflowWebsocketService.isConnected = true;

        // The socket is still up, so Stop can be delivered and must stay enabled.
        expect(component.runButtonState).toEqual({ label: "Stop", icon: "stop", disabled: false });
      }
    );

    it.each([false, true])(
      "disables and says Shutting Down for a terminating unit, with the socket connected %s",
      isConnected => {
        build(formViewWorkflow).ngOnInit();
        makeReady();
        h.workflowWebsocketService.isConnected = isConnected;
        h.statusStream.next(ComputingUnitState.Terminating);

        // A terminating unit is not coming back, so it must not show "Connecting".
        expect(component.isConnecting).toBe(false);
        expect(component.runButtonState).toEqual({ label: "Shutting Down", icon: "loading", disabled: true });
      }
    );

    it.each([ComputingUnitState.Failed, ComputingUnitState.Unknown])(
      "disables and says Unavailable for a %s unit whose socket never comes up",
      status => {
        build(formViewWorkflow).ngOnInit();
        makeReady();
        h.workflowWebsocketService.isConnected = false;
        h.statusStream.next(status);

        expect(component.isConnecting).toBe(false);
        expect(component.runButtonState).toEqual({ label: "Unavailable", icon: "warning", disabled: true });
      }
    );

    it.each([
      { errors: { op: {} }, empty: false, label: "Invalid", icon: "warning" },
      { errors: {}, empty: true, label: "Empty", icon: "info-circle" },
    ])("keeps '$label' ahead of a terminal computing unit, as the canvas does", ({ errors, empty, label, icon }) => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      h.statusStream.next(ComputingUnitState.Failed);
      h.validationStream.next({ errors, workflowEmpty: empty });

      expect(component.runButtonState).toEqual({ label, icon, disabled: true });
    });

    it("names the terminal unit before the missing warehouse, which cannot rescue a dead unit", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      h.config.env.warehouseEnabled = true;
      h.warehouseService.selectWarehouse(undefined);
      h.statusStream.next(ComputingUnitState.Failed);

      expect(component.runButtonState).toEqual({ label: "Unavailable", icon: "warning", disabled: true });
    });

    it("still says Connecting for a Pending unit, which is starting up rather than dead", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      h.workflowWebsocketService.isConnected = false;
      h.statusStream.next(ComputingUnitState.Pending);

      expect(component.isConnecting).toBe(true);
      expect(component.runButtonState).toEqual({ label: "Connecting", icon: "loading", disabled: true });
    });

    it("repaints when the websocket connection status changes", () => {
      build(formViewWorkflow).ngOnInit();
      h.cdr.markForCheck.mockClear();

      h.connectionStream.next(true);

      expect(h.cdr.markForCheck).toHaveBeenCalled();
    });
  });

  describe("running", () => {
    const makeReady = () => {
      h.workflowWebsocketService.isConnected = true;
      h.statusStream.next(ComputingUnitState.Running);
      (component as any).selectedUnit = { accessPrivilege: "WRITE" };
      h.validationStream.next({ errors: {}, workflowEmpty: false });
    };

    it("runs the workflow with its name and clears any prior error", () => {
      build(formViewWorkflow).ngOnInit();
      makeReady();
      component.runError = "old error";

      component.onRun();

      expect(h.executeWorkflowService.executeWorkflow).toHaveBeenCalledWith("scGPT");
      expect(component.runError).toBe("");
    });

    it("clears a stale failure banner when a new run starts, even a co-editor's", () => {
      build(formViewWorkflow).ngOnInit();
      h.executionStateStream.next({ current: { state: ExecutionState.Failed, errorMessages: [{ message: "boom" }] } });
      expect(component.runError).not.toBe("");

      // A co-editor starts the next run: the shared stream goes in-flight without this page's onRun().
      h.executionStateStream.next({ current: { state: ExecutionState.Running } });

      expect(component.runError).toBe("");
    });

    it("tells apart a never-run form from a completed run that produced nothing", () => {
      build(formViewWorkflow).ngOnInit();
      expect(component.hasRunFinished).toBe(false);

      h.executionStateStream.next({ current: { state: ExecutionState.Completed } });

      expect(component.hasRunFinished).toBe(true);
    });

    it("stops a running workflow instead of starting another", () => {
      build(formViewWorkflow).ngOnInit();
      h.executionStateStream.next({ current: { state: ExecutionState.Running } });

      component.onRun();

      expect(h.executeWorkflowService.killWorkflow).toHaveBeenCalled();
      expect(h.executeWorkflowService.executeWorkflow).not.toHaveBeenCalled();
    });

    // A queued run is stopped the same way.
    it("stops a queued workflow instead of starting another", () => {
      build(formViewWorkflow).ngOnInit();
      h.executionStateStream.next({ current: { state: ExecutionState.Queued } });

      expect(component.runButtonState).toEqual({ label: "Stop", icon: "stop", disabled: false });
      component.onRun();

      expect(h.executeWorkflowService.killWorkflow).toHaveBeenCalled();
      expect(h.executeWorkflowService.executeWorkflow).not.toHaveBeenCalled();
    });

    it("does nothing when the button is disabled", () => {
      build(formViewWorkflow).ngOnInit();
      // Default state is "Computing Unit" (disabled): no unit chosen.

      component.onRun();

      expect(h.executeWorkflowService.executeWorkflow).not.toHaveBeenCalled();
      expect(h.executeWorkflowService.killWorkflow).not.toHaveBeenCalled();
    });

    // The clock itself lives in ExecuteWorkflowService now -- anchored and ticked there, so a page
    // that mounts mid-run gets where the run has got to instead of starting from zero. What is left
    // here is that this page shows what the service says.
    it("shows the run clock the service reports", () => {
      build(formViewWorkflow).ngOnInit();

      h.durationTicks.next(5000);

      expect(component.executionDuration).toBe(5000);
    });
  });

  describe("showing the chosen results", () => {
    // Until the author has chosen, the final steps show (the engine always materializes them); once
    // there is a saved list, exactly its steps show, kept to those that still have a result on the
    // canvas. The form never writes the view-result set (display filter, per the settled design).
    const saved = (shownResultIds?: string[]) =>
      formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [],
        shownResultIds,
      });

    it("shows every final step until the author has chosen, then exactly the saved list", () => {
      // No list (an untouched form, or one from before the field existed): every final step is on. A
      // list: exactly those, so a step that becomes final after the author chose does not appear by
      // itself, and an empty list means no results at all -- a choice the form can store.
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "last-a", operatorType: "Limit" });
      h.graphOperators.push({ operatorID: "last-b", operatorType: "Limit" });
      h.terminalIds.add("last-a");
      h.terminalIds.add("last-b");

      saved();
      (component as any).readConfig();
      expect(component.shownResultIds).toEqual(["last-a", "last-b"]);

      saved(["last-a"]);
      (component as any).readConfig();
      expect(component.shownResultIds).toEqual(["last-a"]);

      saved([]);
      (component as any).readConfig();
      expect(component.shownResultIds).toEqual([]);
    });

    it("lets a viewer hide a result on their own page, and bring it back, without writing anything", () => {
      build(formViewWorkflow).ngOnInit();
      saved();
      h.graphOperators.push({ operatorID: "mid", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.viewResultIds.add("mid");
      h.terminalIds.add("last");
      (component as any).readConfig();
      expect(component.shownResultIds).toEqual(["last"]);
      const mid = component.resultChoices.find(c => c.operatorID === "mid")!;
      const last = component.resultChoices.find(c => c.operatorID === "last")!;

      // Not in edit mode: the eye is the viewer's own, so nothing goes to the shared config.
      component.onToggleResult(mid);
      expect(component.shownResultIds).toEqual(["last", "mid"]);
      component.onToggleResult(last);
      expect(component.shownResultIds).toEqual(["mid"]);
      expect(h.formBindingService.toggleShownResult).not.toHaveBeenCalled();
      // The chips follow the viewer's choice, and a hidden one keeps its name so it can come back.
      expect(component.resultChoices.map(c => [c.operatorID, c.shown])).toEqual([
        ["mid", true],
        ["last", false],
      ]);

      // Entering edit mode edits the default for everyone, so the viewer's own pick gives way to it.
      component.toggleAuthoring();
      expect(component.shownResultIds).toEqual(["last"]);
    });

    it("shows a chosen result only while its operator still has view-result on the canvas", () => {
      build(formViewWorkflow).ngOnInit();
      saved(["a", "b"]);
      h.viewResultIds.add("a"); // b's eye is off on the canvas

      (component as any).readConfig();

      expect(component.shownResultIds).toEqual(["a"]);
    });

    it("shows a chosen terminal operator with no eye", () => {
      // The engine materializes a terminal operator unconditionally, so its result is always available.
      // The form must show it, or an author who picks the workflow's final operator -- the most natural
      // choice -- would get a card that never appears.
      build(formViewWorkflow).ngOnInit();
      saved(["last"]);
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.terminalIds.add("last"); // no downstream link, and its eye is off

      (component as any).readConfig();

      expect(component.shownResultIds).toEqual(["last"]);
    });

    it("shows the terminal result with nothing chosen", () => {
      // A reader who never curates still sees the workflow's final result: the engine always
      // materializes the terminal operator, so its result is always available to show.
      build(formViewWorkflow).ngOnInit();
      saved();
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.hasOperatorIds.add("last");
      h.terminalIds.add("last"); // terminal, no eye, nothing chosen

      (component as any).readConfig();

      expect(component.shownResultIds).toEqual(["last"]);
    });

    it("drops a shown step the moment the graph's shape makes it unavailable, and takes it off the picker", () => {
      // A co-editor disables a shown final step (or deletes it, or gives it a downstream link): the
      // graph reports that on its own streams, without a result update or a config change, and the
      // card and the pill must go at once rather than wait for the next unrelated event.
      build(formViewWorkflow).ngOnInit();
      saved();
      const last = { operatorID: "last", operatorType: "Limit", isDisabled: false };
      h.graphOperators.push(last);
      h.terminalIds.add("last");
      h.anyResultIds.add("last"); // reading, the picker names the results there are
      (component as any).readConfig();
      expect(component.shownResultIds).toEqual(["last"]);
      expect(component.resultChoices.map(c => c.operatorID)).toEqual(["last"]);

      last.isDisabled = true;
      h.graphStructureChanged.next({});

      expect(component.shownResultIds).toEqual([]);
      expect(component.resultChoices).toEqual([]);
    });

    it("renames a step's pill the moment its display name changes on the canvas", () => {
      // A rename in the live panel (or a co-editor's) reaches no other stream: no result update, no
      // compilation, no config change. The pill must follow it at once.
      build(formViewWorkflow).ngOnInit();
      saved();
      const op = { operatorID: "last", operatorType: "Limit", customDisplayName: "Old name" };
      h.graphOperators.push(op);
      h.terminalIds.add("last");
      h.anyResultIds.add("last");
      (component as any).readConfig();
      expect(component.resultChoices.map(c => c.label)).toEqual(["Old name"]);

      op.customDisplayName = "New name";
      h.displayNameChanged.next({});

      expect(component.resultChoices.map(c => c.label)).toEqual(["New name"]);
    });

    it("does not show a chosen non-terminal operator whose eye is off", () => {
      // A mid-graph step with an enabled downstream link is materialized only when its eye is on;
      // without the eye it produces no result, so the form must not show a card that sits forever empty.
      build(formViewWorkflow).ngOnInit();
      saved(["mid"]);
      h.graphOperators.push({ operatorID: "mid", operatorType: "Filter" }); // enabled downstream, no eye

      (component as any).readConfig();

      expect(component.shownResultIds).toEqual([]);
    });

    it("treats an operator whose only downstream link is disabled as terminal", () => {
      // The backend's storage rule is out-degree 0 on the ENABLED plan, so an operator whose downstream
      // link is disabled is terminal and gets materialized. The form must match, reading enabled links.
      build(formViewWorkflow).ngOnInit();
      saved();
      h.graphOperators.push({ operatorID: "a", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "b", operatorType: "Limit" });
      h.disabledDownstream.add("a"); // a -> b link disabled, so a has no enabled downstream
      h.terminalIds.add("b"); // b is the true end

      (component as any).readConfig();

      expect(component.shownResultIds).toContain("a");
      expect(component.shownResultIds).toContain("b");
    });

    it("does not treat a disabled operator as terminal", () => {
      // A disabled operator is not in the compiled plan, so the engine never materializes it; even with
      // no downstream it must not be shown as a terminal result.
      build(formViewWorkflow).ngOnInit();
      saved();
      h.graphOperators.push({ operatorID: "off", operatorType: "Limit", isDisabled: true });
      h.terminalIds.add("off"); // no downstream, but disabled

      (component as any).readConfig();

      expect(component.shownResultIds).toEqual([]);
    });

    it("does not show a disabled step's result, even with its eye on and picked", () => {
      // The eye and the pick survive disabling the step, but the compiled plan leaves the step out, so
      // there is never a result behind such a card.
      build(formViewWorkflow).ngOnInit();
      saved(["off", "last"]);
      h.graphOperators.push({ operatorID: "off", operatorType: "Filter", isDisabled: true });
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.viewResultIds.add("off");
      h.terminalIds.add("last");

      (component as any).readConfig();

      expect(component.shownResultIds).toEqual(["last"]);
    });

    it("drops a card when the canvas view-result set changes, without a result update", () => {
      build(formViewWorkflow).ngOnInit();
      saved(["a", "b"]);
      h.viewResultIds.add("a");
      h.viewResultIds.add("b");
      (component as any).readConfig();
      expect(component.shownResultIds).toEqual(["a", "b"]);

      // A co-editor turns b's eye off on the canvas. This emits no result-update event, so the
      // filter must react to the view-result set changing directly, or b's card would go stale.
      h.viewResultIds.delete("b");
      h.viewResultChanged.next({});

      expect(component.shownResultIds).toEqual(["a"]);
    });

    it("cards only the chosen, viewed steps that actually produced a result", () => {
      build(formViewWorkflow).ngOnInit();
      saved(["produces", "produces-nothing"]);
      h.viewResultIds.add("produces");
      h.viewResultIds.add("produces-nothing");
      h.anyResultIds.add("produces"); // the other ran but yielded nothing (e.g. a download UDF)

      (component as any).readConfig();

      expect(component.resultIdsToShow).toEqual(["produces"]);
      expect(component.hasResults).toBe(true);
    });

    it("has no results when nothing chosen has produced anything", () => {
      build(formViewWorkflow).ngOnInit();
      saved(["a"]);
      h.viewResultIds.add("a");
      (component as any).readConfig();

      expect(component.hasResults).toBe(false);
    });

    it("calls a paginated result a table, and gates visualisation content on a snapshot", () => {
      build(formViewWorkflow).ngOnInit();
      (component as any).workflowResultService.hasPaginatedResult = (id: string) => id === "tab";

      expect(component.isTabularResult("tab")).toBe(true);
      expect(component.vizHasContent("tab")).toBe(false); // tables take the tabular branch
      // A non-tabular op with a non-empty snapshot has viz content; an empty one does not.
      h.snapshotById.set("viz", [{ a: 1 }]);
      expect(component.vizHasContent("viz")).toBe(true);
      expect(component.vizHasContent("blank")).toBe(false);
    });

    it("labels a result by the operator's friendly name, falling back to the id", () => {
      build(formViewWorkflow).ngOnInit();
      h.graphOperators.push({ operatorID: "op-1", operatorType: "CSVFileScan" });

      expect(component.resultLabel("op-1")).toBe("CSVFileScan");
      expect(component.resultLabel("gone")).toBe("gone");
    });

    it("resizes a result within bounds, per result, and re-fits after", () => {
      vi.useFakeTimers();
      build(formViewWorkflow).ngOnInit();
      const fit = vi.spyOn(component as any, "fitVisualisations").mockImplementation(() => {});
      expect(component.resultZoom("op-1")).toBe(1);

      component.zoomResult("op-1", 1);
      component.zoomResult("op-1", 1);
      expect(component.resultZoom("op-1")).toBe(2); // clamped at 2

      component.zoomResult("op-1", -1);
      component.zoomResult("op-1", -1);
      component.zoomResult("op-1", -1);
      expect(component.resultZoom("op-1")).toBe(0); // clamped at 0
      expect(component.resultZoom("op-2")).toBe(1); // untouched

      // The deferred re-fit runs after the card height lands.
      vi.advanceTimersByTime(60);
      expect(fit).toHaveBeenCalled();
      vi.useRealTimers();
    });

    describe("full screen", () => {
      let fullScreenElement: Element | null;
      let card: HTMLElement;

      // jsdom has no Fullscreen API, so these tests supply the part the page uses.
      beforeEach(() => {
        fullScreenElement = null;
        Object.defineProperty(document, "fullscreenElement", { configurable: true, get: () => fullScreenElement });
        Object.defineProperty(document, "fullscreenEnabled", { configurable: true, value: true });
        card = document.createElement("div");
        card.dataset.resultId = "op-1";
      });

      afterEach(() => {
        delete (document as any).fullscreenElement;
        delete (document as any).fullscreenEnabled;
        delete (document as any).exitFullscreen;
        vi.useRealTimers();
      });

      it("puts a result card in full screen, and takes it out again", () => {
        build(formViewWorkflow).ngOnInit();
        card.requestFullscreen = vi.fn(() => Promise.resolve());
        const exit = vi.fn(() => Promise.resolve());
        document.exitFullscreen = exit;

        expect(component.canFullScreen).toBe(true);
        component.toggleFullScreen(card);
        expect(card.requestFullscreen).toHaveBeenCalled();
        expect(exit).not.toHaveBeenCalled();

        fullScreenElement = card;
        component.toggleFullScreen(card);
        expect(exit).toHaveBeenCalled();
      });

      // Spied: this runner does not fail on an unhandled rejection, so the catch is checked directly,
      // and what it returns has to settle cleanly (a rethrowing or empty catch would not).
      it("ignores a browser that refuses full screen, either way", async () => {
        build(formViewWorkflow).ngOnInit();
        const refused = Promise.reject(new TypeError("not allowed"));
        const handled = vi.spyOn(refused, "catch");
        card.requestFullscreen = vi.fn(() => refused);
        component.toggleFullScreen(card);
        expect(handled).toHaveBeenCalled();
        await expect(handled.mock.results[0].value).resolves.toBeUndefined();

        const exitRefused = Promise.reject(new TypeError("document not active"));
        const exitHandled = vi.spyOn(exitRefused, "catch");
        document.exitFullscreen = vi.fn(() => exitRefused);
        fullScreenElement = card;
        component.toggleFullScreen(card);
        expect(exitHandled).toHaveBeenCalled();
        await expect(exitHandled.mock.results[0].value).resolves.toBeUndefined();
      });

      it("offers no full screen where the browser cannot give one", () => {
        build(formViewWorkflow).ngOnInit();
        Object.defineProperty(document, "fullscreenEnabled", { configurable: true, value: false });
        expect(component.canFullScreen).toBe(false);

        delete (document as any).fullscreenEnabled; // no API at all
        expect(component.canFullScreen).toBe(false);
      });

      it("tracks which card is full screen and re-fits it as the screen changes", () => {
        vi.useFakeTimers();
        build(formViewWorkflow).ngOnInit();
        const fit = vi.spyOn(component as any, "fitVisualisations").mockImplementation(() => {});
        (component as any).host = {
          nativeElement: { contains: (el: Element) => el === card, querySelector: () => null },
        };

        fullScreenElement = card;
        component.onFullScreenChange();
        expect(component.isFullScreen("op-1")).toBe(true);
        expect(component.isFullScreen("op-2")).toBe(false);
        vi.advanceTimersByTime(60);
        expect(fit).toHaveBeenCalledTimes(1);

        // Esc, or the browser's own control, leaves full screen without our button.
        fullScreenElement = null;
        component.onFullScreenChange();
        expect(component.isFullScreen("op-1")).toBe(false);
        vi.advanceTimersByTime(60);
        expect(fit).toHaveBeenCalledTimes(2);
      });

      it("does not claim another page element that went full screen", () => {
        build(formViewWorkflow).ngOnInit();
        vi.spyOn(component as any, "fitVisualisations").mockImplementation(() => {});
        fullScreenElement = card; // the harness host contains nothing, so this is not our card

        component.onFullScreenChange();

        expect(component.isFullScreen("op-1")).toBe(false);
      });
    });

    // An update to a result the form already shows reaches the frame in place (the frame redraws on
    // its operator's updates); the form only re-limits the shown set and re-fits. That the frame is
    // still the same one afterwards is asserted on the rendered page (workflow-form.rendered.spec).
    it("re-limits the shown results and re-fits on a result update", () => {
      vi.useFakeTimers();
      build(formViewWorkflow).ngOnInit();
      const refresh = vi.spyOn(component as any, "refreshShownResults");
      const fit = vi.spyOn(component as any, "fitVisualisations").mockImplementation(() => {});

      h.resultUpdateStream.next({ "op-1": {} });
      h.resultUpdateStream.next({ "op-1": {} });

      expect(refresh).toHaveBeenCalledTimes(2);
      expect(fit).not.toHaveBeenCalled();
      vi.advanceTimersByTime(300);
      expect(fit).toHaveBeenCalled();
      vi.useRealTimers();
    });

    it("re-fits the charts once a finished run has results", () => {
      vi.useFakeTimers();
      build(formViewWorkflow).ngOnInit();
      vi.spyOn(component, "hasResults", "get").mockReturnValue(true);
      const fit = vi.spyOn(component as any, "fitVisualisations").mockImplementation(() => {});

      h.executionStateStream.next({ current: { state: ExecutionState.Completed } });
      vi.advanceTimersByTime(400);

      expect(fit).toHaveBeenCalled();
      vi.useRealTimers();
    });

    it("gives the result tables a realistic page height on init", () => {
      build(formViewWorkflow).ngOnInit();
      expect(h.panelResizeService.changePanelSize).toHaveBeenCalled();
    });
  });

  describe("reporting a failed run", () => {
    it("blames empty required inputs when a required field is left empty", () => {
      build(formViewWorkflow).ngOnInit();
      const form = new FormGroup({ v: new FormControl("", Validators.required) });
      component.rendered = [{ form } as any];

      h.executionStateStream.next({ current: { state: ExecutionState.Failed, errorMessages: [{ message: "x" }] } });

      expect(component.runError).toBe("Run failed: please fill in the required fields.");
    });

    it("finds a required error nested inside an array input", () => {
      build(formViewWorkflow).ngOnInit();
      const form = new FormGroup({ arr: new FormArray([new FormControl("", Validators.required)]) });
      component.rendered = [{ form } as any];

      h.executionStateStream.next({ current: { state: ExecutionState.Failed, errorMessages: [{ message: "x" }] } });

      expect(component.runError).toBe("Run failed: please fill in the required fields.");
    });

    it("does not blame required fields for a non-required validation error", () => {
      build(formViewWorkflow).ngOnInit();
      // A pattern failure, not an empty required field: the reader gets the engine message, not
      // "fill in the required fields".
      const form = new FormGroup({ v: new FormControl("abc", Validators.pattern(/^\d+$/)) });
      component.rendered = [{ form } as any];

      h.executionStateStream.next({ current: { state: ExecutionState.Failed, errorMessages: [{ message: "boom" }] } });

      expect(component.runError).toBe("Run failed: boom");
    });

    it("keeps a short human message, dropping the exception prefix", () => {
      build(formViewWorkflow).ngOnInit();

      h.executionStateStream.next({
        current: {
          state: ExecutionState.Failed,
          errorMessages: [{ message: "java.lang.RuntimeException: too many rows" }],
        },
      });

      expect(component.runError).toBe("Run failed: too many rows");
    });

    it("collapses an opaque engine trace to a reload sentence", () => {
      build(formViewWorkflow).ngOnInit();

      h.executionStateStream.next({
        current: {
          state: ExecutionState.Failed,
          errorMessages: [{ message: "org.jooq.DataAccessException: SQL [..]" }],
        },
      });

      expect(component.runError).toBe("Run failed -- please reload and try again.");
    });

    it("collapses an empty error message to the reload sentence too", () => {
      build(formViewWorkflow).ngOnInit();

      h.executionStateStream.next({ current: { state: ExecutionState.Failed, errorMessages: [] } });

      expect(component.runError).toBe("Run failed -- please reload and try again.");
    });

    it("gives a generic tail when the message cleans down to nothing", () => {
      build(formViewWorkflow).ngOnInit();

      h.executionStateStream.next({
        current: { state: ExecutionState.Failed, errorMessages: [{ message: "requirement failed: " }] },
      });

      expect(component.runError).toBe("Run failed: please check your inputs and try again.");
    });
  });

  describe("inspecting a step read-only", () => {
    const withOp = () => {
      h.hasOperatorIds.add("op-1");
      h.graphOperators.push({ operatorID: "op-1", operatorType: "Filter" });
    };

    // Model a highlight the way the real graph does: the stream emits only the newly-highlighted
    // ids (the delta), while getCurrentHighlightedOperatorIDs returns the whole selection. So set
    // the full selection first, then emit the delta.
    const highlight = (full: string[], delta: string[] = full) => {
      h.highlightedIds.length = 0;
      h.highlightedIds.push(...full);
      h.highlightStream.next(delta);
    };

    it("turns highlighting on so a click selects a step", () => {
      build(formViewWorkflow).ngOnInit();
      expect(workflowActionService.setHighlightingEnabled).toHaveBeenCalledWith(true);
    });

    // The selection is the canvas's too: the wrapper holding it is handed over, not rebuilt, when
    // the views switch. A step chosen on the canvas is therefore already selected on arrival here,
    // and no stream will say so -- the panel stayed shut until the reader clicked a DIFFERENT step
    // (clicking the selected one emits nothing).
    it("opens the panel for the step the canvas had selected, with no click of its own", () => {
      withOp();
      h.highlightedIds.push("op-1");

      build(formViewWorkflow).ngOnInit();

      expect(component.selectedOperatorId).toBe("op-1");
    });

    it("arrives with no panel when the canvas had nothing, or more than one step, selected", () => {
      withOp();
      h.hasOperatorIds.add("op-2");
      h.graphOperators.push({ operatorID: "op-2", operatorType: "Filter" });
      // Seeded with a stale id, so a read that never happened would not pass as "undefined".
      let c = build(formViewWorkflow);
      c.selectedOperatorId = "op-1";
      c.ngOnInit();
      expect(c.selectedOperatorId).toBeUndefined();

      h.highlightedIds.push("op-1", "op-2");
      c = build(formViewWorkflow);
      c.selectedOperatorId = "op-1";
      c.ngOnInit();
      expect(c.selectedOperatorId).toBeUndefined();
    });

    it("opens the read-only panel for the clicked step", () => {
      build(formViewWorkflow).ngOnInit();
      withOp();

      highlight(["op-1"]);

      expect(component.selectedOperatorId).toBe("op-1");
    });

    it("never broadcasts editing itself: silence is delegated to the panel (actsAsEditor=false)", () => {
      build(formViewWorkflow).ngOnInit();
      withOp();

      highlight(["op-1"]);

      // The form component does not touch the co-editor channel at all; the panel is mounted with
      // [actsAsEditor]="false", which suppresses every write at the frame (the only writer).
      // The frame's suppression is covered in operator-property-edit-frame.component.spec.ts.
      expect(h.updateSharedModelAwareness).not.toHaveBeenCalled();
    });

    it("clears the selection when the clicked step is not on the graph", () => {
      build(formViewWorkflow).ngOnInit();
      (component as any).selectedOperatorId = "old";

      highlight(["ghost"]);

      expect(component.selectedOperatorId).toBeUndefined();
    });

    it("closes the panel when the canvas clears its highlight", () => {
      build(formViewWorkflow).ngOnInit();
      withOp();
      highlight(["op-1"]);

      h.highlightedIds.length = 0; // nothing highlighted any more
      h.unhighlightStream.next([]);

      expect(component.selectedOperatorId).toBeUndefined();
    });

    it("opens the panel on the one step left after dropping one of two selected", () => {
      build(formViewWorkflow).ngOnInit();
      withOp();
      h.hasOperatorIds.add("op-2");
      h.graphOperators.push({ operatorID: "op-2", operatorType: "Filter" });

      highlight(["op-1", "op-2"], ["op-2"]);
      expect(component.selectedOperatorId).toBeUndefined(); // two selected: no single step to show

      // Ctrl-clicking op-1 off leaves exactly one selected, which has to OPEN the panel. Only the
      // un-highlight stream fires here -- nothing was newly highlighted -- so that stream has to
      // apply the same rule as the highlight stream, not just test for an empty selection.
      h.highlightedIds.length = 0;
      h.highlightedIds.push("op-2");
      h.unhighlightStream.next(["op-1"]);

      expect(component.selectedOperatorId).toBe("op-2");
    });

    it("keeps the panel closed while more than one step is still highlighted", () => {
      build(formViewWorkflow).ngOnInit();
      withOp();
      highlight(["op-1", "op-2", "op-3"], ["op-2", "op-3"]);

      h.highlightedIds.splice(h.highlightedIds.indexOf("op-3"), 1); // two left
      h.unhighlightStream.next(["op-3"]);

      expect(component.selectedOperatorId).toBeUndefined();
    });

    it("dismisses the panel via the close button, dropping the highlight for co-editors too", () => {
      build(formViewWorkflow).ngOnInit();
      withOp();
      highlight(["op-1"]);

      component.closeOperatorPanel();

      // Through the action service, whose unhighlight also publishes the new selection on the
      // shared awareness channel. Calling the joint wrapper's method directly would drop the ring
      // locally and leave co-editors still seeing it on this reader's behalf.
      expect(h.serviceUnhighlightOperators).toHaveBeenCalledWith("op-1");
      expect(h.updateSharedModelAwareness).toHaveBeenCalledWith("highlighted", []);
      expect(component.selectedOperatorId).toBeUndefined();
    });

    it("ignores a multi-select highlight, closing the panel (no single step to show)", () => {
      build(formViewWorkflow).ngOnInit();
      withOp();
      highlight(["op-1"]);
      expect(component.selectedOperatorId).toBe("op-1");

      // Shift-clicking a second step: the stream emits only the new id, but the full selection is
      // now two, so the panel closes rather than opening whichever was clicked last.
      highlight(["op-1", "op-2"], ["op-2"]);

      expect(component.selectedOperatorId).toBeUndefined();
    });
  });

  describe("the pointed-at step's result goes first", () => {
    // Three shown steps, all with a result, cards in the saved order a, b, c.
    const threeCards = () => {
      for (const id of ["a", "b", "c"]) {
        h.hasOperatorIds.add(id);
        h.graphOperators.push({ operatorID: id, operatorType: "Filter" });
        h.viewResultIds.add(id);
        h.anyResultIds.add(id);
      }
      formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [],
        shownResultIds: ["a", "b", "c"],
      });
      (component as any).readConfig();
      expect(component.resultIdsToShow).toEqual(["a", "b", "c"]);
    };

    const highlight = (full: string[], delta: string[] = full) => {
      h.highlightedIds.length = 0;
      h.highlightedIds.push(...full);
      h.highlightStream.next(delta);
    };

    /**
     * The order the reader sees. The cards keep their saved order in the document and are laid out
     * by `order` (see resultOrder), so that a chart's iframe is never moved and reloaded; sorting by
     * it here reads back what the column shows. `sort` is stable, so equal cards keep their order.
     */
    const asShown = () =>
      [...component.resultIdsToShow].sort((x, y) => component.resultOrder(x) - component.resultOrder(y));

    it("moves the selected step's card to the front, ringed; the others keep the saved order", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      expect(["a", "b", "c"].map(id => component.leadsResults(id))).toEqual([false, false, false]);

      highlight(["b"]);
      expect(asShown()).toEqual(["b", "a", "c"]);
      expect(["a", "b", "c"].map(id => component.leadsResults(id))).toEqual([false, true, false]);

      highlight(["c"]);
      expect(asShown()).toEqual(["c", "a", "b"]);
      expect(["a", "b", "c"].map(id => component.leadsResults(id))).toEqual([false, false, true]);
    });

    it("leaves the cards where they are when the clicked step has no card", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      h.hasOperatorIds.add("mid");
      h.graphOperators.push({ operatorID: "mid", operatorType: "Filter" }); // not shown
      highlight(["c"]);
      expect(asShown()).toEqual(["c", "a", "b"]);

      // The pointed-at step is now one without a card: nothing leads, so the usual order is back,
      // and no ring anywhere (not on the usual first card either).
      highlight(["mid"]);

      expect(asShown()).toEqual(["a", "b", "c"]);
      expect(component.shownResultIds).toEqual(["a", "b", "c"]); // the shown set itself is untouched
      expect(["a", "mid"].map(id => component.leadsResults(id))).toEqual([false, false]);
    });

    it("puts the cards back once the step is deselected: panel closed, empty canvas, or a multi-select", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      highlight(["b"]);
      expect(asShown()).toEqual(["b", "a", "c"]);

      component.closeOperatorPanel();
      expect(component.selectedOperatorId).toBeUndefined();
      expect(asShown()).toEqual(["a", "b", "c"]);
      expect(component.leadsResults("b")).toBe(false);

      // Clicking empty canvas: the un-highlight stream, nothing left selected.
      highlight(["b"]);
      h.highlightedIds.length = 0;
      h.unhighlightStream.next(["b"]);
      expect(asShown()).toEqual(["a", "b", "c"]);

      // Two selected: no single step is pointed at.
      highlight(["b"]);
      highlight(["a", "b"], ["a"]);
      expect(component.selectedOperatorId).toBeUndefined();
      expect(asShown()).toEqual(["a", "b", "c"]);
    });

    it("takes effect once the clicked step produces a result", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      h.anyResultIds.delete("c"); // c has not produced anything yet
      highlight(["c"]);
      expect(asShown()).toEqual(["a", "b"]);

      h.anyResultIds.add("c");

      expect(asShown()).toEqual(["c", "a", "b"]);
    });

    it("names every result a reader could have, hidden ones included, so they can come back", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      h.graphOperators.push({ operatorID: "off", operatorType: "Filter" });
      h.viewResultIds.add("off");
      (component as any).readConfig();
      expect(component.resultChoices.map(c => c.operatorID)).toEqual(["a", "b", "c", "off"]);
      expect(component.resultChoices.map(c => c.shown)).toEqual([true, true, true, false]);

      // Hidden on this page: the name stays, marked off, and its card goes.
      component.onToggleResult(component.resultChoices.find(c => c.operatorID === "b")!);

      expect(asShown()).toEqual(["a", "c"]);
      expect(component.resultChoices.find(c => c.operatorID === "b")?.shown).toBe(false);
    });

    it("a click on a result name selects that step on the preview, whose card then leads", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      (component as any).workflowEverOpened = true; // the strip's canvas has been built before
      const choice = (id: string) => component.resultChoices.find(c => c.operatorID === id)!;

      component.onChoiceClick(choice("b"));

      // Acted on at once, and it is the same selection a click on the step makes -- through the
      // action service, so co-editors see it too. The preview is left as it was.
      expect(h.serviceHighlightOperators).toHaveBeenCalledWith(false, "b");
      expect(h.updateSharedModelAwareness).toHaveBeenCalledWith("highlighted", ["b"]);
      expect(component.selectedOperatorId).toBe("b");
      expect(asShown()).toEqual(["b", "a", "c"]);
      expect(component.leadsResults("b")).toBe(true);

      component.onChoiceClick(choice("c"));
      expect(component.selectedOperatorId).toBe("c");
      expect(asShown()).toEqual(["c", "a", "b"]);

      // A deselection on the preview (empty canvas) ends the lead too, being the same selection.
      h.highlightedIds.length = 0;
      h.unhighlightStream.next(["c"]);
      expect(asShown()).toEqual(["a", "b", "c"]);
      expect(formBindingService.toggleShownResult).not.toHaveBeenCalled();
    });

    it("ignores the name of a hidden result: there is no card to bring up", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      (component as any).workflowEverOpened = true;
      h.graphOperators.push({ operatorID: "off", operatorType: "Filter" });
      h.viewResultIds.add("off");
      (component as any).readConfig();
      const off = component.resultChoices.find(c => c.operatorID === "off")!;
      expect(off.shown).toBe(false);

      component.onChoiceClick(off);

      expect(h.serviceHighlightOperators).not.toHaveBeenCalled();
      expect(component.selectedOperatorId).toBeUndefined();
      expect(component.resultIdsToShow).toEqual(["a", "b", "c"]);
    });

    it("hiding the selected step's result and showing it again puts its card back on top", () => {
      // The card at the front is the selected step's, so the two cannot drift apart: an earlier
      // revision kept the lead beside the selection, and after hide/show the name read as "already
      // leading" and let the step go instead of bringing the card back.
      build(formViewWorkflow).ngOnInit();
      threeCards();
      (component as any).workflowEverOpened = true;
      const choice = (id: string) => component.resultChoices.find(c => c.operatorID === id)!;
      component.onChoiceClick(choice("b"));
      expect(asShown()).toEqual(["b", "a", "c"]);

      component.onToggleResult(choice("b")); // hide it: its card goes, the step stays selected
      expect(asShown()).toEqual(["a", "c"]);
      expect(component.selectedOperatorId).toBe("b");

      component.onToggleResult(choice("b")); // show it again

      expect(asShown()).toEqual(["b", "a", "c"]);
      expect(component.leadsResults("b")).toBe(true);
    });

    // Shift-selecting two steps on the preview leaves neither of them THE selection, so a name click
    // has to make one. The wrapper drops an id it already holds before it would clear the others,
    // so without letting go first the click did nothing at all (Copilot on #9334).
    it("picks one step out of a multi-select, rather than doing nothing", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      highlight(["a", "b"]);
      expect(component.selectedOperatorId).toBeUndefined();
      expect(asShown()).toEqual(["a", "b", "c"]);

      component.onChoiceClick({ operatorID: "b", label: "b", shown: true });

      expect(h.serviceUnhighlightOperators).toHaveBeenCalledWith("a", "b");
      expect(h.serviceHighlightOperators).toHaveBeenCalledWith(false, "b");
      expect(component.selectedOperatorId).toBe("b");
      expect(asShown()).toEqual(["b", "a", "c"]);
    });

    it("clicking the name of the step already selected lets it go", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      (component as any).workflowEverOpened = true;
      const choice = (id: string) => component.resultChoices.find(c => c.operatorID === id)!;
      component.onChoiceClick(choice("b"));
      expect(component.selectedOperatorId).toBe("b");
      h.serviceHighlightOperators.mockClear();

      component.onChoiceClick(choice("b"));

      expect(h.serviceUnhighlightOperators).toHaveBeenCalledWith("b");
      expect(h.serviceHighlightOperators).not.toHaveBeenCalled();
      expect(component.selectedOperatorId).toBeUndefined();
      expect(asShown()).toEqual(["a", "b", "c"]);
      expect(component.leadsResults("b")).toBe(false);
    });

    it("leaves the preview as the reader had it, so the page does not move under the click", () => {
      vi.useFakeTimers();
      build(formViewWorkflow).ngOnInit();
      threeCards();
      expect(component.workflowOpen).toBe(false);

      component.onChoiceClick(component.resultChoices.find(c => c.operatorID === "b")!);

      // The step is selected and its card leads, but the strip stays closed: opening it would push
      // the picker and the results a third of the page down, away from the name just clicked.
      expect(h.serviceHighlightOperators).toHaveBeenCalledWith(false, "b");
      expect(component.selectedOperatorId).toBe("b");
      expect(asShown()).toEqual(["b", "a", "c"]);
      expect(component.workflowOpen).toBe(false);
      expect((component as any).workflowEverOpened).toBe(false);
      vi.useRealTimers();
    });

    it("a selected step without a card leads as soon as the author's list gives it one", () => {
      build(formViewWorkflow).ngOnInit();
      threeCards();
      h.hasOperatorIds.add("mid");
      h.graphOperators.push({ operatorID: "mid", operatorType: "Filter" });
      h.viewResultIds.add("mid");
      h.anyResultIds.add("mid");
      highlight(["mid"]);
      expect(asShown()).toEqual(["a", "b", "c"]);

      component.authoring = true;
      formBindingService.toggleShownResult.mockImplementation(() =>
        formBindingService.getConfig.mockReturnValue({
          instruction: undefined,
          fields: [],
          shownResultIds: ["mid", "a", "b", "c"],
        })
      );
      (component as any).rebuildResultChoices();
      component.onToggleResult(component.resultChoices.find(c => c.operatorID === "mid")!);

      expect(component.resultIdsToShow).toEqual(["mid", "a", "b", "c"]);
      expect(component.leadsResults("mid")).toBe(true);
    });

    it("editing, the eye sets the default everyone sees, and leads nothing by itself", () => {
      build(formViewWorkflow).ngOnInit();
      (component as any).workflowEverOpened = true;
      h.graphOperators.push({ operatorID: "mid", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.hasOperatorIds.add("mid");
      h.hasOperatorIds.add("last");
      h.viewResultIds.add("mid");
      h.terminalIds.add("last");
      h.anyResultIds.add("mid");
      h.anyResultIds.add("last");
      formBindingService.getConfig.mockReturnValue({ instruction: undefined, fields: [], shownResultIds: ["last"] });
      component.toggleAuthoring();
      // The service appends to the saved list; the re-read picks that up.
      formBindingService.toggleShownResult.mockImplementation(() =>
        formBindingService.getConfig.mockReturnValue({
          instruction: undefined,
          fields: [],
          shownResultIds: ["last", "mid"],
        })
      );

      component.onToggleResult(component.resultChoices.find(c => c.operatorID === "mid")!);

      expect(formBindingService.toggleShownResult).toHaveBeenCalledWith("mid", ["last"]);
      expect(component.resultIdsToShow).toEqual(["last", "mid"]); // the saved order, nothing leading
      expect(component.leadsResults("mid")).toBe(false);
      expect(h.serviceHighlightOperators).not.toHaveBeenCalled(); // the eye does not select

      // The name selects, in edit mode as well: an author can look at the step a result came from.
      component.onChoiceClick(component.resultChoices.find(c => c.operatorID === "mid")!);
      expect(h.serviceHighlightOperators).toHaveBeenCalledWith(false, "mid");
    });
  });

  describe("author mode", () => {
    it("enters edit mode: opens the workflow, enables modification, re-reads the config", () => {
      build(formViewWorkflow).ngOnInit();
      const read = vi.spyOn(component as any, "readConfig");

      component.toggleAuthoring();

      expect(component.authoring).toBe(true);
      expect(component.workflowOpen).toBe(true);
      expect(h.workflowActionService.enableWorkflowModification).toHaveBeenCalled();
      expect(read).toHaveBeenCalled();
    });

    it("leaves edit mode: collapses the workflow and locks modification back", () => {
      build(formViewWorkflow).ngOnInit();
      component.toggleAuthoring();
      (h.workflowActionService.disableWorkflowModification as any).mockClear();

      component.toggleAuthoring();

      expect(component.authoring).toBe(false);
      expect(component.workflowOpen).toBe(false);
      expect(h.workflowActionService.disableWorkflowModification).toHaveBeenCalled();
    });

    it("refuses to enter edit mode without write access, at the method and not only the button", () => {
      // The Edit button is not rendered for a reader, but every authoring action writes the shared
      // config, so the method itself is the boundary: a reader stays a reader whoever calls it.
      build({ ...formViewWorkflow, readonly: true }).ngOnInit();
      expect(component.canEdit).toBe(false);
      const read = vi.spyOn(component as any, "readConfig");

      component.toggleAuthoring();

      expect(component.authoring).toBe(false);
      expect(read).not.toHaveBeenCalled();
      expect(h.workflowActionService.enableWorkflowModification).not.toHaveBeenCalled();
    });

    it("always allows leaving edit mode, even if write access is gone", () => {
      build(formViewWorkflow).ngOnInit();
      component.toggleAuthoring();
      expect(component.authoring).toBe(true);
      component.canEdit = false;

      component.toggleAuthoring();

      expect(component.authoring).toBe(false);
      expect(h.workflowActionService.disableWorkflowModification).toHaveBeenCalled();
    });

    it("shows broken inputs to an author but never to a reader", () => {
      build(formViewWorkflow).ngOnInit();
      (component as any).parameters = [resolved("b", "B", { brokenReason: "gone" })];

      expect(component.visibleFields).toEqual([]);
      component.authoring = true;
      expect(component.visibleFields.length).toBe(1);
    });

    it("renders a broken input as an empty card carrying its reason", () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.formBindingService.resolveFields.mockReturnValue([resolved("b", "B", { brokenReason: "gone" })]);

      (component as any).readConfig();

      expect(component.rendered[0].fields).toEqual([]);
      expect(component.rendered[0].resolved.brokenReason).toBe("gone");
    });

    it("keeps an input whose operator is gone, in either mode, for the author to remove explicitly", () => {
      // Re-reading the config must not rewrite it. A broken input reaches the author as a card with
      // its reason (the two tests above) and leaves only through onRemoveBinding; dropping it on the
      // way in would be a silent config write and would hide where the input went.
      build(formViewWorkflow).ngOnInit();
      (component as any).loading = false;
      h.hasOperatorIds.add("op-1");
      h.formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [
          { id: "gone", operatorID: "removed" },
          { id: "b", operatorID: "op-1" },
        ],
      });

      (component as any).readConfig();
      component.authoring = true;
      (component as any).readConfig();

      expect(h.formBindingService.setFields).not.toHaveBeenCalled();
      expect(h.formBindingService.removeBinding).not.toHaveBeenCalled();
    });

    it("lists the final steps and the viewed and chosen intermediate steps, with their shown state", () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.graphOperators.push({ operatorID: "viewed-mid", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "chosen-mid", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "stale-pick", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "plain-mid", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.graphOperators.push({ operatorID: "last-off", operatorType: "Limit" });
      // Disabled steps keep their eye and can even be in the saved picks, but are left out of the run,
      // so neither is offered: featuring one could never show anyone anything.
      h.graphOperators.push({ operatorID: "off-viewed", operatorType: "Filter", isDisabled: true });
      h.graphOperators.push({ operatorID: "off-chosen", operatorType: "Filter", isDisabled: true });
      h.viewResultIds.add("viewed-mid");
      h.viewResultIds.add("chosen-mid");
      h.viewResultIds.add("off-viewed");
      h.terminalIds.add("last");
      h.terminalIds.add("last-off");
      // The author's saved list: last on, last-off left out, two intermediates and a disabled step.
      h.formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [],
        shownResultIds: ["chosen-mid", "stale-pick", "off-chosen", "last"],
      });

      (component as any).readConfig();

      const byId = new Map(component.resultChoices.map(c => [c.operatorID, c]));
      expect(byId.get("viewed-mid")).toMatchObject({ shown: false }); // has the eye, not on the list
      expect(byId.get("chosen-mid")).toMatchObject({ shown: true }); // eye and on the list
      // A listed step whose eye was turned off on the canvas stays offered (so it can be taken off the
      // list) but reads as off: the pill shows what is actually displayed, and nothing is produced for
      // it any more.
      expect(byId.get("stale-pick")).toMatchObject({ shown: false });
      expect(byId.has("plain-mid")).toBe(false); // no eye, not listed -> nothing to show, not offered
      // The final steps are always offered, under their plain name like any other step.
      expect(byId.get("last")).toMatchObject({ shown: true, label: "Limit" });
      expect(byId.get("last-off")).toMatchObject({ shown: false }); // left off the list by the author
      expect(byId.has("off-viewed")).toBe(false); // disabled: not in the run, eye or no eye
      expect(byId.has("off-chosen")).toBe(false); // disabled: not in the run, listed or not
    });

    it("adds a step to the picker the moment its eye is turned on, without a re-read", () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.graphOperators.push({ operatorID: "mid", operatorType: "Filter" });
      h.formBindingService.getConfig.mockReturnValue({ instruction: undefined, fields: [] });
      (component as any).readConfig();
      expect(component.resultChoices.map(c => c.operatorID)).not.toContain("mid");

      // The author gives "mid" the eye on the canvas: the view-result set changes, emitting no result
      // update, so the picker must react to that stream directly (or the option would not appear).
      h.viewResultIds.add("mid");
      h.viewResultChanged.next({});

      expect(component.resultChoices.map(c => c.operatorID)).toContain("mid");
    });

    it("builds the picker for a reader too, so they can reach and hide results", () => {
      build({ ...formViewWorkflow, readonly: true }).ngOnInit();
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.terminalIds.add("last");

      (component as any).readConfig();

      expect(component.resultChoices.map(c => c.operatorID)).toEqual(["last"]);
      expect(component.resultChoices[0].shown).toBe(true);
    });

    it("does not offer a reader a saved pick whose eye is off, since it could never show", () => {
      // The author's stale pick stays listed in edit mode so it can be un-picked (see above); for a
      // reader nothing is materialised for it, so a chip they could turn on to no effect is left out.
      build({ ...formViewWorkflow, readonly: true }).ngOnInit();
      h.graphOperators.push({ operatorID: "stale-pick", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "chosen-mid", operatorType: "Filter" });
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.viewResultIds.add("chosen-mid");
      h.terminalIds.add("last");
      h.formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [],
        shownResultIds: ["chosen-mid", "stale-pick"],
      });

      (component as any).readConfig();

      expect(component.resultChoices.map(c => c.operatorID).sort()).toEqual(["chosen-mid", "last"]);
    });

    it("in edit mode, a toggle sets the default for everyone, starting the saved list from the final steps", () => {
      // The service materialises the list on the first choice from the default handed in, which must
      // be the final steps as they are now (the one terminal rule), so what the author saw is kept.
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.graphOperators.push({ operatorID: "last", operatorType: "Limit" });
      h.terminalIds.add("last");
      const read = vi.spyOn(component as any, "readConfig");

      component.onToggleResult({ operatorID: "op-1", label: "Filter", shown: false });

      expect(h.formBindingService.toggleShownResult).toHaveBeenCalledWith("op-1", ["last"]);
      expect(read).toHaveBeenCalledTimes(1);
    });

    it("a writer merely viewing changes only their own view, like any reader", () => {
      build(formViewWorkflow).ngOnInit();
      expect(component.canEdit).toBe(true);
      expect(component.authoring).toBe(false);
      const read = vi.spyOn(component as any, "readConfig");

      component.onToggleResult({ operatorID: "op-1", label: "Filter", shown: false });

      expect(h.formBindingService.toggleShownResult).not.toHaveBeenCalled();
      expect(read).not.toHaveBeenCalled();
    });

    it("routes a removal through the binding service and re-reads", () => {
      build(formViewWorkflow).ngOnInit();
      const read = vi.spyOn(component as any, "readConfig");

      component.onRemoveBinding(resolved("n", "N", {}));

      expect(h.formBindingService.removeBinding).toHaveBeenCalledWith("n");
      expect(read).toHaveBeenCalledTimes(1);
    });

    it("saves help text without rebuilding the form (no readConfig on every keystroke)", () => {
      build(formViewWorkflow).ngOnInit();
      const read = vi.spyOn(component as any, "readConfig");

      component.onEditHelpText(resolved("n", "N", {}), "help");

      expect(h.formBindingService.updateBinding).toHaveBeenCalledWith("n", { helpText: "help" });
      expect(read).not.toHaveBeenCalled();
    });

    it("reorders the saved field the dragged card names, not the raw rendered index", () => {
      build(formViewWorkflow).ngOnInit();
      // rendered is shorter than the saved fields: 'b' rendered no card (its schema was unavailable).
      component.rendered = [{ resolved: { binding: { id: "a" } } }, { resolved: { binding: { id: "c" } } }] as any;
      h.formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [{ id: "a" }, { id: "b" }, { id: "c" }],
      });

      // Drag rendered[1] ("c", saved index 2) to the top (onto rendered[0] "a", saved index 0).
      component.onDrop({ previousIndex: 1, currentIndex: 0 } as any);

      expect(h.formBindingService.reorder).toHaveBeenCalledWith(2, 0);
    });

    it("moves a card one place from the keyboard through the same reorder as the drag", () => {
      build(formViewWorkflow).ngOnInit();
      // Three cards, but 'b' is not among the saved fields' neighbours in the same order (a saved
      // field that rendered no card sits between), so the move has to resolve by id, as the drag does.
      const cards = [
        { resolved: { binding: { id: "a" } } },
        { resolved: { binding: { id: "b" } } },
        { resolved: { binding: { id: "c" } } },
      ] as any;
      component.rendered = cards;
      h.formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [{ id: "a" }, { id: "hidden" }, { id: "b" }, { id: "c" }],
      });

      component.onMoveBinding(cards[1], -1); // 'b' (saved 2) up onto 'a' (saved 0)
      expect(h.formBindingService.reorder).toHaveBeenCalledWith(2, 0);

      // The move re-reads the config, which rebuilds `rendered` from the (mocked, empty) resolved
      // fields; put the cards back to move again.
      component.rendered = cards;
      component.onMoveBinding(cards[1], 1); // 'b' (saved 2) down onto 'c' (saved 3)
      expect(h.formBindingService.reorder).toHaveBeenCalledWith(2, 3);
    });

    it("moves nothing off either end", () => {
      build(formViewWorkflow).ngOnInit();
      const cards = [{ resolved: { binding: { id: "a" } } }, { resolved: { binding: { id: "b" } } }] as any;
      component.rendered = cards;
      h.formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [{ id: "a" }, { id: "b" }],
      });

      component.onMoveBinding(cards[0], -1);
      component.onMoveBinding(cards[1], 1);

      expect(h.formBindingService.reorder).not.toHaveBeenCalled();
    });

    it("drops a reorder whose card names a field the config no longer holds", () => {
      build(formViewWorkflow).ngOnInit();
      // A card left over from a config that has since changed: its binding is gone from the saved
      // fields, so neither end of the drag resolves. Reordering on those -1s would move the wrong
      // field, so the drag is dropped instead.
      component.rendered = [{ resolved: { binding: { id: "gone" } } }, { resolved: { binding: { id: "a" } } }] as any;
      h.formBindingService.getConfig.mockReturnValue({
        instruction: undefined,
        fields: [{ id: "a" }],
      });
      const read = vi.spyOn(component as any, "readConfig");

      component.onDrop({ previousIndex: 0, currentIndex: 1 } as any);

      expect(h.formBindingService.reorder).not.toHaveBeenCalled();
      expect(read).not.toHaveBeenCalled();
    });

    it("saves the instruction as the author types, and previews on demand", () => {
      build(formViewWorkflow).ngOnInit();
      component.instructionTitle = "T";
      component.instructionBody = "B";

      component.onInstructionChange();
      expect(h.formBindingService.updateConfig).toHaveBeenCalledWith({ instruction: { title: "T", body: "B" } });

      const render = vi.spyOn(component as any, "renderInstruction");
      component.setInstructionMode("write");
      expect(render).not.toHaveBeenCalled();
      component.setInstructionMode("preview");
      expect(component.instructionMode).toBe("preview");
      expect(render).toHaveBeenCalled();
    });

    it("wires the editable title to rename the input and a sub-field to rename or hide it", () => {
      build(formViewWorkflow).ngOnInit();
      component.authoring = true;
      h.hasOperatorIds.add("op-1");
      h.formBindingService.resolveFields.mockReturnValue([
        resolved("n", "N", {
          binding: { id: "n", operatorID: "op-1", propertyKey: "nested", displayName: "N", overrides: {} },
        }),
      ]);

      (component as any).readConfig();
      const root = component.rendered[0].fields[0] as any;
      const read = vi.spyOn(component as any, "readConfig");

      // The input's own title renames the whole binding.
      root.props.renameField("New name");
      expect(h.formBindingService.updateBinding).toHaveBeenCalledWith("n", { displayName: "New name" });

      // A sub-field's editable label renames it and its eye hides it, both keyed by path.
      const sub = root.fieldGroup[0];
      sub.props.renameField("Sub name");
      expect(h.formBindingService.setFieldOverride).toHaveBeenCalledWith("n", "sub", { displayName: "Sub name" });
      sub.props.setFieldHidden(true);
      expect(h.formBindingService.setFieldOverride).toHaveBeenCalledWith("n", "sub", { hidden: true });

      // Presentation only, shown by the wrapper itself: no rebuild, so the name box or the eye the
      // author is on is not replaced under their focus.
      expect(read).not.toHaveBeenCalled();
    });

    it("hands the focus to the next card's Remove after a removal, else the previous one's", async () => {
      build(formViewWorkflow).ngOnInit();
      const focused: string[] = [];
      // Only the focus targets are answered; the name-width measuring the page also runs off the host
      // gets null, as the harness gives it.
      (component as any).host = {
        nativeElement: {
          contains: () => true,
          querySelector: (selector: string) =>
            selector.startsWith(".remove[") ? { focus: () => focused.push(selector) } : null,
        },
      };
      const cards = [
        { resolved: { binding: { id: "a" } } },
        { resolved: { binding: { id: "b" } } },
        { resolved: { binding: { id: "c" } } },
      ] as any;

      component.rendered = cards;
      component.onRemoveBinding(cards[1].resolved);
      await new Promise(r => setTimeout(r, 10));
      expect(h.formBindingService.removeBinding).toHaveBeenCalledWith("b");
      expect(focused).toEqual(['.remove[data-binding="c"]']);

      // The last card has no next: its predecessor takes the focus.
      component.rendered = cards;
      component.onRemoveBinding(cards[2].resolved);
      await new Promise(r => setTimeout(r, 10));
      expect(focused[1]).toBe('.remove[data-binding="b"]');
    });

    it("names a card's controls with the author's name, else the property key", () => {
      build(formViewWorkflow).ngOnInit();

      expect(
        component.cardName({ resolved: { binding: { displayName: "File", propertyKey: "fileName" } } } as any)
      ).toBe("File");
      expect(component.cardName({ resolved: { binding: { displayName: "", propertyKey: "fileName" } } } as any)).toBe(
        "fileName"
      );
    });
  });
});
