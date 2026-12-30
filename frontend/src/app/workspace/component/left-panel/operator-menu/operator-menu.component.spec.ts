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

import { testMacro } from "../../../../common/testing/macro-graph";
import { of, throwError } from "rxjs";
import { WorkflowPersistService } from "../../../../common/service/workflow-persist/workflow-persist.service";
import {
  mockOperatorGroup,
  mockScanSourceSchema,
} from "../../../service/operator-metadata/mock-operator-metadata.data";
import { UndoRedoService } from "../../../service/undo-redo/undo-redo.service";
import { DragDropService } from "../../../service/drag-drop/drag-drop.service";
import { ComponentFixture, fakeAsync, TestBed, tick } from "@angular/core/testing";
import { By } from "@angular/platform-browser";
import { BrowserAnimationsModule } from "@angular/platform-browser/animations";
import { OperatorMenuComponent } from "./operator-menu.component";
import { OperatorLabelComponent } from "./operator-label/operator-label.component";
import { OperatorMetadataService } from "../../../service/operator-metadata/operator-metadata.service";
import { StubOperatorMetadataService } from "../../../service/operator-metadata/stub-operator-metadata.service";
import { RouterTestingModule } from "@angular/router/testing";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { JointUIService } from "../../../service/joint-ui/joint-ui.service";
import { WorkflowUtilService } from "../../../service/workflow-graph/util/workflow-util.service";
import { NzDropDownModule } from "ng-zorro-antd/dropdown";
import { NzCollapseModule } from "ng-zorro-antd/collapse";
import type { NzAutocompleteOptionComponent } from "ng-zorro-antd/auto-complete";
import type * as joint from "jointjs";
import { commonTestProviders } from "../../../../common/testing/test-utils";

import { MacroService } from "../../../service/macro/macro.service";
import { macroType } from "../../../../common/util/workflow-macro";
import { MacroPanelComponent } from "./macro-panel.component";
import { NotificationService } from "../../../../common/service/notification/notification.service";

describe("OperatorPanelComponent", () => {
  let component: OperatorMenuComponent;
  let fixture: ComponentFixture<OperatorMenuComponent>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      providers: [
        {
          provide: OperatorMetadataService,
          useClass: StubOperatorMetadataService,
        },
        DragDropService,
        WorkflowActionService,
        UndoRedoService,
        WorkflowUtilService,
        JointUIService,
        ...commonTestProviders,
      ],
      imports: [
        OperatorMenuComponent,
        OperatorLabelComponent,
        NzDropDownModule,
        NzCollapseModule,
        BrowserAnimationsModule,
        RouterTestingModule.withRoutes([]),
      ],
    }).compileComponents();
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(OperatorMenuComponent);
    fixture.detectChanges();
    component = fixture.componentInstance;
  });

  it("pins the revision shown in search when selecting a macro", async () => {
    const actions = TestBed.inject(WorkflowActionService);
    const definition = testMacro("saved", actions.getWorkflowContent().operators, {
      ...actions.getWorkflowContent(),
      name: "Saved 清理",
      wid: 48,
      version: 36,
    });
    component.searchInputValue = "Saved 清理";
    component.onInput({ target: { value: "Saved 清理" } } as unknown as Event);
    expect(component.autocompleteOptions).toEqual([]);
    TestBed.inject(OperatorMetadataService).registerMacros([definition]);
    TestBed.inject(MacroService).library$.next([definition]);
    expect(component.autocompleteOptions.map(op => op.operatorType)).toContain(macroType(definition));
    const pin = vi.spyOn(TestBed.inject(MacroService), "pin").mockResolvedValue(definition);
    await component.onSelectionChange({ nzValue: component.autocompleteOptions[0] } as NzAutocompleteOptionComponent);
    expect(pin).toHaveBeenCalledWith(definition, 36);
    expect(
      actions
        .getTexeraGraph()
        .getAllOperators()
        .some(op => op.operatorType === macroType(definition))
    ).toBe(true);
    TestBed.inject(MacroService).library$.next([]);
    expect(component.autocompleteOptions).toEqual([]);
  });

  it("keeps the canvas unchanged when the server returns a different revision", async () => {
    const actions = TestBed.inject(WorkflowActionService);
    const definition = testMacro("Saved", [], { wid: 10, version: 8 });
    const macros = TestBed.inject(MacroService);
    TestBed.inject(OperatorMetadataService).registerMacros([definition]);
    macros.library$.next([definition]);
    vi.spyOn(macros, "pin").mockResolvedValue({ ...definition, version: 10 });
    const error = vi.spyOn(TestBed.inject(NotificationService), "error").mockImplementation(() => {});
    const before = actions.getWorkflowContent();
    component.onInput({ target: { value: "Saved" } } as unknown as Event);
    await component.onSelectionChange({ nzValue: component.autocompleteOptions[0] } as NzAutocompleteOptionComponent);
    expect(actions.getWorkflowContent()).toEqual(before);
    expect(error).toHaveBeenCalledWith(expect.stringMatching(/revision/i));
  });

  it("offers boundary operators only inside a macro and only while that role is missing", () => {
    const actions = TestBed.inject(WorkflowActionService);
    const types = ["MacroInput", "MacroOutput"];
    const schemas = types.map(type => TestBed.inject(OperatorMetadataService).getOperatorSchema(type));
    expect(component.availableOperators(schemas)).toEqual([]);
    actions.setMacroInterface({ id: "definition" });
    expect(component.availableOperators(schemas).map(op => op.operatorType)).toEqual(types);
    const operator = TestBed.inject(WorkflowUtilService).getNewOperatorPredicate("MacroInput");
    actions.addOperator(operator, { x: 0, y: 0 });
    expect(component.availableOperators(schemas).map(op => op.operatorType)).toEqual(["MacroOutput"]);
    actions.deleteOperatorsAndLinks([operator.operatorID]);
    expect(component.availableOperators(schemas).map(op => op.operatorType)).toEqual(types);
  });

  describe("Macros library", () => {
    let panel: MacroPanelComponent;
    let panelElement: HTMLElement;
    let actions: WorkflowActionService;
    const createButton = () => panelElement.querySelector<HTMLButtonElement>('[data-action="create"]')!;

    beforeEach(() => {
      const child = fixture.debugElement.query(By.directive(MacroPanelComponent));
      panel = child.componentInstance;
      panelElement = child.nativeElement;
      actions = TestBed.inject(WorkflowActionService);
      vi.spyOn(actions.getJointGraphWrapper(), "getCurrentHighlightedOperatorIDs").mockReturnValue(["leaf"]);
    });

    it("labels library tooltips with the workflow revision rather than its storage id", () => {
      const definition = { ...testMacro("macro", [], { version: 64, name: "Macro" }), revision: 2 };
      TestBed.inject(OperatorMetadataService).registerMacros([definition]);
      TestBed.inject(MacroService).library$.next([definition]);
      fixture.detectChanges();
      expect(panelElement.querySelector(".operator-label[title]")?.getAttribute("title")).toBe("Macro · Revision 2");
    });

    it("keeps creation controls before the library and shows the revision on the draggable name", () => {
      const name = "清理 · Price filter with a very long name";
      const definition = { ...testMacro("macro", [], { version: 64, name }), revision: 2 };
      TestBed.inject(OperatorMetadataService).registerMacros([definition]);
      TestBed.inject(MacroService).library$.next([definition]);
      fixture.detectChanges();
      const row = panelElement.querySelector<HTMLElement>(".cdk-drag")!;
      expect(createButton().compareDocumentPosition(row) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
      expect(row.title).toBe(name + " · Revision 2");
      expect(row.textContent).toContain(name);
      expect(row.querySelector("small")?.textContent).toContain("Revision 2");
      expect(row.textContent).not.toContain("64");
    });

    it("shows an empty library instead of offering a workflow as its own child", () => {
      vi.spyOn(actions, "getWorkflowMetadata").mockReturnValue({ ...actions.getWorkflowMetadata(), wid: 42 });
      TestBed.inject(MacroService).library$.next([testMacro("self", [], { wid: 42 })]);
      component.searchInputValue = "self";
      component.onInput({ target: { value: "self" } } as unknown as Event);
      expect(
        component.availableOperators(component.autocompleteOptions).some(op => op.operatorType.includes("self"))
      ).toBe(false);
      fixture.detectChanges();
      expect(panelElement.querySelector(".operator-label")).toBeNull();
      expect(panelElement.textContent).toContain("No saved macros yet");
      expect(panelElement.textContent).not.toContain("Drag a workflow");
    });

    it("distinguishes a failed catalog request from an empty library and recovers on refresh", async () => {
      const persist = TestBed.inject(WorkflowPersistService);
      vi.spyOn(TestBed.inject(NotificationService), "error").mockImplementation(() => {});
      vi.spyOn(persist, "retrieveMacroCatalog")
        .mockReturnValueOnce(throwError(() => new Error("offline")))
        .mockReturnValueOnce(of({ definitions: [], usages: [], errors: ["Unavailable"] }))
        .mockReturnValueOnce(of({ definitions: [], usages: [], errors: [] }));
      await panel.refresh();
      fixture.detectChanges();
      expect(panelElement.textContent).toContain("Could not load workflows");
      expect(panelElement.textContent).not.toContain("No saved macros yet");
      await panel.refresh();
      fixture.detectChanges();
      expect(panelElement.textContent).toContain("Some workflows are unavailable");
      expect(panelElement.textContent).not.toContain("No saved macros yet");
      await panel.refresh();
      fixture.detectChanges();
      expect(panelElement.textContent).toContain("No saved macros yet");
      expect(panelElement.textContent).not.toContain("Some workflows are unavailable");
    });

    it("explains empty selection and read-only state without hiding the library", () => {
      vi.mocked(actions.getJointGraphWrapper().getCurrentHighlightedOperatorIDs).mockReturnValue([]);
      fixture.detectChanges();
      expect(panelElement.textContent).toContain("No saved macros yet");
      expect(panelElement.textContent).toContain("Select operators on the canvas");
      expect(createButton().disabled).toBe(true);
      actions.disableWorkflowModification();
      fixture.detectChanges();
      expect(panelElement.textContent).toContain("Read-only workflow");
      expect(panelElement.querySelector(".ant-collapse-header")?.textContent).toContain("Macros");
    });

    it("submits a named selection from the keyboard and clears the name only after success", async () => {
      const create = vi
        .spyOn(TestBed.inject(MacroService), "createFromSelection")
        .mockResolvedValue(testMacro("macro", []));
      const notifications = TestBed.inject(NotificationService);
      const success = vi.spyOn(notifications, "success").mockImplementation(() => {});
      const error = vi.spyOn(notifications, "error").mockImplementation(() => {});
      panel.name = "清理 · café";
      actions.disableWorkflowModification();
      fixture.detectChanges();
      expect(createButton().disabled).toBe(true);
      actions.enableWorkflowModification();
      fixture.detectChanges();
      expect(panelElement.textContent).toContain("1 operator selected");
      panelElement.querySelector("form")!.dispatchEvent(new Event("submit", { cancelable: true }));
      await vi.waitFor(() => expect(success).toHaveBeenCalledWith("Macro created"));
      expect(create).toHaveBeenCalledWith("清理 · café");
      expect(panel.name).toBe("");
      create.mockRejectedValue(new Error("save failed"));
      panel.name = "Try again";
      await panel.create();
      expect(panel.name).toBe("Try again");
      expect(panel.busy).toBe(false);
      expect(error).toHaveBeenCalledWith("save failed");
    });

    it("keeps interface and usage controls out of the operator library", () => {
      expect(panelElement.textContent).not.toContain("Used by");
      expect(panelElement.querySelector('[data-action="add-input"]')).toBeNull();
      expect(panelElement.querySelector('[aria-label="Property target"]')).toBeNull();
    });
  });

  it("should create", () => {
    expect(component).toBeTruthy();
  });

  it("should search an operator by its user friendly name", () => {
    component.searchInputValue = "Source: Scan";
    component.onInput({ target: { value: "Source: Scan" } } as unknown as Event);

    expect(component.autocompleteOptions.length).toBe(1);
    expect(component.autocompleteOptions[0]).toBe(mockScanSourceSchema);
  });

  it("should support fuzzy search on operator user friendly name", () => {
    component.searchInputValue = "scan";
    component.onInput({ target: { value: "scan" } } as unknown as Event);

    expect(component.autocompleteOptions.length).toBe(1);
    expect(component.autocompleteOptions[0]).toBe(mockScanSourceSchema);
  });

  /**
   * The constructor's metadata subscription is what actually populates the panel, and none of it
   * was covered. It filters operator types out, buckets the rest by group, and sorts each bucket -
   * so a regression here silently drops operators from the palette or scrambles their order, with
   * no error anywhere.
   */
  describe("operator list construction", () => {
    it("buckets operators by their group name", () => {
      // Every listed operator must land under its own declared group; a grouping bug would show up
      // as an operator filed under the wrong key rather than as a crash.
      component.opList.forEach((operators, group) => {
        operators.forEach(op => expect(op.additionalMetadata.operatorGroupName).toBe(group));
      });
      expect(component.opList.get("Source")).toBeDefined();
      expect(component.opList.get("Analysis")).toBeDefined();
    });

    it("sorts each group by operatorType", () => {
      // The palette renders in Map order, so an unsorted (or differently sorted) group is a
      // visible reshuffle for users.
      component.opList.forEach(operators => {
        const types = operators.map(op => op.operatorType);
        expect(types).toEqual([...types].sort((a, b) => a.localeCompare(b)));
      });
    });

    it("excludes PythonUDF from both the palette and the search index", () => {
      // PythonUDF is filtered before the list is built AND before fuse.setCollection, so it must be
      // absent from both. Asserting only the palette would miss a filter applied in one place only.
      const listed = [...component.opList.values()].flat().map(op => op.operatorType);
      expect(listed).not.toContain("PythonUDF");

      component.onInput({ target: { value: "Python UDF" } } as unknown as Event);
      expect(component.autocompleteOptions.map(op => op.operatorType)).not.toContain("PythonUDF");
    });

    it("takes its group headings from the metadata, not from the operators present", () => {
      // groupNames drives the collapse panels; deriving it from opList instead would silently drop
      // a heading whenever a group happens to contain no operators.
      expect(component.groupNames).toEqual(mockOperatorGroup);
    });
  });

  describe("workflow modification state", () => {
    it("tracks whether the workflow may be modified", () => {
      const workflowActionService = TestBed.inject(WorkflowActionService);
      expect(component.canModify).toBe(true);

      // The palette disables drag-and-drop on this flag, so a stuck value lets a user drag
      // operators onto a read-only workflow.
      workflowActionService.disableWorkflowModification();
      expect(component.canModify).toBe(false);

      workflowActionService.enableWorkflowModification();
      expect(component.canModify).toBe(true);
    });
  });

  describe("selecting a search result", () => {
    it("places the operator relative to the current pan offset", fakeAsync(() => {
      const workflowActionService = TestBed.inject(WorkflowActionService);
      // Pretend the canvas has been panned; the new operator must land at a fixed point in view
      // space, which means subtracting the paper's translation rather than using raw coordinates.
      vi.spyOn(workflowActionService.getJointGraphWrapper(), "getMainJointPaper").mockReturnValue({
        translate: () => ({ tx: 100, ty: 25 }),
      } as unknown as joint.dia.Paper);
      const addOperator = vi.spyOn(workflowActionService, "addOperator");

      component.onSelectionChange({
        nzValue: mockScanSourceSchema,
      } as unknown as NzAutocompleteOptionComponent);

      expect(addOperator).toHaveBeenCalledTimes(1);
      expect(addOperator.mock.calls[0][1]).toEqual({ x: 300, y: 175 });
      tick(0);
    }));

    it("falls back to the untranslated point when no paper is attached", fakeAsync(() => {
      const workflowActionService = TestBed.inject(WorkflowActionService);
      vi.spyOn(workflowActionService.getJointGraphWrapper(), "getMainJointPaper").mockReturnValue(
        undefined as unknown as joint.dia.Paper
      );
      const addOperator = vi.spyOn(workflowActionService, "addOperator");

      component.onSelectionChange({
        nzValue: mockScanSourceSchema,
      } as unknown as NzAutocompleteOptionComponent);

      // The ?? 0 guards exist because the paper is absent until the editor mounts.
      expect(addOperator.mock.calls[0][1]).toEqual({ x: 400, y: 200 });
      tick(0);
    }));

    it("clears the search box asynchronously after the selection", fakeAsync(() => {
      const workflowActionService = TestBed.inject(WorkflowActionService);
      vi.spyOn(workflowActionService.getJointGraphWrapper(), "getMainJointPaper").mockReturnValue(
        undefined as unknown as joint.dia.Paper
      );
      component.searchInputValue = "scan";
      component.onInput({ target: { value: "scan" } } as unknown as Event);

      component.onSelectionChange({
        nzValue: mockScanSourceSchema,
      } as unknown as NzAutocompleteOptionComponent);

      // Deliberately still set right after the call: the clear is deferred through setTimeout
      // because ng-zorro re-displays the selected value if it is cleared synchronously.
      expect(component.searchInputValue).toBe("scan");

      tick(0);
      expect(component.searchInputValue).toBe("");
      expect(component.autocompleteOptions).toEqual([]);
    }));
  });

  it("should clear the search box when an operator from search box is dropped", () => {
    component.searchInputValue = "scan";
    component.onInput({ target: { value: "scan" } } as unknown as Event);

    const dragDropService = TestBed.inject(DragDropService);
    (dragDropService as any).operatorDroppedSubject.next();

    expect(component.searchInputValue).toBeFalsy();
  });
});
