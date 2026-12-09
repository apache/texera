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

import { ComponentFixture, TestBed } from "@angular/core/testing";
import { HttpClientTestingModule } from "@angular/common/http/testing";
import { NoopAnimationsModule } from "@angular/platform-browser/animations";
import { NZ_MODAL_DATA, NzModalRef } from "ng-zorro-antd/modal";
import { of, Subject } from "rxjs";
import { NzUploadFile } from "ng-zorro-antd/upload";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { By } from "@angular/platform-browser";

import {
  DROP_REJECTION_LATCH_MS,
  NotebookImportModalComponent,
  R_DISABLED_TOOLTIP,
} from "./notebook-import-modal.component";
import { NotebookMigrationService } from "../../service/notebook-migration/notebook-migration.service";
import { NotificationService } from "../../../common/service/notification/notification.service";
import { commonTestProviders } from "../../../common/testing/test-utils";
import { GuiConfigService } from "../../../common/service/gui-config.service";

describe("NotebookImportModalComponent", () => {
  let fixture: ComponentFixture<NotebookImportModalComponent>;
  let component: NotebookImportModalComponent;
  let notebookMigrationService: NotebookMigrationService;
  let modalRef: { close: ReturnType<typeof vi.fn>; updateConfig: ReturnType<typeof vi.fn> };
  // The opener-supplied gate; tests set its resolved value to drive close vs stay-open.
  let requestImport: ReturnType<typeof vi.fn>;

  // Configures the modal with the given models$ stream, then creates and renders it.
  async function createWith(models$: unknown, rNotebookMigrationEnabled = false): Promise<void> {
    await TestBed.configureTestingModule({
      imports: [NotebookImportModalComponent, HttpClientTestingModule, NoopAnimationsModule],
      providers: [
        { provide: NzModalRef, useValue: modalRef },
        { provide: NZ_MODAL_DATA, useValue: { requestImport } },
        ...commonTestProviders,
      ],
    }).compileComponents();
    TestBed.inject(GuiConfigService).env.rNotebookMigrationEnabled = rNotebookMigrationEnabled;

    notebookMigrationService = TestBed.inject(NotebookMigrationService);
    vi.spyOn(notebookMigrationService, "getAvailableModels").mockReturnValue(models$ as any);

    fixture = TestBed.createComponent(NotebookImportModalComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  }

  const root = (): HTMLElement => fixture.nativeElement as HTMLElement;
  // Once rendered, a tab pane stays in the DOM and is only hidden, so assert on the
  // active pane rather than the whole modal.
  const pane = (): HTMLElement => root().querySelector(".ant-tabs-tabpane-active") as HTMLElement;
  const activeFileInput = (): Element | null => pane().querySelector("input[type='file']");
  const submitButton = (): HTMLButtonElement =>
    root().querySelector(".import-modal-footer button[nzType='primary']") as HTMLButtonElement;
  const tabAt = (index: number): HTMLElement => root().querySelectorAll(".ant-tabs-tab")[index] as HTMLElement;

  const selectTab = (index: number): void => {
    component.onTabChange(index);
    fixture.detectChanges();
  };

  async function openModal(tab?: number, rNotebookMigrationEnabled = false): Promise<void> {
    await createWith(of([{ name: "gpt-4" }]), rNotebookMigrationEnabled);
    if (tab !== undefined) {
      selectTab(tab);
    }
  }

  function stageForm(file: unknown, model = "gpt-4", detect = false): void {
    component.importForm.setValue({ file, model });
    if (detect) {
      fixture.detectChanges();
    }
  }

  function deferImport(): (proceed: boolean) => void {
    let resolveRequest!: (proceed: boolean) => void;
    requestImport.mockReturnValue(new Promise<boolean>(resolve => (resolveRequest = resolve)));
    return resolveRequest;
  }

  beforeEach(() => {
    modalRef = { close: vi.fn(), updateConfig: vi.fn() };
    requestImport = vi.fn().mockResolvedValue(true);
  });

  it("renders the diagram and a usable model select once models load", async () => {
    await openModal();
    expect(root().querySelector("img[alt='Notebook to Workflow']")).not.toBeNull();
    expect(root().querySelector("nz-select")).not.toBeNull();
    expect(root().textContent).toContain("Select a model");
  });

  it("shows the loading spinner only while a submission is in flight", async () => {
    await openModal();
    const spinning = () => root().querySelector(".ant-spin-spinning") !== null;
    expect(spinning()).toBe(false);

    component.isSubmitting = true;
    fixture.detectChanges();
    expect(spinning()).toBe(true);
  });

  it("makes the form and footer inert and announces the overlay while submitting", async () => {
    await openModal();
    const form = () => root().querySelector(".import-modal-form");
    const footer = () => root().querySelector(".import-modal-footer");

    expect(form()?.hasAttribute("inert")).toBe(false);
    expect(footer()?.hasAttribute("inert")).toBe(false);

    component.isSubmitting = true;
    fixture.detectChanges();

    // While generating, the covered form and footer are pulled out of the focus/a11y tree,
    // and the overlay is a live region so its status is announced.
    expect(form()?.hasAttribute("inert")).toBe(true);
    expect(footer()?.hasAttribute("inert")).toBe(true);
    expect(root().querySelector(".import-modal-loading")?.getAttribute("role")).toBe("status");
  });

  it("shows the disabled 'no models available' select when the list is empty", async () => {
    await createWith(of([]));
    expect(root().textContent).toContain("No models available");
  });

  it("shows the loading select while models have not resolved yet", async () => {
    // A subject that never emits keeps the async pipe pending, so the loading branch renders.
    await createWith(new Subject());
    expect(root().textContent).toContain("Loading models...");
  });

  it("shows the selected file name once a file is on the form", async () => {
    await openModal();
    component.importForm.patchValue({ file: { name: "demo.ipynb" } });
    fixture.detectChanges();
    expect(root().textContent).toContain("Selected file: demo.ipynb");
  });

  it("beforeUpload stores the file on the form and prevents auto-upload", async () => {
    await openModal();
    const file = { name: "x.ipynb" } as NzUploadFile;

    const result = component.beforeUpload(file, [file]);

    expect(result).toBe(false);
    expect(component.importForm.get("file")?.value).toBe(file);
  });

  it("Submit is disabled until the form has both a file and a model", async () => {
    await openModal();

    // Empty form -> disabled.
    expect(submitButton().disabled).toBe(true);

    stageForm({ name: "x.ipynb" }, "gpt-4", true);
    expect(submitButton().disabled).toBe(false);
  });

  it("onSubmit asks the opener to import and closes when it proceeds", async () => {
    await openModal();
    const file = { name: "x.ipynb" } as NzUploadFile;
    stageForm(file);

    await component.onSubmit();

    expect(requestImport).toHaveBeenCalledWith(file, "gpt-4", "python");
    expect(modalRef.close).toHaveBeenCalled();
  });

  it("onSubmit keeps the modal open when the opener declines", async () => {
    // e.g. generation failed and the user can retry.
    requestImport.mockResolvedValue(false);
    await openModal();
    stageForm({ name: "x.ipynb" } as NzUploadFile);

    await component.onSubmit();

    expect(requestImport).toHaveBeenCalled();
    expect(modalRef.close).not.toHaveBeenCalled();
  });

  it("locks the modal shut while generating and restores the close controls on failure", async () => {
    const resolveRequest = deferImport();
    await openModal();
    stageForm({ name: "x.ipynb" } as NzUploadFile);

    const submitting = component.onSubmit();
    // While generation is pending, the X, mask click, and ESC are disabled.
    expect(modalRef.updateConfig).toHaveBeenCalledWith({
      nzClosable: false,
      nzMaskClosable: false,
      nzKeyboard: false,
    });

    resolveRequest(false); // generation failed
    await submitting;
    // The modal stayed open, so the close controls are restored.
    expect(modalRef.updateConfig).toHaveBeenLastCalledWith({
      nzClosable: true,
      nzMaskClosable: true,
      nzKeyboard: true,
    });
    expect(modalRef.close).not.toHaveBeenCalled();
  });

  it("computes the elapsed time from the start timestamp as mm:ss", async () => {
    await openModal();
    // No generation started yet -> no start timestamp -> zero.
    expect(component.formattedElapsedTime).toBe("0:00");
    (component as any).startTime = 1000;
    vi.spyOn(Date, "now").mockReturnValue(1000 + 62_000);
    expect(component.formattedElapsedTime).toBe("1:02");
  });

  it("runs the stopwatch off wall-clock time while generating and stops the interval when done", async () => {
    const resolveRequest = deferImport();
    await openModal();
    stageForm({ name: "x.ipynb" } as NzUploadFile);

    vi.useFakeTimers();
    try {
      vi.setSystemTime(new Date(0));
      const submitting = component.onSubmit();
      expect(component.formattedElapsedTime).toBe("0:00");

      // Advancing the clock (even if the interval were throttled) yields the correct elapsed time.
      vi.advanceTimersByTime(75_000);
      expect(component.formattedElapsedTime).toBe("1:15");

      resolveRequest(false);
      await submitting;
      expect((component as any).timerHandle).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it("wires document visibilitychange to the host listener that repaints the stopwatch", async () => {
    await openModal();
    // Spying after creation still observes the call: the generated host handler resolves
    // ctx.onVisibilityChange at dispatch time. The method body is empty on purpose, so the
    // wiring is the only thing worth asserting.
    const handler = vi.spyOn(component, "onVisibilityChange");

    document.dispatchEvent(new Event("visibilitychange"));

    expect(handler).toHaveBeenCalled();
  });

  it("clears the stopwatch interval on destroy", async () => {
    await openModal();
    const clearSpy = vi.spyOn(globalThis, "clearInterval");
    (component as any).timerHandle = setInterval(() => {}, 1000);

    component.ngOnDestroy();

    expect(clearSpy).toHaveBeenCalled();
    expect((component as any).timerHandle).toBeNull();
  });

  it("ignores a second submit while the first is still pending", async () => {
    // A pending requestImport models the opener still showing its overwrite confirmation.
    const resolveRequest = deferImport();
    await openModal();
    stageForm({ name: "x.ipynb" } as NzUploadFile);

    const first = component.onSubmit();
    const second = component.onSubmit(); // double-click while the first is in flight

    expect(requestImport).toHaveBeenCalledTimes(1);
    expect(component.isSubmitting).toBe(true);

    resolveRequest(true);
    await Promise.all([first, second]);
  });

  it("re-enables submit after the opener declines, allowing another attempt", async () => {
    requestImport.mockResolvedValue(false);
    await openModal();
    stageForm({ name: "x.ipynb" } as NzUploadFile);

    await component.onSubmit();
    expect(component.isSubmitting).toBe(false);

    // The guard has cleared, so a second attempt is allowed and calls the opener again.
    await component.onSubmit();
    expect(requestImport).toHaveBeenCalledTimes(2);
  });

  it("onSubmit does nothing while the form is invalid", async () => {
    await openModal();
    stageForm(null, "");

    await component.onSubmit();

    expect(requestImport).not.toHaveBeenCalled();
    expect(modalRef.close).not.toHaveBeenCalled();
  });

  it("onCancel closes the modal without importing", async () => {
    await openModal();

    component.onCancel();

    expect(modalRef.close).toHaveBeenCalledWith();
    expect(requestImport).not.toHaveBeenCalled();
  });

  it("swaps the diagram, description and upload target when the Python tab is selected", async () => {
    await openModal();
    // The src is asserted, not just the alt: a wrong path would otherwise pass here and 404 in
    // the browser. ngSrc rewrites the attribute, so match on a suffix rather than the whole value.
    const diagramSrc = () => pane().querySelector("img")?.getAttribute("src") ?? "";

    expect(pane().querySelector("img[alt='Notebook to Workflow']")).not.toBeNull();
    expect(diagramSrc()).toContain("assets/notebook_migration_tool/tool_popup_diagram.png");
    expect(activeFileInput()?.getAttribute("accept")).toBe(".ipynb");

    selectTab(1);

    expect(pane().querySelector("img[alt='Notebook to Workflow']")).toBeNull();
    expect(pane().querySelector("img[alt='Python File to Workflow']")).not.toBeNull();
    expect(diagramSrc()).toContain("assets/notebook_migration_tool/python_file_diagram.png");
    expect(activeFileInput()?.getAttribute("accept")).toBe(".py");
    expect(pane().textContent).toContain("Upload Python File");
  });

  it("drops the selected file when switching tabs so it cannot be staged under the wrong extension", async () => {
    await openModal();
    stageForm({ name: "demo.ipynb" });

    selectTab(1);

    expect(component.importForm.get("file")?.value).toBeNull();
    // The model applies to either input, so it survives the switch.
    expect(component.importForm.get("model")?.value).toBe("gpt-4");
    expect(root().textContent).not.toContain("Selected file:");
  });

  it("enables Submit on the Python tab once a file and model are chosen", async () => {
    await openModal(1);
    // Switching tabs clears the file, so the form is incomplete until one is staged.
    expect(submitButton().disabled).toBe(true);

    stageForm({ name: "demo.py" }, "gpt-4", true);

    expect(submitButton().disabled).toBe(false);
  });

  it("submits a Python file to the opener the same way it submits a notebook", async () => {
    await openModal(1);
    const file = { name: "demo.py" } as NzUploadFile;
    stageForm(file);

    await component.onSubmit();

    expect(requestImport).toHaveBeenCalledWith(file, "gpt-4", "python");
    expect(modalRef.close).toHaveBeenCalledWith();
  });

  it("the footer Cancel button closes the modal", async () => {
    await openModal();
    const cancel = root().querySelector(".import-modal-footer button:not([nzType='primary'])") as HTMLButtonElement;

    // Clicked rather than calling onCancel(), so the template's click binding is exercised too.
    cancel.click();

    expect(modalRef.close).toHaveBeenCalledWith();
    expect(requestImport).not.toHaveBeenCalled();
  });

  it("the footer Submit button runs the import with the staged file and model", async () => {
    await openModal();
    const file = { name: "demo.ipynb" } as NzUploadFile;
    stageForm(file, "gpt-4", true);

    // Clicked rather than calling onSubmit(), so the template's click binding is exercised too.
    submitButton().click();
    await fixture.whenStable();

    expect(requestImport).toHaveBeenCalledWith(file, "gpt-4", "python");
    expect(modalRef.close).toHaveBeenCalledWith();
  });

  it("selects the Python tab from a click on its header, not just a direct call", async () => {
    await openModal();
    const headers = root().querySelectorAll(".ant-tabs-tab");
    expect(headers.length).toBe(5);

    (headers[1] as HTMLElement).click();
    // nz-tabs emits nzSelectedIndexChange from a microtask inside ngAfterContentChecked,
    // so the handler has not run until the queue drains.
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();

    expect(component.selectedTabIndex).toBe(1);
    expect(activeFileInput()?.getAttribute("accept")).toBe(".py");
  });

  it("restores the notebook upload target when switching back", async () => {
    await openModal(1);
    expect(activeFileInput()?.getAttribute("accept")).toBe(".py");

    component.onTabChange(0);
    stageForm({ name: "demo.ipynb" }, "gpt-4", true);

    expect(activeFileInput()?.getAttribute("accept")).toBe(".ipynb");
    expect(submitButton().disabled).toBe(false);
  });

  // One row per pane, so a diagram, text or upload setting wired to the wrong pane fails that pane's test.
  it.each([
    {
      tab: 0,
      src: "tool_popup_diagram.png",
      alt: "Notebook to Workflow",
      intro: "converts a Python Jupyter Notebook",
      reference: "the uploaded notebook",
      label: "Upload Python Jupyter Notebook",
      action: "Upload notebook",
      accept: ".ipynb",
      directory: false,
    },
    {
      tab: 0,
      language: "r",
      src: "r_notebook_diagram.png",
      alt: "R Notebook to Workflow",
      intro: "converts an R Jupyter Notebook",
      reference: "the uploaded notebook",
      label: "Upload R Jupyter Notebook",
      action: "Upload R notebook",
      accept: ".ipynb",
      directory: false,
    },
    {
      tab: 1,
      src: "python_file_diagram.png",
      alt: "Python File to Workflow",
      intro: "converts a Python file",
      reference: "containing your script",
      label: "Upload Python File",
      action: "Upload Python file",
      accept: ".py",
      directory: false,
    },
    {
      tab: 2,
      src: "python_folder_diagram.png",
      alt: "Python Folder to Workflow",
      intro: "converts a folder of Python files",
      reference: "the file that runs your project",
      label: "Upload Python Folder",
      action: "Upload Python folder",
      accept: null,
      directory: true,
    },
    {
      tab: 3,
      src: "r_file_diagram.png",
      alt: "R File to Workflow",
      intro: "converts an R file",
      reference: "containing your script",
      label: "Upload R File",
      action: "Upload R file",
      accept: ".R,.r",
      directory: false,
    },
    {
      tab: 4,
      src: "r_folder_diagram.png",
      alt: "R Folder to Workflow",
      intro: "converts a folder of R files",
      reference: "the file that runs your project",
      label: "Upload R Folder",
      action: "Upload R folder",
      accept: null,
      directory: true,
    },
  ])("renders the $alt pane from its own catalog entry", async row => {
    await openModal(row.tab, true);
    if (row.language === "r") {
      component.notebookLanguage.setValue("r");
      fixture.detectChanges();
    }

    const img = pane().querySelector("img");
    expect(img?.getAttribute("alt")).toBe(row.alt);
    expect(img?.getAttribute("src")).toContain(`assets/notebook_migration_tool/${row.src}`);
    expect(pane().querySelector(".import-modal-text")?.textContent).toContain(row.intro);
    expect(pane().querySelector(".import-modal-list li:last-child")?.textContent).toContain(row.reference);
    expect(pane().querySelector(".import-modal-label")?.textContent?.trim()).toBe(row.label);
    expect(pane().querySelector(".import-modal-upload-row button")?.getAttribute("aria-label")).toBe(row.action);
    expect(activeFileInput()?.getAttribute("accept") || null).toBe(row.accept);
    expect(activeFileInput()?.hasAttribute("webkitdirectory")).toBe(row.directory);
  });

  describe("Python folder tab", () => {
    // What beforeUpload actually receives: ng-zorro's attachUid tacks a uid onto the browser File
    // and hands that over. originFileObj is only set later, when it builds the display list, so a
    // fixture that wraps the File does not exercise the path the real picker takes.
    function pickedFile(relativePath: string): NzUploadFile {
      const file = new File([""], relativePath.split("/").pop() ?? relativePath);
      Object.defineProperty(file, "webkitRelativePath", { value: relativePath });
      (file as unknown as NzUploadFile).uid = relativePath;
      return file as unknown as NzUploadFile;
    }

    // The wrapped shape, which the same code has to keep reading.
    function wrappedFile(relativePath: string): NzUploadFile {
      const file = pickedFile(relativePath);
      return { uid: relativePath, name: file.name, originFileObj: file } as unknown as NzUploadFile;
    }

    it("renders its own diagram and a directory-picking input", async () => {
      await openModal(2);

      expect(pane().querySelector("img[alt='Python Folder to Workflow']")).not.toBeNull();
      // webkitdirectory is what makes the picker select a folder rather than a file.
      expect(activeFileInput()?.hasAttribute("webkitdirectory")).toBe(true);
      // No accept filter, so a folder with no .py still reaches the service, which explains why.
      expect(activeFileInput()?.getAttribute("accept")).toBeFalsy();
    });

    it("stores the whole picked list, not the single file it was called with", async () => {
      await openModal(2);
      const files = [pickedFile("proj/main.py"), pickedFile("proj/pkg/train.py")];

      const result = component.beforeUpload(files[0], files);

      expect(result).toBe(false);
      expect(component.importForm.get("file")?.value).toBe(files);
    });

    it("patches the form once for a whole directory pick", async () => {
      await openModal(2);
      const files = [pickedFile("proj/a.py"), pickedFile("proj/b.py"), pickedFile("proj/c.py")];
      const patch = vi.spyOn(component.importForm, "patchValue");

      // The picker calls beforeUpload once per file, handing the same list every time.
      files.forEach(file => component.beforeUpload(file, files));

      expect(patch).toHaveBeenCalledTimes(1);
    });

    it("names the selected folder rather than listing its files", async () => {
      await openModal(2);
      component.importForm.patchValue({ file: [pickedFile("proj/main.py"), pickedFile("proj/pkg/train.py")] });
      fixture.detectChanges();

      expect(root().textContent).toContain("Selected folder: proj");
    });

    it("names the folder just the same when the file arrives wrapped", async () => {
      await openModal(2);
      component.importForm.patchValue({ file: [wrappedFile("proj/main.py")] });
      fixture.detectChanges();

      expect(root().textContent).toContain("Selected folder: proj");
    });

    it("hands the whole list to requestImport on submit", async () => {
      await openModal(2);
      const files = [pickedFile("proj/main.py")];
      stageForm(files);

      await component.onSubmit();

      expect(requestImport).toHaveBeenCalledWith(files, "gpt-4", "python");
      expect(modalRef.close).toHaveBeenCalledWith();
    });

    // A dropped directory reaches beforeUpload one file at a time, each in its own one-element
    // list, and ng-zorro attaches no path to any of them. Modelled exactly, because the picker
    // fixtures above would never catch this.
    function droppedFile(name: string): NzUploadFile {
      const file = new File([""], name);
      (file as unknown as NzUploadFile).uid = name;
      return file as unknown as NzUploadFile;
    }

    it("stages nothing when a folder is dropped instead of picked", async () => {
      await openModal(2);
      const dropped = [droppedFile("main.py"), droppedFile("train.py")];

      dropped.forEach(file => expect(component.beforeUpload(file, [file])).toBe(false));
      fixture.detectChanges();

      // Accepting one would convert a single arbitrary file as if it were the whole project.
      expect(component.importForm.get("file")?.value).toBeNull();
      expect(root().textContent).not.toContain("Selected folder");
    });

    it("tells the user once per drop, not once per dropped file", async () => {
      await openModal(2);
      const error = vi.spyOn(TestBed.inject(NotificationService), "error").mockImplementation(() => {});
      const dropped = Array.from({ length: 5 }, (_unused, index) => droppedFile(`f${index}.py`));

      dropped.forEach(file => component.beforeUpload(file, [file]));

      expect(error).toHaveBeenCalledTimes(1);
      expect(error.mock.calls[0][0]).toContain("Drop is not supported");
    });

    it("keeps the message latched however long the directory walk takes", async () => {
      vi.useFakeTimers();
      try {
        await openModal(2);
        const error = vi.spyOn(TestBed.inject(NotificationService), "error").mockImplementation(() => {});

        // One slow walk: files keep arriving, each gap shorter than the latch but the whole
        // walk far longer, which is what a fixed throttle rate would get wrong.
        for (let index = 0; index < 5; index++) {
          component.beforeUpload(droppedFile(`f${index}.py`), [droppedFile(`f${index}.py`)]);
          vi.advanceTimersByTime(DROP_REJECTION_LATCH_MS - 500);
        }

        expect(error).toHaveBeenCalledTimes(1);

        // Once the burst goes quiet the latch releases, so a second drop is reported again.
        vi.advanceTimersByTime(DROP_REJECTION_LATCH_MS + 500);
        component.beforeUpload(droppedFile("again.py"), [droppedFile("again.py")]);

        expect(error).toHaveBeenCalledTimes(2);
      } finally {
        vi.useRealTimers();
      }
    });

    it("still accepts a dropped file on the single-file tabs", async () => {
      await openModal(1);
      const dropped = droppedFile("script.py");

      expect(component.beforeUpload(dropped, [dropped])).toBe(false);
      expect(component.importForm.get("file")?.value).toBe(dropped);
    });

    it("names a single picked file without the plural", async () => {
      await openModal(2);
      component.importForm.patchValue({ file: [{ uid: "1", name: "a.py" } as NzUploadFile] });
      fixture.detectChanges();

      expect(root().textContent).toContain("Selected folder: 1 file");
      expect(root().textContent).not.toContain("1 files");
    });

    it("shows nothing for an empty list, rather than naming a folder with no files", async () => {
      await openModal(2);
      component.importForm.patchValue({ file: [] });
      fixture.detectChanges();

      expect(component.selectionSummary).toBeNull();
      expect(root().textContent).not.toContain("Selected folder");
    });

    it("drops a folder selection when switching away", async () => {
      await openModal(2);
      component.importForm.patchValue({ file: [pickedFile("proj/main.py")] });

      selectTab(1);

      expect(component.importForm.get("file")?.value).toBeNull();
      expect(root().textContent).not.toContain("Selected folder");
    });
  });

  function tooltipOn(text: string) {
    const host = fixture.debugElement
      .queryAll(By.directive(NzTooltipDirective))
      .find(element => element.nativeElement.textContent.trim() === text);
    if (!host) throw new Error(`No tooltip host with text "${text}"`);
    return host.injector.get(NzTooltipDirective).title;
  }

  async function expectRTabDisabled(tabIndex: number, label: string): Promise<void> {
    await openModal();
    expect(tabAt(tabIndex).classList).toContain("ant-tabs-tab-disabled");
    expect(tooltipOn(label)).toBe(R_DISABLED_TOOLTIP);
  }

  async function expectRTabBlocked(tabIndex: number): Promise<void> {
    await openModal();
    (tabAt(tabIndex).querySelector(".ant-tabs-tab-btn") as HTMLElement).click();
    fixture.detectChanges();
    await fixture.whenStable();
    expect(component.selectedTabIndex).toBe(0);
  }

  describe("notebook language switch", () => {
    const option = (text: string) =>
      Array.from(pane().querySelectorAll("label[nz-segmented-item]")).find(
        label => label.textContent?.trim() === text
      ) as HTMLElement;
    const rTooltip = () => tooltipOn("R Notebook");

    it("defaults to Python and keeps the Python diagram", async () => {
      await openModal(undefined, true);

      expect(component.notebookLanguage.value).toBe("python");
      expect(component.language).toBe("python");
      expect(pane().querySelector("img[alt='Notebook to Workflow']")).not.toBeNull();
    });

    it("disables R with an explanation while the R flag is off", async () => {
      await openModal();

      expect(option("R Notebook").classList).toContain("ant-segmented-item-disabled");
      expect(rTooltip()).toBe(R_DISABLED_TOOLTIP);
    });

    it("enables R without a tooltip while the R flag is on", async () => {
      await openModal(undefined, true);

      expect(option("R Notebook").classList).not.toContain("ant-segmented-item-disabled");
      expect(rTooltip()).toBeNull();
    });

    it("switches to R notebooks and drops the staged notebook", async () => {
      await openModal(undefined, true);
      component.importForm.patchValue({ file: { name: "analysis.ipynb" } });

      option("R Notebook").click();
      fixture.detectChanges();

      expect(component.language).toBe("r");
      expect(pane().querySelector("img[alt='R Notebook to Workflow']")).not.toBeNull();
      expect(pane().textContent).toContain("Upload R Jupyter Notebook");
      expect(component.importForm.get("file")?.value).toBeNull();
    });

    it("keeps R selected when the tab is re-rendered", async () => {
      await openModal(undefined, true);
      component.notebookLanguage.setValue("r");
      selectTab(1);
      selectTab(0);

      expect(pane().querySelector("img[alt='R Notebook to Workflow']")).not.toBeNull();
    });

    it("uses each tab's own language outside the notebook tab", async () => {
      await openModal(undefined, true);
      component.notebookLanguage.setValue("r");

      component.onTabChange(1);

      expect(component.language).toBe("python");
    });

    it("submits R notebooks with the R language", async () => {
      await openModal(undefined, true);
      component.notebookLanguage.setValue("r");
      const file = { name: "analysis.ipynb" } as NzUploadFile;
      stageForm(file);

      await component.onSubmit();

      expect(requestImport).toHaveBeenCalledWith(file, "gpt-4", "r");
    });
  });

  describe("R File tab", () => {
    it("is shown but disabled with an explanation while the R flag is off", async () => {
      await expectRTabDisabled(3, "R File");
      expect(root().querySelectorAll(".ant-tabs-tab").length).toBe(5);
    });

    it("cannot be selected while the R flag is off", async () => {
      await expectRTabBlocked(3);
    });

    it("takes R files with the R language while the R flag is on", async () => {
      await openModal(3, true);

      expect(tabAt(3).classList).not.toContain("ant-tabs-tab-disabled");
      expect(tooltipOn("R File")).toBeNull();
      expect(pane().querySelector("img[alt='R File to Workflow']")).not.toBeNull();
      expect(activeFileInput()?.getAttribute("accept")).toBe(".R,.r");
      expect(component.language).toBe("r");
    });

    it("submits R files with the R language", async () => {
      await openModal(3, true);
      const file = { name: "analysis.R" } as NzUploadFile;
      stageForm(file);

      await component.onSubmit();

      expect(requestImport).toHaveBeenCalledWith(file, "gpt-4", "r");
    });
  });

  describe("R Folder tab", () => {
    it("is shown but disabled with an explanation while the R flag is off", async () => {
      await expectRTabDisabled(4, "R Folder");
    });

    it("cannot be selected while the R flag is off", async () => {
      await expectRTabBlocked(4);
    });

    it("picks a directory with the R language while the R flag is on", async () => {
      await openModal(4, true);

      expect(tabAt(4).classList).not.toContain("ant-tabs-tab-disabled");
      expect(tooltipOn("R Folder")).toBeNull();
      expect(pane().querySelector("img[alt='R Folder to Workflow']")).not.toBeNull();
      expect(activeFileInput()?.hasAttribute("webkitdirectory")).toBe(true);
      expect(component.isFolderTab).toBe(true);
      expect(component.language).toBe("r");
    });

    it("submits the whole R folder with the R language", async () => {
      await openModal(4, true);
      const files = [{ name: "main.R", webkitRelativePath: "proj/main.R" }] as unknown as NzUploadFile[];
      component.beforeUpload(files[0], files);
      component.importForm.patchValue({ model: "gpt-4" });

      await component.onSubmit();

      expect(requestImport).toHaveBeenCalledWith(files, "gpt-4", "r");
    });
  });
});
