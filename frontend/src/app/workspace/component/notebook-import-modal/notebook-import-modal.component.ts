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

import { Component, HostListener, inject, OnDestroy } from "@angular/core";
import { FormBuilder, FormControl, FormGroup, Validators, ReactiveFormsModule } from "@angular/forms";
import { NZ_MODAL_DATA, NzModalRef } from "ng-zorro-antd/modal";
import { NzUploadComponent, NzUploadFile } from "ng-zorro-antd/upload";
import { Observable } from "rxjs";
import { AsyncPipe, NgIf, NgFor, NgOptimizedImage } from "@angular/common";
import { NzFormModule } from "ng-zorro-antd/form";
import { NzSelectModule } from "ng-zorro-antd/select";
import { NzSpinComponent } from "ng-zorro-antd/spin";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzTabsComponent, NzTabComponent, NzTabDirective } from "ng-zorro-antd/tabs";
import { NzSegmentedComponent, NzSegmentedItemComponent } from "ng-zorro-antd/segmented";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { NotebookMigrationService } from "../../service/notebook-migration/notebook-migration.service";
import { folderRootName, pickedFilePath } from "../../service/notebook-migration/folder-assembly";
import { NotificationService } from "../../../common/service/notification/notification.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { MigrationLanguage } from "../../service/notebook-migration/migration-llm";

// Passed in via nzData. requestImport resolves true to close the modal, false to keep it open
// with the user's selection intact (bad file or a retryable failure). A folder is handed over as
// the whole picked list, which is also how the opener tells a folder from a single file.
export interface NotebookImportModalData {
  requestImport: (
    selection: NzUploadFile | NzUploadFile[],
    model: string,
    language: MigrationLanguage
  ) => Promise<boolean>;
}

export const R_DISABLED_TOOLTIP = "R is not enabled on this deployment.";

interface ImportUploadConfig {
  accept?: string;
  label: string;
  action: string;
  directory?: boolean;
}

interface ImportPaneContent {
  diagramSrc: string;
  diagramAlt: string;
  intro: string;
  referenceItem: string;
  upload: ImportUploadConfig;
}

type ImportTab = { title: string } & (
  | { kind: "notebook"; panesByLanguage: Record<MigrationLanguage, ImportPaneContent> }
  | { kind: "file" | "folder"; language: MigrationLanguage; pane: ImportPaneContent }
);

const SCRIPT_REFERENCE_ITEM = "A floating Jupyter window containing your script, divided into cells, for reference.";
const FOLDER_REFERENCE_ITEM =
  "A floating Jupyter window containing the file that runs your project, divided into cells, for reference.";
const NOTEBOOK_REFERENCE_ITEM = "A floating Jupyter window containing the uploaded notebook for reference.";

const IMPORT_TABS: readonly ImportTab[] = [
  {
    kind: "notebook",
    title: "Jupyter Notebook",
    panesByLanguage: {
      python: {
        diagramSrc: "assets/notebook_migration_tool/tool_popup_diagram.png",
        diagramAlt: "Notebook to Workflow",
        intro:
          "This tool converts a Python Jupyter Notebook into a Texera workflow using LLM capabilities. After you submit a notebook, the LLM service generates a corresponding Texera workflow. The conversion time depends on the notebook's complexity and can take 1-5 minutes. Once generation finishes, you are taken to the new workflow, which opens with:",
        referenceItem: NOTEBOOK_REFERENCE_ITEM,
        upload: { accept: ".ipynb", label: "Upload Python Jupyter Notebook", action: "Upload notebook" },
      },
      r: {
        diagramSrc: "assets/notebook_migration_tool/r_notebook_diagram.png",
        diagramAlt: "R Notebook to Workflow",
        intro:
          "This tool converts an R Jupyter Notebook into a Texera workflow using LLM capabilities. Every generated operator is an R UDF, so the computing unit that runs the workflow needs the texera-rudf package installed. The conversion time depends on the notebook's complexity and can take 1-5 minutes. Once generation finishes, you are taken to the new workflow, which opens with:",
        referenceItem: NOTEBOOK_REFERENCE_ITEM,
        upload: { accept: ".ipynb", label: "Upload R Jupyter Notebook", action: "Upload R notebook" },
      },
    },
  },
  {
    kind: "file",
    title: "Python File",
    language: "python",
    pane: {
      diagramSrc: "assets/notebook_migration_tool/python_file_diagram.png",
      diagramAlt: "Python File to Workflow",
      intro:
        "This tool converts a Python file into a Texera workflow using LLM capabilities. After you submit a script, the LLM service generates a corresponding Texera workflow. A script has no notebook cells, so the LLM also divides it into sections and records which section became which operator. The conversion time depends on the script's complexity and can take 1-5 minutes. Once generation finishes, you are taken to the new workflow, which opens with:",
      referenceItem: SCRIPT_REFERENCE_ITEM,
      upload: { accept: ".py", label: "Upload Python File", action: "Upload Python file" },
    },
  },
  {
    kind: "folder",
    title: "Python Folder",
    language: "python",
    pane: {
      diagramSrc: "assets/notebook_migration_tool/python_folder_diagram.png",
      diagramAlt: "Python Folder to Workflow",
      intro:
        "This tool converts a folder of Python files into a single Texera workflow using LLM capabilities. The folder's Python files are joined into one document, each behind a heading naming the file it came from, and sent together so the LLM can follow logic that crosses files. Code one file imports from another is copied into the operator that needs it. The conversion time depends on the folder's size and can take 1-5 minutes. Once generation finishes, you are taken to the new workflow, which opens with:",
      referenceItem: FOLDER_REFERENCE_ITEM,
      upload: { label: "Upload Python Folder", action: "Upload Python folder", directory: true },
    },
  },
  {
    kind: "file",
    title: "R File",
    language: "r",
    pane: {
      diagramSrc: "assets/notebook_migration_tool/r_file_diagram.png",
      diagramAlt: "R File to Workflow",
      intro:
        "This tool converts an R file into a Texera workflow using LLM capabilities. Every generated operator is an R UDF, so the computing unit that runs the workflow needs the texera-rudf package installed. A script has no notebook cells, so the LLM also divides it into sections and records which section became which operator. The conversion time depends on the script's complexity and can take 1-5 minutes. Once generation finishes, you are taken to the new workflow, which opens with:",
      referenceItem: SCRIPT_REFERENCE_ITEM,
      upload: { accept: ".R,.r", label: "Upload R File", action: "Upload R file" },
    },
  },
  {
    kind: "folder",
    title: "R Folder",
    language: "r",
    pane: {
      diagramSrc: "assets/notebook_migration_tool/r_folder_diagram.png",
      diagramAlt: "R Folder to Workflow",
      intro:
        "This tool converts a folder of R files into a single Texera workflow of R UDFs using LLM capabilities. The folder's R files are joined into one document, each behind a heading naming the file it came from, so the LLM can follow logic that crosses files. The conversion time depends on the folder's size and can take 1-5 minutes. Once generation finishes, you are taken to the new workflow, which opens with:",
      referenceItem: FOLDER_REFERENCE_ITEM,
      upload: { label: "Upload R Folder", action: "Upload R folder", directory: true },
    },
  },
];

// How long after the last rejected file a drop is treated as over: long enough that a slow
// directory walk stays one burst, short enough that a second drop is reported again.
export const DROP_REJECTION_LATCH_MS = 2000;

// Falls back to a count when the picker reported no path, so the row always says something
// was picked.
function describeFolderSelection(files: readonly NzUploadFile[]): string {
  const count = `${files.length} file${files.length === 1 ? "" : "s"}`;
  return folderRootName(pickedFilePath(files[0])) ?? count;
}

/**
 * The "AI Generate Workflow from Source Code" modal body: a tab per accepted input kind
 * (Jupyter notebook in Python or R, Python script, Python folder, R script, R folder), each with its own
 * diagram, description and upload control, over a shared model dropdown and footer.
 *
 * On Submit it hands the selection and model to requestImport and shows a loading state until
 * it resolves; the opener dispatches on a folder's list shape, or on a single file's extension.
 */
@Component({
  selector: "texera-notebook-import-modal",
  templateUrl: "./notebook-import-modal.component.html",
  styleUrls: ["./notebook-import-modal.component.scss"],
  imports: [
    NgIf,
    NgFor,
    AsyncPipe,
    NgOptimizedImage,
    ReactiveFormsModule,
    NzFormModule,
    NzSelectModule,
    NzSpinComponent,
    NzUploadComponent,
    NzButtonComponent,
    NzIconDirective,
    NzTabsComponent,
    NzTabComponent,
    NzTabDirective,
    NzSegmentedComponent,
    NzSegmentedItemComponent,
    NzTooltipDirective,
  ],
})
export class NotebookImportModalComponent implements OnDestroy {
  private readonly fb = inject(FormBuilder);
  private readonly modalRef = inject(NzModalRef);
  private readonly notebookMigrationService = inject(NotebookMigrationService);
  private readonly notificationService = inject(NotificationService);
  private readonly data: NotebookImportModalData = inject(NZ_MODAL_DATA);
  private readonly config = inject(GuiConfigService);

  public readonly importForm: FormGroup = this.fb.group({
    file: [null, Validators.required],
    model: ["", Validators.required],
  });

  // Drives the three model-dropdown states: pending (loading), a non-empty list (selectable),
  // and an empty list (no models available, e.g. the fetch failed or the feature is off).
  public readonly models$: Observable<{ name: string }[]> = this.notebookMigrationService.getAvailableModels();

  // The pane cross-fade reads as a flicker on a dense form, so only the ink bar animates.
  // Held as a field rather than an inline literal so the binding keeps a stable reference.
  public readonly tabAnimation = { inkBar: true, tabPane: false };

  public selectedTabIndex = 0;

  // A control rather than a field so the switch shows the right option when the tab re-renders.
  public readonly notebookLanguage = new FormControl<MigrationLanguage>("python", { nonNullable: true });

  public readonly importTabs = IMPORT_TABS;

  public readonly rDisabledTooltip = R_DISABLED_TOOLTIP;

  public paneFor(tab: ImportTab): ImportPaneContent {
    return tab.kind === "notebook" ? tab.panesByLanguage[this.notebookLanguage.value] : tab.pane;
  }

  public get rMigrationEnabled(): boolean {
    return this.config.env.rNotebookMigrationEnabled;
  }

  private get selectedTab(): ImportTab {
    return IMPORT_TABS[this.selectedTabIndex];
  }

  public get isFolderTab(): boolean {
    return this.selectedTab.kind === "folder";
  }

  public get language(): MigrationLanguage {
    const tab = this.selectedTab;
    return tab.kind === "notebook" ? this.notebookLanguage.value : tab.language;
  }

  /** What the upload row shows once something is picked, or null while nothing is. */
  public get selectionSummary(): string | null {
    const value = this.importForm.get("file")?.value;
    if (Array.isArray(value)) {
      return value.length === 0 ? null : `Selected folder: ${describeFolderSelection(value)}`;
    }
    return value?.name ? `Selected file: ${value.name}` : null;
  }

  /**
   * Switching tabs drops the selected file: the tabs accept different inputs, so carrying a
   * selection across would leave, say, an .ipynb staged under the Python folder tab.
   * The model stays selected because it applies to any of them.
   */
  public onTabChange(index: number): void {
    this.selectedTabIndex = index;
    this.clearSelection();
  }

  public clearSelection(): void {
    const fileControl = this.importForm.get("file");
    fileControl?.reset(null);
    fileControl?.updateValueAndValidity();
  }

  // ng-zorro delivers a dropped directory one pathless file at a time, so accepting one would
  // convert a single arbitrary file as the whole project. Latched for the burst, not rate-limited,
  // because walking a large tree outlasts any rate worth picking.
  private dropRejectionTimer: ReturnType<typeof setTimeout> | null = null;

  private rejectFolderDrop(): void {
    if (this.dropRejectionTimer === null) {
      this.notificationService.error("Drop is not supported for folders. Use the button to pick a folder.");
    } else {
      clearTimeout(this.dropRejectionTimer);
    }
    this.dropRejectionTimer = setTimeout(() => (this.dropRejectionTimer = null), DROP_REJECTION_LATCH_MS);
  }

  public beforeUpload = (file: NzUploadFile, fileList: NzUploadFile[]) => {
    // Only the directory picker reports a path. No path on the folder tab means this came from a
    // drop, which cannot be assembled into a folder, so nothing is staged.
    if (this.isFolderTab && pickedFilePath(file) === "") {
      this.rejectFolderDrop();
      return false;
    }

    // A directory pick calls this once per file with the same list, so the folder tab takes the
    // list and the guard below keeps a large folder from re-validating thousands of times.
    const selection = this.isFolderTab ? fileList : file;
    const control = this.importForm.get("file");
    if (control?.value !== selection) {
      this.importForm.patchValue({ file: selection });
      control?.markAsDirty();
      control?.updateValueAndValidity();
    }
    return false; // prevent auto upload
  };

  public onCancel(): void {
    this.modalRef.close();
  }

  // True while generation runs: guards against a second submit and drives the loading overlay.
  public isSubmitting = false;
  private startTime: number | null = null;
  private timerHandle: ReturnType<typeof setInterval> | null = null;

  public ngOnDestroy(): void {
    this.stopTimer();
    if (this.dropRejectionTimer !== null) {
      clearTimeout(this.dropRejectionTimer);
    }
  }

  public get formattedElapsedTime(): string {
    const diffMs = this.startTime === null ? 0 : Date.now() - this.startTime;
    const totalSeconds = Math.floor(diffMs / 1000);
    const minutes = Math.floor(totalSeconds / 60);
    const seconds = totalSeconds % 60;
    return `${minutes}:${seconds.toString().padStart(2, "0")}`;
  }

  // Empty body on purpose: the zone-patched event firing is itself what repaints the stopwatch,
  // so it catches up when the user returns to a backgrounded tab. Same reason as the timer below.
  @HostListener("document:visibilitychange")
  public onVisibilityChange(): void {}

  private startTimer(): void {
    this.stopTimer();
    this.startTime = Date.now();
    // Empty body: elapsed is computed from startTime; the zone-patched tick just triggers a repaint.
    this.timerHandle = setInterval(() => {}, 1000);
  }

  private stopTimer(): void {
    if (this.timerHandle !== null) {
      clearInterval(this.timerHandle);
      this.timerHandle = null;
    }
  }

  public async onSubmit(): Promise<void> {
    if (this.isSubmitting || !this.importForm.valid) return;
    const selection: NzUploadFile | NzUploadFile[] = this.importForm.get("file")?.value;
    const model: string = this.importForm.get("model")?.value;
    this.isSubmitting = true;
    this.startTimer();
    this.modalRef.updateConfig({ nzClosable: false, nzMaskClosable: false, nzKeyboard: false });
    try {
      // Close only on success, so a failure leaves the modal open with the selection preserved.
      if (await this.data.requestImport(selection, model, this.language)) {
        this.modalRef.close();
        return;
      }
      this.modalRef.updateConfig({ nzClosable: true, nzMaskClosable: true, nzKeyboard: true });
    } finally {
      this.isSubmitting = false;
      this.stopTimer();
    }
  }
}
