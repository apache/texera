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
import { By } from "@angular/platform-browser";
import { of } from "rxjs";
import { NzOptionComponent, NzSelectComponent } from "ng-zorro-antd/select";
import { NZ_MODAL_DATA, NzModalRef } from "ng-zorro-antd/modal";
import { UserDatasetVersionFiletreeComponent } from "../../../dashboard/component/user/user-dataset/user-dataset-explorer/user-dataset-version-filetree/user-dataset-version-filetree.component";
import { DatasetSelectionModalComponent } from "./dataset-selection-modal.component";
import { DatasetService } from "../../../dashboard/service/user/dataset/dataset.service";
import { DashboardDataset } from "../../../dashboard/type/dashboard-dataset.interface";
import { DatasetVersion } from "../../../common/type/dataset";
import { DatasetFileNode } from "../../../common/type/datasetVersionFileTree";

const OWNER = "owner@x.com";

const dataset: DashboardDataset = {
  isOwner: true,
  ownerEmail: OWNER,
  dataset: {
    did: 10,
    name: "myds",
    ownerUid: 1,
    isPublic: false,
    isDownloadable: false,
    storagePath: undefined,
    description: "",
    creationTime: undefined,
    coverImage: undefined,
  },
  accessPrivilege: "WRITE",
  size: 0,
};

const version: DatasetVersion = {
  dvid: 100,
  did: 10,
  creatorUid: 1,
  name: "v1",
  versionHash: undefined,
  creationTime: undefined,
  fileNodes: undefined,
};

// A version's file nodes come back rooted at the resource-type node (LakeFSFileNode's
// fromLakeFSRepositoryCommittedObjects; parentDir is the parent's getFilePath), so a real
// node's path carries the prefix, and a dataset_file parameter is stored holding exactly that.
const fileNode: DatasetFileNode = { name: "a.csv", type: "file", parentDir: `/dataset/${OWNER}/myds/v1` };

describe("DatasetSelectionModalComponent", () => {
  let component: DatasetSelectionModalComponent;
  let fixture: ComponentFixture<DatasetSelectionModalComponent>;
  let modalData: { fileMode: boolean; selectedPath?: string | null };
  let modalRef: { close: ReturnType<typeof vi.fn> };
  let datasetService: {
    retrieveAccessibleDatasets: ReturnType<typeof vi.fn>;
    retrieveDatasetVersionList: ReturnType<typeof vi.fn>;
    retrieveDatasetVersionFileTree: ReturnType<typeof vi.fn>;
  };

  // Build the component after the test has configured `modalData`, so that
  // ngOnInit (run by detectChanges) sees the intended fileMode / selectedPath.
  function build(): void {
    fixture = TestBed.createComponent(DatasetSelectionModalComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  }

  beforeEach(async () => {
    modalData = { fileMode: false };
    modalRef = { close: vi.fn() };
    datasetService = {
      retrieveAccessibleDatasets: vi.fn().mockReturnValue(of([dataset])),
      retrieveDatasetVersionList: vi.fn().mockReturnValue(of([version])),
      retrieveDatasetVersionFileTree: vi.fn().mockReturnValue(of({ fileNodes: [fileNode], size: 0 })),
    };

    await TestBed.configureTestingModule({
      imports: [DatasetSelectionModalComponent],
      providers: [
        { provide: NZ_MODAL_DATA, useValue: modalData },
        { provide: NzModalRef, useValue: modalRef },
        { provide: DatasetService, useValue: datasetService },
      ],
    }).compileComponents();
  });

  it("creates and renders, loading the accessible datasets", () => {
    build();
    expect(component).toBeTruthy();
    expect(datasetService.retrieveAccessibleDatasets).toHaveBeenCalled();
    expect(component.datasets).toEqual([dataset]);
    // template rendered: the confirm button is disabled until a path is selected
    const button: HTMLButtonElement = fixture.nativeElement.querySelector("button[nz-button]");
    expect(button.disabled).toBe(true);
  });

  it("ngOnInit initializes selectedDataset and selectedVersion from data.selectedPath", () => {
    modalData.fileMode = true;
    modalData.selectedPath = `/dataset/${OWNER}/myds/v1`;

    build();

    expect(component.selectedDataset).toBe(dataset);
    expect(component.datasetVersions).toEqual([version]);
    expect(component.selectedVersion).toBe(version);
    expect(component.fileTree).toEqual([fileNode]);
    expect(datasetService.retrieveDatasetVersionList).toHaveBeenCalledWith(10);
    expect(datasetService.retrieveDatasetVersionFileTree).toHaveBeenCalledWith(10, 100);
  });

  it("ngOnInit also accepts a legacy unprefixed data.selectedPath", () => {
    modalData.fileMode = true;
    modalData.selectedPath = `/${OWNER}/myds/v1`;

    build();

    expect(component.selectedDataset).toBe(dataset);
    expect(component.selectedVersion).toBe(version);
  });

  it("onDatasetChange loads the version list and auto-selects a version in file mode", () => {
    modalData.fileMode = true;
    build();

    component.selectedDataset = dataset;
    component.onDatasetChange();

    expect(datasetService.retrieveDatasetVersionList).toHaveBeenCalledWith(10);
    expect(component.datasetVersions).toEqual([version]);
    expect(component.selectedVersion).toBe(version);
  });

  it("onVersionChange composes selectedPath from the dataset/version in non-file mode", () => {
    build(); // fileMode false

    component.selectedDataset = dataset;
    component.selectedVersion = version;
    component.onVersionChange();

    expect(datasetService.retrieveDatasetVersionFileTree).toHaveBeenCalledWith(10, 100);
    expect(component.fileTree).toEqual([fileNode]);
    expect(component.selectedPath).toBe(`/dataset/${OWNER}/myds/v1`);
  });

  // The two kinds answer with different things: a version picker is answered by the version it
  // is on, a file picker only by a file inside it.
  it("onVersionChange leaves a file picker without a path until a file is clicked", () => {
    modalData.fileMode = true;
    build();

    component.selectedDataset = dataset;
    component.selectedVersion = version;
    component.onVersionChange();

    expect(component.selectedPath).toBeUndefined();

    component.onFileSelected(fileNode);

    expect(component.selectedPath).toBe(`/dataset/${OWNER}/myds/v1/a.csv`);
  });

  it("onFileSelected sets selectedPath to the node's full path in file mode", () => {
    modalData.fileMode = true;
    build();

    component.onFileSelected(fileNode);

    expect(component.selectedPath).toBe(`/dataset/${OWNER}/myds/v1/a.csv`);
  });

  it("onConfirmSelection closes the modal with the selected path", () => {
    build();
    component.selectedPath = "/some/path";

    component.onConfirmSelection();

    expect(modalRef.close).toHaveBeenCalledWith("/some/path");
  });

  // Both handlers guard on a dataset (and a version) having been chosen, and behave
  // differently in the two modes; the cases above only drive the file-mode arms.
  it("onDatasetChange does nothing while no dataset is selected", () => {
    build();
    datasetService.retrieveDatasetVersionList.mockClear();
    component.selectedDataset = undefined;

    component.onDatasetChange();

    expect(datasetService.retrieveDatasetVersionList).not.toHaveBeenCalled();
    expect(component.fileTree).toEqual([]);
  });

  it("onDatasetChange loads the versions but auto-selects none in non-file mode", () => {
    build(); // modalData.fileMode is false by default
    component.selectedDataset = dataset;

    component.onDatasetChange();

    expect(datasetService.retrieveDatasetVersionList).toHaveBeenCalledWith(dataset.dataset.did);
    expect(component.datasetVersions).toEqual([version]);
    expect(component.selectedVersion).toBeUndefined();
  });

  it("onVersionChange does nothing while no version is selected", () => {
    build();
    component.selectedDataset = dataset;
    component.selectedVersion = undefined;
    datasetService.retrieveDatasetVersionFileTree.mockClear();

    component.onVersionChange();

    expect(datasetService.retrieveDatasetVersionFileTree).not.toHaveBeenCalled();
  });

  it("onFileSelected ignores the node in non-file mode", () => {
    build(); // fileMode false
    component.selectedPath = "/kept";

    component.onFileSelected(fileNode);

    expect(component.selectedPath).toBe("/kept");
  });

  /**
   * The tests above call the handlers directly, so the template's wiring never
   * ran: which dropdown writes which model, that picking a dataset re-runs the
   * version lookup, that the file tree's selection reaches the modal, and that
   * the Select button is what closes it. These drive the rendered controls.
   */
  describe("rendered modal", () => {
    /** A dataset shared with the user rather than owned by them. */
    const sharedDataset: DashboardDataset = {
      ...dataset,
      isOwner: false,
      accessPrivilege: "READ",
      ownerEmail: "someone@else.com",
      dataset: { ...dataset.dataset, did: 20, name: "sharedds" },
    };

    const sharedVersion: DatasetVersion = { ...version, dvid: 200, did: 20, name: "v9" };

    const selects = () => fixture.debugElement.queryAll(By.directive(NzSelectComponent));
    const confirmButton = () => fixture.nativeElement.querySelector("button[nz-button]") as HTMLButtonElement;

    /** The <nz-option>s the template's *ngFor produced for the given dropdown. */
    const optionsOf = (index: number): NzOptionComponent[] =>
      (selects()[index].componentInstance as NzSelectComponent).listOfNzOptionComponent.toArray();

    /**
     * The custom option content only mounts once the dropdown is open, and the
     * dropdown is a CDK overlay that lands in the document body rather than in
     * the fixture. Two change-detection passes: the first attaches the overlay
     * portal, the second renders the options into it.
     */
    function renderOptionRows(): HTMLElement[] {
      (selects()[0].componentInstance as NzSelectComponent).setOpenState(true);
      fixture.detectChanges();
      fixture.detectChanges();
      return Array.from(document.querySelectorAll(".cdk-overlay-container .dataset-row"));
    }

    it("labels an owned dataset OWNER and a shared one by its access privilege", () => {
      datasetService.retrieveAccessibleDatasets.mockReturnValue(of([dataset, sharedDataset]));
      build();

      const rows = renderOptionRows();

      expect(rows.map(row => row.querySelector(".dataset-name")!.textContent!.replace(/\s+/g, " ").trim())).toEqual([
        "#10 myds",
        "#20 sharedds",
      ]);
      expect(rows.map(row => row.querySelector(".access-level")!.textContent!.trim())).toEqual(["OWNER", "READ"]);
    });

    it("looks up the versions of whichever dataset the first dropdown reports", () => {
      datasetService.retrieveAccessibleDatasets.mockReturnValue(of([dataset, sharedDataset]));
      datasetService.retrieveDatasetVersionList.mockReturnValue(of([sharedVersion]));
      build();

      selects()[0].triggerEventHandler("ngModelChange", sharedDataset);
      fixture.detectChanges();

      expect(datasetService.retrieveDatasetVersionList).toHaveBeenCalledWith(20);
      // the version dropdown is repopulated from the newly chosen dataset
      expect(optionsOf(1).map(option => option.nzLabel)).toEqual(["v9"]);
    });

    it("enables the Select button once the second dropdown reports a version", () => {
      build(); // non-file mode: the path is composed from the dataset and version
      selects()[0].triggerEventHandler("ngModelChange", dataset);
      fixture.detectChanges();
      expect(confirmButton().disabled).toBe(true);

      selects()[1].triggerEventHandler("ngModelChange", version);
      fixture.detectChanges();

      expect(confirmButton().disabled).toBe(false);
    });

    it("disables Select again when another dataset is picked", () => {
      datasetService.retrieveAccessibleDatasets.mockReturnValue(of([dataset, sharedDataset]));
      build();
      selects()[0].triggerEventHandler("ngModelChange", dataset);
      selects()[1].triggerEventHandler("ngModelChange", version);
      fixture.detectChanges();
      expect(confirmButton().disabled).toBe(false);

      datasetService.retrieveDatasetVersionList.mockReturnValue(of([sharedVersion]));
      selects()[0].triggerEventHandler("ngModelChange", sharedDataset);
      fixture.detectChanges();

      expect(component.selectedVersion).toBeUndefined();
      expect(confirmButton().disabled).toBe(true);
    });

    it("drops the previous file when switching to a dataset with no versions in file mode", () => {
      datasetService.retrieveAccessibleDatasets.mockReturnValue(of([dataset, sharedDataset]));
      modalData.fileMode = true;
      modalData.selectedPath = `/dataset/${OWNER}/myds/v1`;
      build();
      fixture.debugElement
        .query(By.directive(UserDatasetVersionFiletreeComponent))
        .triggerEventHandler("selectedTreeNode", fileNode);
      fixture.detectChanges();
      expect(confirmButton().disabled).toBe(false);

      datasetService.retrieveDatasetVersionList.mockReturnValue(of([]));
      selects()[0].triggerEventHandler("ngModelChange", sharedDataset);
      fixture.detectChanges();

      expect(component.selectedPath).toBeUndefined();
      expect(confirmButton().disabled).toBe(true);
    });

    it("reopens on the file it was given only while that file is still in the version", () => {
      modalData.fileMode = true;
      modalData.selectedPath = `/dataset/${OWNER}/myds/v1/a.csv`;
      build();
      expect(component.selectedPath).toBe(`/dataset/${OWNER}/myds/v1/a.csv`);
      expect(confirmButton().disabled).toBe(false);
    });

    // A path that starts with the version is not proof the file exists: it may have been deleted
    // since, and confirming it would hand the run a file it cannot read.
    it("leaves nothing selected when the saved file is no longer in the version", () => {
      modalData.fileMode = true;
      modalData.selectedPath = `/dataset/${OWNER}/myds/v1/gone.csv`;
      build();
      expect(component.selectedPath).toBeUndefined();
      expect(confirmButton().disabled).toBe(true);
    });

    it("reselects the saved version when reopened in non-file mode", () => {
      modalData.selectedPath = `/dataset/${OWNER}/myds/v1`;
      build();

      expect(component.selectedVersion).toBe(version);
      expect(confirmButton().disabled).toBe(false);
      confirmButton().click();
      expect(modalRef.close).toHaveBeenCalledWith(`/dataset/${OWNER}/myds/v1`);
    });

    it("closes the modal with the composed path when Select is clicked", () => {
      build();
      selects()[0].triggerEventHandler("ngModelChange", dataset);
      selects()[1].triggerEventHandler("ngModelChange", version);
      fixture.detectChanges();

      confirmButton().click();

      expect(modalRef.close).toHaveBeenCalledWith(`/dataset/${OWNER}/myds/v1`);
    });

    // A file picker's answer is a file: landing on a version is not one, so Select stays
    // disabled until a row in the tree is clicked.
    it("holds a file picker at the version until a file is clicked", () => {
      modalData.fileMode = true;
      build();

      selects()[0].triggerEventHandler("ngModelChange", dataset);
      selects()[1].triggerEventHandler("ngModelChange", version);
      fixture.detectChanges();

      expect(confirmButton().disabled).toBe(true);

      fixture.debugElement
        .query(By.directive(UserDatasetVersionFiletreeComponent))
        .triggerEventHandler("selectedTreeNode", fileNode);
      fixture.detectChanges();

      expect(confirmButton().disabled).toBe(false);
      confirmButton().click();
      expect(modalRef.close).toHaveBeenCalledWith(`/dataset/${OWNER}/myds/v1/a.csv`);
    });

    /**
     * The window picks one of two things, never both: the version a version picker is on,
     * or one file for a file picker. It has to say which, and a click on a file where no
     * file can be held must leave the answer alone.
     */
    describe("what Select will return", () => {
      const summary = (): string | null => {
        const line = fixture.nativeElement.querySelector(".selection-summary") as HTMLElement | null;
        return line && line.textContent!.replace(/\s+/g, " ").trim();
      };

      const filetree = (): UserDatasetVersionFiletreeComponent =>
        fixture.debugElement.query(By.directive(UserDatasetVersionFiletreeComponent))
          .componentInstance as UserDatasetVersionFiletreeComponent;

      function pickFile(): void {
        fixture.debugElement
          .query(By.directive(UserDatasetVersionFiletreeComponent))
          .triggerEventHandler("selectedTreeNode", fileNode);
        fixture.detectChanges();
      }

      /** A click on a file row, through the tree's own mouse dispatch. */
      function clickFileRow(): void {
        filetree().tree.treeModel.roots[0].mouseAction("click", new MouseEvent("click"));
        fixture.detectChanges();
      }

      /** A dataset parameter: the version is the answer, its files only shown. */
      function buildVersionPicker(): void {
        build(); // fileMode false
        selects()[0].triggerEventHandler("ngModelChange", dataset);
        selects()[1].triggerEventHandler("ngModelChange", version);
        fixture.detectChanges();
      }

      /** A dataset-file parameter: a file inside the version is the only answer. */
      function buildFilePicker(): void {
        modalData.fileMode = true;
        build();
        selects()[0].triggerEventHandler("ngModelChange", dataset);
        selects()[1].triggerEventHandler("ngModelChange", version);
        fixture.detectChanges();
      }

      it("says nothing while there is nothing to return", () => {
        modalData.fileMode = true; // a file picker, with no file picked yet
        build();

        expect(summary()).toBeNull();
      });

      it("stands by a path handed in before a version is chosen, and names the file in it", () => {
        // The caller's saved value arrives before the pickers settle. With no version to measure it
        // against there is nothing to subtract, so the path stands as the file it names; the summary
        // line stays hidden until a dataset and version are on.
        modalData.fileMode = true;
        build();
        component.selectedPath = "/dataset/owner@x.com/myds/v1/a.csv";

        expect(component.selectedFilePath).toBe("/dataset/owner@x.com/myds/v1/a.csv");
        expect(component.selectedFileName).toBe("a.csv");
        expect(summary()).toBeNull();
      });

      it("names no file while a version picker is on its version", () => {
        buildVersionPicker();

        expect(component.selectedFilePath).toBeUndefined();
        expect(component.selectedFileName).toBe("");
      });

      it("names the version a version picker is on", () => {
        buildVersionPicker();

        expect(summary()).toBe("Selected: version v1 of myds");
      });

      it("names the file once a file picker is given one", () => {
        buildFilePicker();

        pickFile();

        expect(summary()).toBe("Selected: a.csv in version v1 of myds");
      });

      // A version picker shows the files of the version it is on so they can be looked at;
      // clicking one must not change what Select returns.
      it("leaves the version the answer when a file row is clicked in a version picker", () => {
        buildVersionPicker();

        clickFileRow();

        expect(component.selectedPath).toBe(`/dataset/${OWNER}/myds/v1`);
        expect(summary()).toBe("Selected: version v1 of myds");
        confirmButton().click();
        expect(modalRef.close).toHaveBeenCalledWith(`/dataset/${OWNER}/myds/v1`);
      });

      it("picks that file when the same row is clicked in a file picker", () => {
        buildFilePicker();

        clickFileRow();

        expect(component.selectedPath).toBe(`/dataset/${OWNER}/myds/v1/a.csv`);
        expect(summary()).toBe("Selected: a.csv in version v1 of myds");
      });

      // The saved version may be gone, or the user may switch dataset before any
      // version of the saved one is opened; either way the old file is not an answer.
      it("drops the caller's file when the version holding it is not the one opened", () => {
        datasetService.retrieveAccessibleDatasets.mockReturnValue(of([dataset, sharedDataset]));
        datasetService.retrieveDatasetVersionList.mockReturnValue(of([{ ...version, name: "v2" }]));
        modalData.fileMode = true;
        modalData.selectedPath = `/dataset/${OWNER}/myds/v1/a.csv`;

        build();

        expect(component.selectedPath).toBeUndefined();
        expect(summary()).toBeNull();
        expect(confirmButton().disabled).toBe(true);
      });

      it("reopens on the file the caller arrived naming", () => {
        modalData.fileMode = true;
        modalData.selectedPath = `/dataset/${OWNER}/myds/v1/a.csv`;
        build();

        expect(component.selectedPath).toBe(`/dataset/${OWNER}/myds/v1/a.csv`);
        expect(summary()).toBe("Selected: a.csv in version v1 of myds");
      });

      // FileResolver still takes the unprefixed dataset path, so a parameter saved before the
      // prefix existed still names a real file; the window has to reopen on it like any other.
      it("reopens on a legacy unprefixed file path too", () => {
        modalData.fileMode = true;
        modalData.selectedPath = `/${OWNER}/myds/v1/a.csv`;
        build();

        expect(summary()).toBe("Selected: a.csv in version v1 of myds");
        confirmButton().click();
        expect(modalRef.close).toHaveBeenCalledWith(`/${OWNER}/myds/v1/a.csv`);
      });
    });

    it("takes the path from the file tree's selection in file mode", () => {
      modalData.fileMode = true;
      modalData.selectedPath = `/dataset/${OWNER}/myds/v1`;
      build();

      fixture.debugElement
        .query(By.directive(UserDatasetVersionFiletreeComponent))
        .triggerEventHandler("selectedTreeNode", fileNode);
      fixture.detectChanges();

      expect(confirmButton().disabled).toBe(false);
      confirmButton().click();
      expect(modalRef.close).toHaveBeenCalledWith(`/dataset/${OWNER}/myds/v1/a.csv`);
    });
  });
});
