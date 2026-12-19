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

import { Component, inject, OnInit } from "@angular/core";
import { NZ_MODAL_DATA, NzModalRef } from "ng-zorro-antd/modal";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { DatasetFileNode, getFullPathFromDatasetFileNode } from "../../../common/type/datasetVersionFileTree";
import { DatasetVersion } from "../../../common/type/dataset";
import { ResourceType } from "../../../common/type/resource-type";
import { DashboardDataset } from "../../../dashboard/type/dashboard-dataset.interface";
import { DatasetService } from "../../../dashboard/service/user/dataset/dataset.service";
import { NzRowDirective, NzColDirective } from "ng-zorro-antd/grid";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzSelectComponent, NzOptionComponent } from "ng-zorro-antd/select";
import { FormsModule } from "@angular/forms";
import { NgFor, NgIf } from "@angular/common";
import { UserDatasetVersionFiletreeComponent } from "../../../dashboard/component/user/user-dataset/user-dataset-explorer/user-dataset-version-filetree/user-dataset-version-filetree.component";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { filterDatasetOption } from "./dataset-search.util";

// owner / dataset name / version name -- everything a version's own path holds,
// so anything longer names a file inside that version.
const VERSION_PATH_SEGMENT_COUNT = 3;

// TODO(dataset-prefix): require the prefix once all ml model support PRs are done.
function pathSegments(path: string): string[] {
  const segments = path.split("/").filter(part => part.length > 0);
  if ((Object.values(ResourceType) as string[]).includes(segments[0])) {
    segments.shift();
  }
  return segments;
}

function versionPathOf(dataset: DashboardDataset, version: DatasetVersion): string {
  return `/${ResourceType.Dataset}/${dataset.ownerEmail}/${dataset.dataset.name}/${version.name}`;
}

// The caller's file is still the answer only while the version holding it is the one open:
// the saved version may be gone, or the user may have switched dataset first.
function isFileUnder(path: string, versionPath: string): boolean {
  const segments = pathSegments(path);
  return (
    segments.length > VERSION_PATH_SEGMENT_COUNT &&
    segments.slice(0, VERSION_PATH_SEGMENT_COUNT).join("/") === pathSegments(versionPath).join("/")
  );
}

/**
 * Whether a file at `path` is in a version's file tree (a directory of that name is not a file).
 * Paths are compared by their segments, so a legacy unprefixed path matches the tree's prefixed one.
 */
function treeHasFile(nodes: readonly DatasetFileNode[] | undefined, path: string): boolean {
  const wanted = pathSegments(path).join("/");
  return (nodes ?? []).some(
    node =>
      (node.type === "file" && pathSegments(getFullPathFromDatasetFileNode(node)).join("/") === wanted) ||
      treeHasFile(node.children, path)
  );
}

@UntilDestroy()
@Component({
  templateUrl: "dataset-selection-modal.component.html",
  styleUrls: ["dataset-selection-modal.component.scss"],
  imports: [
    NzRowDirective,
    NzSpaceCompactItemDirective,
    NzSelectComponent,
    NzColDirective,
    FormsModule,
    NgFor,
    NgIf,
    NzOptionComponent,
    UserDatasetVersionFiletreeComponent,
    NzButtonComponent,
    NzWaveDirective,
    ɵNzTransitionPatchDirective,
  ],
})
export class DatasetSelectionModalComponent implements OnInit {
  // The two things this window picks, and nothing between them: with `fileMode` off it answers
  // with a version's own path, and a file in that version is only there to be looked at; with it
  // on the answer is one file, and the version alone leaves Select disabled.
  private readonly data = inject(NZ_MODAL_DATA) as {
    fileMode: boolean;
    selectedPath?: string | null;
  };

  datasets: ReadonlyArray<DashboardDataset> = [];
  datasetVersions: ReadonlyArray<DatasetVersion> = [];
  fileTree: DatasetFileNode[] = [];
  selectedDataset?: DashboardDataset;
  selectedVersion?: DatasetVersion;
  selectedPath?: string;

  // The file the caller arrived naming, consumed by the first onVersionChange so that
  // reopening on a parameter that already names a file reopens on that file, not on
  // its version. Later version switches land on a different version's files.
  private savedFilePath?: string;

  constructor(
    private modalRef: NzModalRef,
    private datasetService: DatasetService
  ) {}

  // Search filter for the dataset dropdown: matches the typed text against both the
  // dataset name and its numeric id (shown as `#<id>`). See filterDatasetOption.
  datasetFilterOption = filterDatasetOption;

  ngOnInit() {
    this.datasetService
      .retrieveAccessibleDatasets()
      .pipe(untilDestroyed(this))
      .subscribe(datasets => {
        this.datasets = datasets;
        const selectedPath = this.data.selectedPath;
        if (selectedPath) {
          const segments = pathSegments(selectedPath);
          const [ownerEmail, datasetName, versionName] = segments;
          if (this.data.fileMode && segments.length > VERSION_PATH_SEGMENT_COUNT) {
            this.savedFilePath = selectedPath;
          }
          this.selectedDataset = this.datasets.find(
            dataset => dataset.ownerEmail === ownerEmail && dataset.dataset.name === datasetName
          );
          this.onDatasetChange(versionName);
        }
      });
  }

  onDatasetChange(versionName?: string) {
    this.fileTree = [];
    this.selectedVersion = undefined;
    this.selectedPath = undefined;
    if (this.selectedDataset?.dataset.did !== undefined) {
      this.datasetService
        .retrieveDatasetVersionList(this.selectedDataset.dataset.did)
        .pipe(untilDestroyed(this))
        .subscribe(versions => {
          this.datasetVersions = versions;
          const savedVersion = versions.find(version => version.name === versionName);
          this.selectedVersion = this.data.fileMode ? savedVersion ?? versions[0] : savedVersion;
          if (this.selectedVersion) {
            this.onVersionChange();
          }
        });
    }
  }

  onVersionChange() {
    if (this.selectedDataset?.dataset.did !== undefined && this.selectedVersion?.dvid !== undefined) {
      this.selectedPath = undefined;
      const savedFilePath = this.savedFilePath;
      this.savedFilePath = undefined;
      const versionPath = versionPathOf(this.selectedDataset, this.selectedVersion);
      if (!this.data.fileMode) {
        this.selectedPath = versionPath;
      }
      this.datasetService
        .retrieveDatasetVersionFileTree(this.selectedDataset.dataset.did, this.selectedVersion.dvid)
        .pipe(untilDestroyed(this))
        .subscribe(data => {
          this.fileTree = data.fileNodes;
          // The file the window was given is reselected only once the version's tree says it is
          // still there: a path that merely starts with the version could name a file deleted
          // since, and the picker would confirm a file the run cannot read.
          if (savedFilePath && isFileUnder(savedFilePath, versionPath) && treeHasFile(data.fileNodes, savedFilePath)) {
            this.selectedPath = savedFilePath;
          }
        });
    }
  }

  /** Whether a file is the answer here (file mode) or only browsed (version mode); see the tree's isFileSelectable. */
  get fileMode(): boolean {
    return this.data.fileMode;
  }

  onFileSelected(node: DatasetFileNode) {
    if (this.data.fileMode) {
      this.selectedPath = getFullPathFromDatasetFileNode(node);
    }
  }

  onConfirmSelection() {
    this.modalRef.close(this.selectedPath);
  }

  private get versionPath(): string | undefined {
    return this.selectedDataset && this.selectedVersion
      ? versionPathOf(this.selectedDataset, this.selectedVersion)
      : undefined;
  }

  // The answer when it is a file rather than the whole version: in file mode the version's
  // own path is never the answer, and every other value sits under it.
  get selectedFilePath(): string | undefined {
    return this.selectedPath && this.selectedPath !== this.versionPath ? this.selectedPath : undefined;
  }

  // The file as the user picked it out of the tree: its path inside the version.
  get selectedFileName(): string {
    const filePath = this.selectedFilePath;
    return filePath ? pathSegments(filePath).slice(VERSION_PATH_SEGMENT_COUNT).join("/") : "";
  }
}
