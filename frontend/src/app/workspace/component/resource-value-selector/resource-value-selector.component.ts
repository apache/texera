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

import { Component, Type } from "@angular/core";
import { FieldType, FieldTypeConfig } from "@ngx-formly/core";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { NzModalService } from "ng-zorro-antd/modal";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { ModelSelectionModalComponent } from "../model-selection-modal/model-selection-modal.component";
import { DatasetSelectionModalComponent } from "../dataset-selection-modal/dataset-selection-modal.component";
import {
  DATASET_FILE_INPUT_TYPE,
  DATASET_INPUT_TYPE,
  MODEL_INPUT_TYPE,
} from "../../service/code-editor/ui-udf-parameters-parser.service";
import { MODEL_ICON } from "../../../common/icon/model-icon";
import { ResourceType } from "../../../common/type/resource-type";

type ResourceBrowser = Readonly<{
  title: string;
  icon: string;
  emptyLabel: string;
  component: Type<unknown>;
  data?: Readonly<Record<string, unknown>>;
}>;

const BROWSERS: Readonly<Record<string, ResourceBrowser>> = {
  [MODEL_INPUT_TYPE]: {
    title: "Select a model version",
    icon: MODEL_ICON,
    emptyLabel: "Select model",
    component: ModelSelectionModalComponent,
  },
  [DATASET_INPUT_TYPE]: {
    title: "Select a dataset version",
    icon: "database",
    emptyLabel: "Select dataset",
    component: DatasetSelectionModalComponent,
    // A version is the whole answer here: the browser lists the files of the version being
    // looked at, but picking one of them would be the other declaration's answer, so it
    // hands none back.
    data: { fileMode: false },
  },
  [DATASET_FILE_INPUT_TYPE]: {
    title: "Select a file in a dataset version",
    icon: "file",
    emptyLabel: "Select dataset file",
    component: DatasetSelectionModalComponent,
    // A file is the whole answer here: the version alone leaves the browser unconfirmable.
    data: { fileMode: true },
  },
};

/**
 * A picked path's segments, owner first, with the leading resource-type segment dropped when
 * there is one: the browsers hand back paths that carry it (`/dataset/owner/name/version`), but
 * a file path stored before the prefix existed does not, and the label must read the same way
 * either way.
 */
function pathSegments(path: string): string[] {
  const segments = path.split("/").filter(part => part.length > 0);
  // TODO(dataset-prefix): drop this once every stored path carries the prefix.
  return (Object.values(ResourceType) as string[]).includes(segments[0]) ? segments.slice(1) : segments;
}

/**
 * Value editor for a UDF parameter declared with `value=Resource.MODEL`, `Resource.DATASET` or
 * `Resource.DATASET_FILE`. The value is still a string — a path picked from that resource's
 * browser rather than typed: a model version's, a dataset version's, or that of one file in a
 * dataset version.
 */
@UntilDestroy()
@Component({
  selector: "texera-resource-value-selector",
  templateUrl: "./resource-value-selector.component.html",
  styleUrls: ["./resource-value-selector.component.scss"],
  imports: [NzButtonComponent, NzWaveDirective, ɵNzTransitionPatchDirective, NzIconDirective, NzTooltipDirective],
})
export class ResourceValueSelectorComponent extends FieldType<FieldTypeConfig> {
  constructor(private modalService: NzModalService) {
    super();
  }

  private get browser(): ResourceBrowser {
    const resource = (this.props as { resource?: string } | undefined)?.resource ?? "";
    return BROWSERS[resource] ?? BROWSERS[DATASET_INPUT_TYPE];
  }

  get icon(): string {
    return this.browser.icon;
  }

  get selectedPath(): string {
    return (this.formControl?.value as string) ?? "";
  }

  get tooltip(): string {
    return this.selectedPath || this.browser.title;
  }

  /**
   * Name and version, with the file under it when the path names one — a version and a file in it
   * are different values and must not read alike. The resource's owner is dropped: the cell is
   * narrow, and the full path is the tooltip.
   */
  get label(): string {
    const parts = pathSegments(this.selectedPath);
    return parts.length >= 3
      ? `${parts[1]} · ${parts.slice(2).join("/")}`
      : this.selectedPath || this.browser.emptyLabel;
  }

  openPicker(): void {
    if (this.formControl?.disabled) return;
    const browser = this.browser;
    const modal = this.modalService.create({
      nzTitle: browser.title,
      nzContent: browser.component,
      nzFooter: null,
      nzData: { ...(browser.data ?? {}), selectedPath: this.selectedPath || null },
      // Explicit: the browsers size to their contents, so "fit-content" collapses the dialog.
      nzWidth: 720,
      nzBodyStyle: { overflow: "auto", minHeight: "200px", maxHeight: "70vh" },
    });
    modal.afterClose.pipe(untilDestroyed(this)).subscribe((selectedPath?: string) => {
      if (!selectedPath) return;
      this.formControl.setValue(selectedPath);
      this.formControl.markAsDirty();
      this.formControl.markAsTouched();
    });
  }
}
