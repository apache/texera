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

import { Component, OnChanges, SimpleChanges } from "@angular/core";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { EntryItemBase } from "./entry-item.base";
import { MarkdownDescriptionComponent } from "../markdown-description/markdown-description.component";
import { formatRelativeTime } from "src/app/common/util/format.util";
import { NzCardComponent } from "ng-zorro-antd/card";
import { NzRowDirective, NzColDirective } from "ng-zorro-antd/grid";
import { RouterLink } from "@angular/router";
import { NgIf, NgClass } from "@angular/common";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { FormsModule } from "@angular/forms";
import { UserAvatarComponent } from "../user-avatar/user-avatar.component";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { NzPopconfirmDirective } from "ng-zorro-antd/popconfirm";
import { defaultsToFormView, landingLink } from "./default-view-landing";

@UntilDestroy()
@Component({
  selector: "texera-list-item",
  templateUrl: "./list-item.component.html",
  styleUrls: ["./list-item.component.scss"],
  imports: [
    NzCardComponent,
    NzRowDirective,
    RouterLink,
    NzColDirective,
    NgIf,
    NgClass,
    ɵNzTransitionPatchDirective,
    NzIconDirective,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    FormsModule,
    UserAvatarComponent,
    NzWaveDirective,
    NzPopconfirmDirective,
  ],
})
export class ListItemComponent extends EntryItemBase implements OnChanges {
  renderedDescription = "";
  protected readonly detailModalSize = { nzWidth: "max(900px, 60vw)" };
  formatRelativeTime = formatRelativeTime;

  initializeEntry() {
    const descriptor = this.resourceRegistry.get(this.entry.type);
    this.iconType = descriptor.iconType;
    this.disableDelete = !descriptor.isOwner(this.entry);
    this.canDownload = descriptor.download !== undefined;
    this.canShare = descriptor.retrieveOwners !== undefined;
    this.entryLink = this.resourceRegistry.entryLink(this.entry, this.currentUid, this.isPrivateSearch);
    if (descriptor.hasSize && typeof this.entry.id === "number") {
      this.size = this.entry.size;
    }
    // A workflow opens in its default view: with the feature flag on, a form-default one shows
    // the Form View icon and deep-links straight into the form; a canvas-default one is unchanged.
    this.applyDefaultView();
    this.likeCount = this.entry.likeCount;
    this.viewCount = this.entry.viewCount;
    this.isLiked = this.entry.isLiked;
  }

  private renderMarkdownPreview(text: string | undefined): void {
    const trimmed = (text ?? "").trim();
    if (!trimmed) {
      this.renderedDescription = "";
      return;
    }
    this.renderedDescription = trimmed
      .replace(/[#*_~`>|]/g, "")
      .replace(/\[([^\]]*)\]\([^)]*\)/g, "$1") // [text](url) → text
      .replace(/\s+/g, " ")
      .trim();
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes["entry"]) {
      this.initializeEntry();
      this.renderMarkdownPreview(this.entry.description);
    }
  }

  /**
   * A workflow opens in its default view. A form-default one is marked with the Form View icon
   * and its owner's row deep-links straight into the form; the operator canvas is still one
   * click away from there. A canvas-default one is left as the descriptor set it. Hub links are
   * untouched; only the owner's own entry point moves. The rule itself lives in
   * default-view-landing.ts, shared with the card renderer so both views of the dashboard agree.
   */
  private applyDefaultView(): void {
    const formViewEnabled = this.config.env.formViewEnabled;
    this.defaultsToForm = defaultsToFormView(this.entry, formViewEnabled);
    if (this.defaultsToForm) {
      this.iconType = "solution";
    }
    this.entryLink = landingLink(this.entry, this.entryLink, formViewEnabled);
  }

  onEditDescription(): void {
    if (!this.editable) return;

    this.originalDescription = this.entry.description;

    const modalRef = this.modalService.create<MarkdownDescriptionComponent>({
      nzTitle: "Edit Description",
      nzContent: MarkdownDescriptionComponent,
      nzData: {
        description: this.entry.description ?? "",
      },
      nzFooter: null,
      nzWidth: "800px",
    });

    modalRef.componentInstance?.descriptionChange.pipe(untilDestroyed(this)).subscribe(desc => {
      this.confirmUpdateCustomDescription(desc);
      modalRef.destroy();
    });
  }

  protected override onDescriptionChanged(): void {
    this.renderMarkdownPreview(this.entry.description);
  }
}
