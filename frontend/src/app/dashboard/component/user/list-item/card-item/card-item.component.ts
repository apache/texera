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

import { Component, ElementRef, inject, OnChanges, SimpleChanges, ViewChild } from "@angular/core";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { EntryItemBase } from "../entry-item.base";
import { NgIf } from "@angular/common";
import { FormsModule } from "@angular/forms";
import { RouterLink } from "@angular/router";
import { NzCardComponent } from "ng-zorro-antd/card";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzCheckboxComponent } from "ng-zorro-antd/checkbox";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzPopconfirmDirective } from "ng-zorro-antd/popconfirm";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { UserAvatarComponent } from "../../user-avatar/user-avatar.component";
import { Observable } from "rxjs";
import { formatRelativeTime } from "src/app/common/util/format.util";
import { WorkflowCoverService } from "../../../../service/user/workflow-cover/workflow-cover.service";
import { defaultsToFormView, landingLink } from "../default-view-landing";

@UntilDestroy()
@Component({
  selector: "texera-card-item",
  templateUrl: "./card-item.component.html",
  styleUrls: ["./card-item.component.scss"],
  imports: [
    NzCardComponent,
    RouterLink,
    NgIf,
    FormsModule,
    NzCheckboxComponent,
    UserAvatarComponent,
    NzIconDirective,
    NzButtonComponent,
    NzPopconfirmDirective,
    ɵNzTransitionPatchDirective,
  ],
})
export class CardItemComponent extends EntryItemBase implements OnChanges {
  @ViewChild("descriptionInput") descriptionInput!: ElementRef;
  editingDescription = false;
  protected readonly detailModalSize = { nzStyle: { width: "60%" } };
  /** The default top image, used when the user has not uploaded a custom one. */
  static readonly DEFAULT_PREVIEW_IMAGE = "assets/card_background.svg";
  /** Resolved preview/cover image; stays the placeholder until a file-backed cover loads. */
  coverImageSrc: string = CardItemComponent.DEFAULT_PREVIEW_IMAGE;

  /** The workflow's custom cover image data URL, if one has been set. */
  private customImage?: string;
  private workflowCoverService = inject(WorkflowCoverService);
  @ViewChild("backgroundInput") backgroundInput!: ElementRef<HTMLInputElement>;

  get hasCustomImage(): boolean {
    return this.customImage !== undefined;
  }

  /** Whether the cover-image controls are shown: an editable workflow in private search. */
  get canEditCover(): boolean {
    return this.isPrivateSearch && this.entry.type === "workflow" && this.entry.workflow.isOwner;
  }

  /** The card offers the default-view toggle in private search only, by the same rule as the list row. */
  override get canToggleDefaultView(): boolean {
    return this.isPrivateSearch && super.canToggleDefaultView;
  }

  openImagePicker(): void {
    this.backgroundInput?.nativeElement.click();
  }

  async onImageSelected(event: Event): Promise<void> {
    const input = event.target as HTMLInputElement;
    const file = input.files?.[0];
    input.value = ""; // allow re-selecting the same file
    if (!file) {
      return;
    }
    if (!file.type.startsWith("image/")) {
      this.notificationService.error("Please choose an image file.");
      return;
    }
    if (typeof this.entry.id !== "number") {
      return;
    }
    try {
      this.customImage = await this.workflowCoverService.setCoverFromFile(this.entry.id, file);
      this.coverImageSrc = this.customImage;
      this.cdr.markForCheck();
    } catch (e) {
      this.notificationService.error("Failed to set the cover image.");
    }
  }

  resetImage(): void {
    if (typeof this.entry.id !== "number") {
      return;
    }
    this.workflowCoverService
      .clearCover(this.entry.id)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: () => {
          this.customImage = undefined;
          this.coverImageSrc = CardItemComponent.DEFAULT_PREVIEW_IMAGE;
          this.cdr.markForCheck();
        },
        error: () => this.notificationService.error("Failed to reset the cover image."),
      });
  }

  initializeEntry() {
    this.coverImageSrc = CardItemComponent.DEFAULT_PREVIEW_IMAGE;
    this.customImage = undefined;
    const descriptor = this.resourceRegistry.get(this.entry.type);
    this.iconType = descriptor.iconType;
    this.disableDelete = !descriptor.isOwner(this.entry);
    this.canDownload = descriptor.download !== undefined;
    this.canShare = descriptor.retrieveOwners !== undefined;
    this.entryLink = this.resourceRegistry.entryLink(this.entry, this.currentUid, this.isPrivateSearch);
    // Same landing rule as the list row (default-view-landing.ts): a form-default workflow shows
    // the Form View icon and opens in its form, so the card and the row never disagree.
    this.defaultsToForm = defaultsToFormView(this.entry, this.config.env.formViewEnabled);
    if (this.defaultsToForm) {
      this.iconType = "solution";
    }
    this.entryLink = landingLink(this.entry, this.entryLink, this.config.env.formViewEnabled);
    if (descriptor.hasSize && typeof this.entry.id === "number") {
      this.size = this.entry.size;
    }
    // A workflow cover is a data URL already on the entry; the file-backed kinds have to fetch one.
    if (this.entry.type === "workflow") {
      this.coverImageSrc = this.entry.coverImageUrl ?? CardItemComponent.DEFAULT_PREVIEW_IMAGE;
      this.customImage = this.entry.coverImageUrl ?? undefined;
    } else if (descriptor.coverUrl && this.entry.coverImageUrl && typeof this.entry.id === "number") {
      this.loadCover(descriptor.coverUrl, this.entry.id);
    }
    this.likeCount = this.entry.likeCount;
    this.viewCount = this.entry.viewCount;
    this.isLiked = this.entry.isLiked;
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes["entry"]) {
      this.initializeEntry();
    }
  }

  /** Loads a file-backed cover into the preview slot, falling back to the placeholder. */
  private loadCover(coverUrl: (id: number) => Observable<string | null>, id: number): void {
    coverUrl(id)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: url => {
          this.coverImageSrc = url ?? CardItemComponent.DEFAULT_PREVIEW_IMAGE;
          this.cdr.markForCheck();
        },
        error: () => {
          this.coverImageSrc = CardItemComponent.DEFAULT_PREVIEW_IMAGE;
          this.cdr.markForCheck();
        },
      });
  }

  /** Falls the preview back to the placeholder if the cover image fails to load. */
  onCoverError(): void {
    this.coverImageSrc = CardItemComponent.DEFAULT_PREVIEW_IMAGE;
  }

  onEditDescription(): void {
    this.originalDescription = this.entry.description;
    this.editingDescription = true;
    setTimeout(() => {
      if (this.descriptionInput) {
        const textareaElement = this.descriptionInput.nativeElement;
        const valueLength = textareaElement.value.length;
        textareaElement.focus();
        textareaElement.setSelectionRange(valueLength, valueLength);
      }
    }, 0);
  }

  protected override setEditingState(propertyName: "name" | "description", state: boolean): void {
    super.setEditingState(propertyName, state);
    if (propertyName === "description") {
      this.editingDescription = state;
    }
  }

  public override confirmUpdateCustomName(name: string): void {
    if (this.entry.name === this.originalName) {
      this.editingName = false;
      return;
    }
    super.confirmUpdateCustomName(name);
  }

  public override confirmUpdateCustomDescription(description: string | undefined): void {
    if (this.entry.description === this.originalDescription) {
      this.editingDescription = false;
      return;
    }
    super.confirmUpdateCustomDescription(description);
  }

  formatTime = formatRelativeTime;
}
