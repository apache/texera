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

import { Component, EventEmitter, inject, OnDestroy, OnInit, Output, ViewChild } from "@angular/core";
import {
  FormBuilder,
  FormControl,
  FormGroup,
  FormsModule,
  NgModel,
  ReactiveFormsModule,
  Validators,
} from "@angular/forms";
import { ShareAccessService } from "../../../service/user/share-access/share-access.service";
import { Privilege, ShareAccess } from "../../../type/share-access.interface";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { UserService } from "../../../../common/service/user/user.service";
import { GmailService } from "../../../../common/service/gmail/gmail.service";
import { NZ_MODAL_DATA, NzModalRef, NzModalService } from "ng-zorro-antd/modal";
import { NotificationService } from "../../../../common/service/notification/notification.service";
import { HttpErrorResponse } from "@angular/common/http";
import { catchError, of, switchMap } from "rxjs";
import { NzMessageService } from "ng-zorro-antd/message";
import { WorkflowActionService } from "src/app/workspace/service/workflow-graph/model/workflow-action.service";
import { WorkflowVersionService } from "../../../service/user/workflow-version/workflow-version.service";
import {
  WorkflowPersistService,
  WorkflowPublishStatus,
} from "src/app/common/service/workflow-persist/workflow-persist.service";
import { GuiConfigService } from "../../../../common/service/gui-config.service";
import { ResourceRegistryService } from "../../../service/user/resource-registry/resource-registry.service";
import { ResourceDescriptor } from "../../../type/resource-descriptor";
import { EntityType } from "../../../../hub/service/hub.service";
import { NgIf, NgFor, NgSwitch, NgSwitchCase, NgSwitchDefault, DatePipe } from "@angular/common";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzWaveDirective } from "ng-zorro-antd/core/wave";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzCardComponent } from "ng-zorro-antd/card";
import { NzRowDirective, NzColDirective } from "ng-zorro-antd/grid";
import { NzFormItemComponent, NzFormLabelComponent, NzFormControlComponent } from "ng-zorro-antd/form";
import { NzInputDirective } from "ng-zorro-antd/input";
import { NzAutocompleteTriggerDirective, NzAutocompleteComponent } from "ng-zorro-antd/auto-complete";
import { NzTagComponent } from "ng-zorro-antd/tag";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { NzSegmentedComponent } from "ng-zorro-antd/segmented";
import { NzBadgeComponent } from "ng-zorro-antd/badge";
import { NzAlertComponent } from "ng-zorro-antd/alert";

@UntilDestroy()
@Component({
  selector: "texera-share-access",
  templateUrl: "share-access.component.html",
  styleUrls: ["./share-access.component.scss"],
  imports: [
    NgIf,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    NzWaveDirective,
    ɵNzTransitionPatchDirective,
    NzIconDirective,
    FormsModule,
    ReactiveFormsModule,
    NzCardComponent,
    NzRowDirective,
    NzFormItemComponent,
    NzColDirective,
    NzFormLabelComponent,
    NzFormControlComponent,
    NzInputDirective,
    NzAutocompleteTriggerDirective,
    NzAutocompleteComponent,
    NgFor,
    NzTagComponent,
    NzTooltipDirective,
    NzSegmentedComponent,
    NzBadgeComponent,
    NzAlertComponent,
    NgSwitch,
    NgSwitchCase,
    NgSwitchDefault,
    DatePipe,
  ],
})
export class ShareAccessComponent implements OnInit, OnDestroy {
  readonly nzModalData = inject(NZ_MODAL_DATA);
  readonly type: string = this.nzModalData.type;
  readonly id: number = this.nzModalData.id;
  readonly allOwners: string[] = this.nzModalData.allOwners;
  readonly inWorkspace: boolean = this.nzModalData.inWorkspace;
  public validateForm: FormGroup;
  public accessList: ReadonlyArray<ShareAccess> = [];
  public owner: string = "";
  public filteredOwners: Array<string> = [];
  public ownerSearchValue?: string;
  public emailTags: string[] = [];
  currentEmail: string | undefined = "";
  isPublic: boolean | null = null;
  /** Undefined for kinds the registry does not carry, i.e. computing units. */
  private readonly descriptor: ResourceDescriptor | undefined;
  /** Undefined until fetched, and for anyone who cannot publish (the endpoint needs write access). */
  publishStatus?: WorkflowPublishStatus;
  isPinning = false;
  /** The two sides of the switch; the control only takes strings or numbers, so 1 means pinned. */
  readonly publicCopyOptions = [
    { label: "Follow latest", value: 0 },
    { label: "Pinned", value: 1 },
  ];
  /** As the revision panel prints it, so the same version reads the same in both places. */
  readonly publicationTimeFormat = "MM/dd/yy HH:mm:ss";
  /**
   * The switch's model, named in the template because the invite form has an `ngModel` of its own.
   * The control moves on a click by itself and `[ngModel]` only writes back on a change, so after
   * a failed or declined change the side in force has to be put back by hand. The switch is
   * listened to through `ngModelChange` rather than the control's own event, which fires before
   * the model is updated: a reset made from there would be overwritten by the update that follows.
   */
  @ViewChild("publicCopyModel") private publicCopyModel?: NgModel;
  private shouldRefresh = false;
  @Output() refresh = new EventEmitter<void>();

  constructor(
    private accessService: ShareAccessService,
    private formBuilder: FormBuilder,
    private userService: UserService,
    private gmailService: GmailService,
    private notificationService: NotificationService,
    private message: NzMessageService,
    private modalService: NzModalService,
    private workflowActionService: WorkflowActionService,
    private workflowPersistService: WorkflowPersistService,
    private workflowVersionService: WorkflowVersionService,
    private resourceRegistry: ResourceRegistryService,
    protected config: GuiConfigService,
    private modalRef: NzModalRef
  ) {
    this.validateForm = this.formBuilder.group({
      email: [null, Validators.email],
      accessLevel: ["WRITE"],
    });
    this.currentEmail = this.userService.getCurrentUser()?.email;
    this.descriptor = this.resourceRegistry.find(this.type as EntityType);
    // The panel describes the saved copy and the editor saves on a debounce, so it re-reads when a
    // save lands -- until then the server still answers with the copy before it. Subscribed once,
    // here: `ngOnInit` is re-entered after every access change, and `refreshPublishStatus` knows by
    // itself when there is nothing to read.
    this.workflowPersistService
      .getWorkflowPersistedStream()
      .pipe(untilDestroyed(this))
      .subscribe(() => this.refreshPublishStatus());
  }

  /** Only for a published workflow the user can publish -- the endpoint requires write access. */
  private refreshPublishStatus(): void {
    if (!this.config.env.versionPinningEnabled) {
      return;
    }
    if (this.type !== "workflow" || !this.isPublic || !this.hasWriteAccess) {
      this.publishStatus = undefined;
      return;
    }
    this.workflowPersistService
      .getPublishStatus(this.id)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: status => (this.publishStatus = status),
        error: () => (this.publishStatus = undefined),
      });
  }

  /** Named as a state, so the switch, the sentence and the dot cannot disagree about which is in force. */
  get publishState(): "follow" | "pinned" | "behind" {
    if (!this.publishStatus?.isPinned) {
      return "follow";
    }
    return this.publishStatus.hasUnpublishedChanges ? "behind" : "pinned";
  }

  /**
   * Changes what the public sees, leaving the author's working copy alone. Picking the side already
   * in force does nothing. Going back to following while a pin is holding edits back publishes
   * those edits, so that one is asked about first; `republish` is how the card asks for the same
   * thing in so many words.
   */
  public choosePublicCopy(pinned: boolean, republish = false): void {
    if (!this.publishStatus || (pinned === this.publishStatus.isPinned && !republish)) {
      return;
    }
    if (!pinned && this.publishState === "behind") {
      this.confirmFollowingLatest();
      return;
    }
    this.applyPublicCopy(pinned);
  }

  /**
   * The switch moved on the click; put it back on the side actually in force. Written back as a
   * view change, so `ngModel` remembers this side and a later status read can move the switch
   * again (a pin whose answer was lost, say); the handler it re-enters returns at once for the side
   * already in force.
   */
  private resetPublicCopySwitch(): void {
    this.publicCopyModel?.control.setValue(this.publishStatus?.isPinned ? 1 : 0);
  }

  private confirmFollowingLatest(): void {
    let confirmed = false;
    const modal: NzModalRef = this.modalService.create({
      nzTitle: "Follow your latest save?",
      nzContent:
        "The public is on an older version. Following your latest save publishes the edits you have made since you pinned, and every later save too.",
      nzFooter: [
        {
          label: "Cancel",
          onClick: () => modal.close(),
        },
        {
          label: "Follow latest",
          type: "primary",
          onClick: () => {
            confirmed = true;
            modal.close();
            this.applyPublicCopy(false);
          },
        },
      ],
    });
    // Closed any other way -- Cancel, Esc, a click outside -- the switch goes back to "Pinned".
    modal.afterClose.pipe(untilDestroyed(this)).subscribe(() => {
      if (!confirmed) {
        this.resetPublicCopySwitch();
      }
    });
  }

  private applyPublicCopy(pinned: boolean): void {
    this.isPinning = true;
    const change = pinned
      ? { request: this.workflowPersistService.pinLatestVersion(this.id), done: "The public now sees your latest save" }
      : { request: this.workflowPersistService.unpinVersion(this.id), done: "The public now follows your latest" };
    change.request
      .pipe(untilDestroyed(this))
      .subscribe({
        next: status => {
          this.publishStatus = status;
          // The versions panel marks the pinned version and is not always covered by this dialog,
          // so it is told now rather than when the dialog closes.
          this.workflowVersionService.notifyPublicVersionChanged();
          this.notificationService.success(change.done);
        },
        error: (error: unknown) => {
          this.resetPublicCopySwitch();
          if (error instanceof HttpErrorResponse) {
            this.notificationService.error(error.error.message);
          }
        },
      })
      .add(() => (this.isPinning = false));
  }

  get hasWriteAccess(): boolean {
    if (!this.currentEmail) {
      return false;
    }
    if (this.currentEmail === this.owner) {
      return true;
    }
    const currentUserAccess = this.accessList.find(entry => entry.email === this.currentEmail);
    return currentUserAccess?.privilege === Privilege.WRITE;
  }

  ngOnInit(): void {
    // Three reads, each on its own as before: the publish panel needs all of them, so it is asked
    // to re-read after each one lands and does nothing until it has what it needs. Joining them
    // would make the whole dialog -- owner, collaborators, Share -- wait for the slowest, and
    // disappear with the first failure.
    this.accessService
      .getAccessList(this.type, this.id)
      .pipe(untilDestroyed(this))
      .subscribe(access => {
        this.accessList = access;
        this.refreshPublishStatus();
      });
    this.accessService
      .getOwner(this.type, this.id)
      .pipe(untilDestroyed(this))
      .subscribe(name => {
        this.owner = name;
        this.refreshPublishStatus();
      });
    // Stays null for kinds that cannot be published, which is what hides the publish buttons.
    // A failed request leaves it null too, and the buttons are equally gone, so say so: without
    // this the dialog looked complete while quietly offering one control fewer, and the only way
    // to find out was the network tab.
    this.descriptor
      ?.isPublic?.(this.id)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: isPublic => {
          this.isPublic = isPublic;
          // Answered from the saved copy, which the editor writes a few seconds after the last edit.
          // Deliberately not forced to save first: the canvas is not always the workflow -- it is
          // empty while one loads, and stays empty if the collaborative model never arrives -- so a
          // save nobody asked for could write that emptiness over every operator the workflow had.
          this.refreshPublishStatus();
        },
        error: () => {
          // `ngOnInit` is re-entered as a refresh after an access change, so a value from the
          // previous read may still be here. Drop it: keeping it would leave the buttons on
          // screen, showing a state nothing has confirmed, while the toast says they are gone.
          this.isPublic = null;
          this.publishStatus = undefined;
          this.notificationService.error(
            `Could not read whether this ${this.type} is public, so that choice is not shown.`
          );
        },
      });
  }

  ngOnDestroy(): void {
    if (this.shouldRefresh) {
      this.refresh.emit();
    }
  }

  public handleInputConfirm(event?: Event): void {
    if (event) {
      event.preventDefault();
    }
    const emailInput = this.validateForm.get("email")?.value;

    if (emailInput) {
      const emailArray: string[] = emailInput.split(/[\s,;]+/);
      emailArray.forEach(email => {
        if (email) {
          const emailControl = new FormControl(email, Validators.email);
          if (!emailControl.errors && !this.emailTags.includes(email)) {
            this.emailTags.push(email);
          } else if (this.emailTags.includes(email)) {
            this.message.error(`${email} is already in the tags`);
          } else {
            this.message.error(`${email} is not a valid email`);
          }
        }
      });
    }

    this.validateForm.get("email")?.reset();
  }

  public removeEmailTag(email: string): void {
    this.emailTags = this.emailTags.filter(tag => tag !== email);
  }

  public grantAccess(): void {
    this.handleInputConfirm();
    if (this.emailTags.length > 0) {
      this.emailTags.forEach(email => {
        let message = `${this.userService.getCurrentUser()?.email} shared a ${this.type} with you`;
        const routePath = this.descriptor?.privateRoute;
        if (routePath !== undefined) {
          message += `, access the ${this.type} at ${location.origin}${routePath}/${this.id}`;
        }
        this.accessService
          .grantAccess(this.type, this.id, email, this.validateForm.value.accessLevel)
          .pipe(untilDestroyed(this))
          .subscribe({
            next: () => {
              this.notificationService.success(this.type + " shared with " + email + " successfully.");
              this.gmailService.sendEmail(
                "Texera: " + this.userService.getCurrentUser()?.email + " shared a " + this.type + " with you",
                message,
                email
              );
              this.ngOnInit();
            },
            error: (error: unknown) => {
              if (error instanceof HttpErrorResponse) {
                this.notificationService.error(error.error.message);
              }
            },
          });
      });
      this.emailTags = [];
    }
  }

  public onPaste(event: ClipboardEvent): void {
    event.preventDefault();
    const pasteData = event.clipboardData?.getData("text");
    if (pasteData) {
      const currentEmailValue = this.validateForm.get("email")?.value || "";
      // concaste new emails and old emails
      const newValue = currentEmailValue + pasteData;
      this.validateForm.get("email")?.setValue(newValue);
      this.handleInputConfirm();
    }
  }

  public onChange(value: string): void {
    if (value === null || value === undefined) {
      this.filteredOwners = [];
    } else {
      this.filteredOwners = this.allOwners.filter(owner => owner.toLowerCase().indexOf(value.toLowerCase()) !== -1);
    }
  }

  public verifyRevokeAccess(userToRemove: string): void {
    const isRevokingOwnAccess = userToRemove === this.userService.getCurrentUser()?.email;
    const modalTitle = isRevokingOwnAccess ? "Revoke Your Access" : "Revoke Access";
    const modalContent = isRevokingOwnAccess
      ? `Are you sure you want to revoke your own access to this ${this.type}? You will no longer be able to view or edit it.`
      : `Are you sure you want to revoke ${userToRemove}'s access to this ${this.type}?`;

    const modal: NzModalRef = this.modalService.create({
      nzTitle: modalTitle,
      nzContent: modalContent,
      nzFooter: [
        {
          label: "Cancel",
          onClick: () => modal.close(),
        },
        {
          label: "Revoke",
          type: "primary",
          danger: true,
          onClick: () => {
            this.revokeAccess(userToRemove);
            modal.close();
          },
        },
      ],
    });
  }

  private revokeAccess(userToRemove: string): void {
    this.accessService
      .revokeAccess(this.type, this.id, userToRemove)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: () => {
          if (userToRemove == this.userService.getCurrentUser()?.email) {
            this.shouldRefresh = true;
            this.modalRef.close({ userRevokedOwnAccess: true });
          }
          this.ngOnInit();
        },
        error: (error: unknown) => {
          if (error instanceof HttpErrorResponse) {
            this.notificationService.error(error.error.message);
          }
        },
      });
  }

  public changeAccessLevel(email: string, newPrivilege: string): void {
    const isOwnAccess = email === this.currentEmail;
    const currentUserAccess = this.accessList.find(entry => entry.email === email);
    const isDowngrade = currentUserAccess?.privilege === Privilege.WRITE && newPrivilege === "READ";

    if (isOwnAccess && isDowngrade) {
      const modal: NzModalRef = this.modalService.create({
        nzTitle: "Downgrade Your Access",
        nzContent: `Are you sure you want to change your own access to READ? You will no longer be able to edit this ${this.type} or manage access.`,
        nzFooter: [
          {
            label: "Cancel",
            onClick: () => {
              modal.close();
              this.ngOnInit();
            },
          },
          {
            label: "Confirm",
            type: "primary",
            danger: true,
            onClick: () => {
              this.applyAccessLevelChange(email, newPrivilege);
              modal.close();
            },
          },
        ],
      });
    } else {
      this.applyAccessLevelChange(email, newPrivilege);
    }
  }

  private applyAccessLevelChange(email: string, newPrivilege: string): void {
    this.accessService
      .grantAccess(this.type, this.id, email, newPrivilege)
      .pipe(untilDestroyed(this))
      .subscribe({
        next: () => {
          this.notificationService.success(`Access level for ${email} changed to ${newPrivilege}.`);
          this.ngOnInit();
        },
        error: (error: unknown) => {
          if (error instanceof HttpErrorResponse) {
            this.notificationService.error(error.error.message);
          }
          this.ngOnInit();
        },
      });
  }

  public verifyPublish(): void {
    if (!this.isPublic) {
      // Only a clonable kind hands out more than read access, so only it carries the warning.
      const cloneWarning = this.descriptor?.affordances?.clonable ? ", along with the right to clone your work" : "";
      const modal: NzModalRef = this.modalService.create({
        nzTitle: "Notice",
        nzContent:
          `Publishing your ${this.type} would grant all Texera users read access to your ${this.type}${cloneWarning}.` +
          // Only once pinning exists: with the flag off there is nothing in the dialog to pin with.
          (this.type === "workflow" && this.config.env.versionPinningEnabled
            ? " The public will follow your latest version as you save it, unless you pin one."
            : ""),
        nzFooter: [
          {
            label: "Cancel",
            onClick: () => modal.close(),
          },
          {
            label: "Publish",
            type: "primary",
            onClick: () => {
              this.setPublished(true);
              modal.close();
            },
          },
        ],
      });
    }
  }

  public verifyUnpublish(): void {
    if (this.isPublic) {
      const modal: NzModalRef = this.modalService.create({
        nzTitle: "Notice",
        nzContent: `All other users would lose access to your ${this.type} if you unpublish it.`,
        nzFooter: [
          {
            label: "Cancel",
            onClick: () => modal.close(),
          },
          {
            label: "Unpublish",
            type: "primary",
            onClick: () => {
              this.setPublished(false);
              modal.close();
            },
          },
        ],
      });
    }
  }

  public setPublished(next: boolean): void {
    const descriptor = this.descriptor;
    if (!descriptor?.setPublished || this.isPublic === next) {
      return;
    }
    const readBack = descriptor.isPublic;
    const label = this.type.charAt(0).toUpperCase() + this.type.slice(1);
    descriptor
      .setPublished(this.id, next)
      // Toggle-style backends ignore `next`, so the server's own answer decides what is reported.
      // A read-back that fails falls back to `next`: the write already landed, and reporting it as
      // a failure would invite a retry that toggles it straight back.
      .pipe(
        switchMap(() => (readBack ? readBack(this.id).pipe(catchError(() => of(next))) : of(next))),
        untilDestroyed(this)
      )
      .subscribe({
        next: published => {
          this.isPublic = published;
          if (this.inWorkspace) {
            this.workflowActionService.setWorkflowIsPublished(published ? 1 : 0);
          }
          this.refreshPublishStatus();
          // Unpublishing drops the pin, so the versions panel's mark has to go.
          this.workflowVersionService.notifyPublicVersionChanged();
          this.notificationService.success(`${label} ${published ? "published" : "unpublished"} successfully`);
        },
        error: (error: unknown) => {
          if (error instanceof HttpErrorResponse) {
            this.notificationService.error(error.error.message);
          }
        },
      });
  }
}
