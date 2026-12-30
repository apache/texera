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
import { Component } from "@angular/core";
import { NgFor, NgIf } from "@angular/common";
import { NzBreadCrumbModule } from "ng-zorro-antd/breadcrumb";
import { NzIconModule } from "ng-zorro-antd/icon";
import { NzButtonModule } from "ng-zorro-antd/button";
import { MacroNavigationService } from "../../../service/macro/macro-navigation.service";
import { macroRevisionLabel } from "../../../../common/util/workflow-macro";
import { NzPopoverModule } from "ng-zorro-antd/popover";
import { Router, RouterLink } from "@angular/router";
import { macroCanvasUrl, workspaceCanvasUrl } from "../../../../app-routing.constant";
import { MacroService } from "../../../service/macro/macro.service";
import { NotificationService } from "../../../../common/service/notification/notification.service";

@Component({
  selector: "texera-macro-breadcrumbs",
  imports: [NgFor, NgIf, NzBreadCrumbModule, NzButtonModule, NzIconModule, NzPopoverModule, RouterLink],
  template: ` <nav
    aria-label="Workflow hierarchy"
    [title]="navigation.hint">
    @let current = navigation.current;
    @if (current) {
    <button
      nz-button
      nzType="text"
      aria-label="Return to parent"
      [disabled]="navigation.busy"
      (click)="back(navigation.parents.length - 1)">
      <span
        nz-icon
        nzType="arrow-left"></span>
    </button>
    <nz-breadcrumb>
      <nz-breadcrumb-item *ngFor="let parent of navigation.parents; let i = index">
        <button
          nz-button
          nzType="link"
          [title]="navigation.breadcrumb(i)"
          [disabled]="navigation.busy"
          (click)="back(i)">
          {{ navigation.breadcrumb(i) }}
        </button>
      </nz-breadcrumb-item>
    </nz-breadcrumb>
    <span aria-hidden="true" class="separator">/</span>
    }
    <span aria-current="page">
      @if (current && current.instanceName !== current.definition.name) {
        <span class="instance-name" [title]="current.instanceName + ' (instance name)'">{{ current.instanceName }} <small>uses</small></span>
      }
      <ng-content></ng-content>
    </span>
    @if (current) {
      <span class="revision">{{ label(current.definition) }}</span>
      @if (!current.saved.readonly && current.head && current.head.version !== current.definition.version) {
        <small>Saving this older revision will make it the latest.</small>
      }
    }
    <button *ngIf="navigation.restoreFailed" nz-button nzSize="small" (click)="navigation.retryRestore()">
      Retry loading run statistics
    </button>
    <button
      *ngIf="navigation.readOnlyReason"
      nz-button
      nzType="text"
      nzSize="small"
      nz-popover
      nzPopoverTitle="Read-only snapshot"
      nzPopoverTrigger="click"
      [nzPopoverContent]="readOnlyHelp"
      [title]="navigation.readOnlyReason"
      aria-label="Why this macro is read-only">
      <span
        nz-icon
        nzType="lock"></span>
      Read-only
    </button>
    <ng-template #readOnlyHelp>
      <div class="read-only-help">
        <p>{{ navigation.readOnlyReason }}</p>
        <p *ngIf="current">
          Saving a copy creates a new macro. Existing workflows keep using the original.
        </p>
        @if (current?.source; as source) {
          <a *ngIf="!source.readonly" [routerLink]="sourceURL(source.wid!)">Edit latest definition</a>
        }
      </div>
    </ng-template>
    <button
      *ngIf="navigation.dirty"
      nz-button
      nzType="link"
      nzSize="small"
      [disabled]="navigation.busy || navigation.isSaving"
      (click)="back(navigation.parents.length - 1, true)">
      Discard unsaved edits
    </button>
    <button
      *ngIf="
        navigation.actions.getMacroInterface() &&
        (navigation.dirty || !navigation.actions.checkWorkflowModificationEnabled())
      "
      nz-button
      nzSize="small"
      [disabled]="navigation.busy || copying"
      (click)="copy()">
      Save editable copy
    </button>
    <button
      *ngIf="sourceId"
      nz-button
      nzType="text"
      nz-popover
      nzPopoverTitle="Macro details"
      nzPopoverTrigger="click"
      [nzPopoverContent]="details"
      (nzPopoverVisibleChange)="$event && refreshUsages()"
      aria-label="Macro details">
      <span
        nz-icon
        nzType="info-circle"></span>
    </button>
    <ng-template #details>
      <strong>Used by</strong>
      @if (refreshing) {
        <p>Checking workflows…</p>
      } @else if (macros.catalogState === "failed") {
        <p>Could not load usage.</p>
      } @else if (macros.catalogState === "partial") {
        <p>Results may be incomplete.</p>
      } @else if (!usages.length) {
        <p>No workflows you can access use this macro.</p>
      }
      <div *ngFor="let usage of usages">
        <a
          [routerLink]="canvasURL(usage.wid)"
          [queryParams]="{ macro: usage.path }"
          >{{ usage.label }}</a
        >
      </div>
      <button
        nz-button
        nzSize="small"
        [nzLoading]="refreshing"
        (click)="refreshUsages()">
        Refresh
      </button>
    </ng-template>
  </nav>`,
  styles: [
    `
      :host {
        display: inline-block;
        vertical-align: middle;
        max-width: 100%;
      }
      nav {
        display: flex;
        align-items: center;
        gap: 4px;
        white-space: nowrap;
      }
      nz-breadcrumb {
        max-width: 38vw;
        overflow-x: auto;
        scrollbar-width: thin;
      }
      nz-breadcrumb button {
        padding: 0 4px;
        max-width: 190px;
        overflow: hidden;
        text-overflow: ellipsis;
      }
      .separator,
      small {
        color: #8c8c8c;
      }
      .instance-name {
        margin-right: 4px;
      }
      .read-only-help {
        max-width: 360px;
        white-space: normal;
      }
      .revision {
        color: #595959;
        font-size: 12px;
        margin-right: 8px;
      }
    `,
  ],
})
export class MacroBreadcrumbsComponent {
  public label = macroRevisionLabel;
  public copying = false;
  public refreshing = false;
  public canvasURL = workspaceCanvasUrl;
  public sourceURL = macroCanvasUrl;
  public get sourceId(): string | undefined {
    const actions = this.navigation.actions;
    const wid = actions.getWorkflowMetadata().wid;
    return actions.getMacroInterface()?.id ?? (wid && !this.navigation.parents.length ? `workflow-${wid}` : undefined);
  }
  public get usages() {
    return this.macros.usages$.value.filter(u => u.id === this.sourceId);
  }
  public refreshUsages(): Promise<void> {
    return this.perform(() => this.macros.refresh(), "refreshing");
  }
  constructor(
    public navigation: MacroNavigationService,
    private notification: NotificationService,
    public macros: MacroService,
    private router: Router
  ) {}
  public copy(): Promise<void> {
    return this.perform(async () => {
      const copy = await this.macros.copyDefinition(
        this.navigation.actions.getWorkflow(),
        this.navigation.actions.getMacroDependencies()
      );
      if (this.navigation.parents.length) await this.navigation.back(0, true);
      await this.router.navigateByUrl(macroCanvasUrl(copy.wid!));
    }, "copying");
  }

  public back(index: number, discard = false): Promise<void> {
    return this.perform(() => this.navigation.back(index, discard));
  }

  private async perform(action: () => Promise<unknown>, flag?: "copying" | "refreshing"): Promise<void> {
    if (flag && this[flag]) return;
    if (flag) this[flag] = true;
    try {
      await action();
    } catch (error) {
      this.notification.error(error instanceof Error ? error.message : String(error));
    } finally {
      if (flag) this[flag] = false;
    }
  }
}
