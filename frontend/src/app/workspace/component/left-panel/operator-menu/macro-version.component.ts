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
import { Component, Input, OnChanges } from "@angular/core";
import { NgFor, NgIf } from "@angular/common";
import { FormsModule } from "@angular/forms";
import { RouterLink } from "@angular/router";
import { macroCanvasUrl } from "../../../../app-routing.constant";
import { NzSelectModule } from "ng-zorro-antd/select";
import { NzButtonModule } from "ng-zorro-antd/button";
import { NzCheckboxComponent } from "ng-zorro-antd/checkbox";
import { MacroService } from "../../../service/macro/macro.service";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { MacroDefinition, macroRevisionLabel, macroType, retargetMacro } from "../../../../common/util/workflow-macro";
import type { WorkflowMetadata } from "../../../../dashboard/type/workflow-metadata.interface";
import { NotificationService } from "../../../../common/service/notification/notification.service";

@Component({
  selector: "texera-macro-version",
  imports: [NgIf, NgFor, FormsModule, NzSelectModule, NzButtonModule, NzCheckboxComponent, RouterLink],
  template: ` <section
    *ngIf="definition as d"
    aria-label="Macro revision"
    class="macro-version">
    @let newer = !follows && latest && latest !== d.version;
    <div class="revision-heading">
      <strong>{{ follows ? "Saved revision" : "Pinned revision" }}</strong>
      <label
        nz-checkbox
        [ngModel]="follows"
        [nzDisabled]="disabled || busy || (!source && !follows)"
        (ngModelChange)="toggleFollow()">
        Follow latest
      </label>
    </div>
    <nz-select
      *ngIf="versions.length; else captured"
      aria-label="Macro revision to use"
      [ngModel]="pending ? pending.next.version : d.version"
      (ngModelChange)="use($event)"
      [nzDisabled]="disabled || busy || follows"
      [nzLoading]="busy">
      <nz-option
        *ngFor="let version of versions"
        [nzValue]="version.id"
        [nzLabel]="version.label"></nz-option>
    </nz-select>
    <div *ngIf="pending as change" role="alert">
      <p>Switching revisions will remove {{ change.losses }}.</p>
      <button type="button" nz-button nzSize="small" (click)="pending = undefined">Cancel</button>
      <button type="button" nz-button nzDanger nzSize="small" (click)="use(undefined, change)" [disabled]="disabled || busy">Switch revision</button>
    </div>
    <ng-template #captured>{{ label(d) }}</ng-template>
    <p *ngIf="unavailable">Source unavailable. You can still view the saved copy.</p>
    <p *ngIf="follows">Runs and exports use the latest published revision.</p>
    <p *ngIf="newer">A newer revision is available.</p>
    <div class="source-links">
      <a
        *ngIf="source as s"
        [routerLink]="sourceURL(s.wid!)"
        >{{ s.name }}</a
      >
      <button
        nz-button
        nzSize="small"
        (click)="macros.inspect$.next(operatorID!)"
        [disabled]="busy">
        Open macro
      </button>
      <button
        *ngIf="newer"
        nz-button
        nzSize="small"
        (click)="use()"
        [disabled]="disabled || busy">
        Use latest
      </button>
    </div>
    <button
      *ngIf="unavailableValues.length"
      nz-button
      nzSize="small"
      (click)="removeUnavailableValues()"
      [disabled]="disabled || busy">
      Remove unavailable values
    </button>
  </section>`,
  styles: [
    `
      .macro-version {
        display: grid;
        gap: 8px;
        margin-bottom: 16px;
        padding-bottom: 12px;
        border-bottom: 1px solid #f0f0f0;
      }
      .revision-heading,
      .source-links {
        display: flex;
        gap: 6px;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
      }
      .source-links a {
        overflow-wrap: anywhere;
      }
      p {
        color: #595959;
        margin: 0;
        font-size: 12px;
      }
    `,
  ],
})
export class MacroVersionComponent implements OnChanges {
  @Input() operatorID?: string;
  @Input() disabled = false;
  public versions: { id: number; label: string }[] = [];
  public latest?: number;
  public busy = false;
  public unavailable = false;
  public pending?: { next: MacroDefinition; before: string; id: string; losses: string };
  public label = macroRevisionLabel;
  public sourceURL = macroCanvasUrl;
  public source?: WorkflowMetadata;
  private request = 0;
  private get operator() {
    const graph = this.actions.getTexeraGraph();
    return this.operatorID && graph.hasOperator(this.operatorID) ? graph.getOperator(this.operatorID) : undefined;
  }

  public get follows(): boolean {
    return !!this.operator?.followLatest;
  }

  public toggleFollow(): void {
    if (!this.operatorID || this.disabled || this.busy || (!this.source && !this.follows)) return;
    this.pending = undefined;
    const content = this.actions.getWorkflowContent();
    this.actions.updateMacroUsage(this.operatorID, {
      ...content,
      operators: content.operators.map(op => {
        if (op.operatorID !== this.operatorID) return op;
        const { followLatest, ...pinned } = op;
        return followLatest ? pinned : { ...op, followLatest: true };
      }),
    });
  }
  public get definition(): MacroDefinition | undefined {
    const type = this.operator?.operatorType;
    return type ? this.actions.getMacroDependencies().find(d => macroType(d) === type) : undefined;
  }

  public get unavailableValues(): string[] {
    const definition = this.definition;
    if (!definition) return [];
    const fields = definition.content.formBinding?.fields ?? [];
    return Object.keys(this.operator?.operatorProperties ?? {}).filter(key => !fields.some(f => f.id === key));
  }

  public removeUnavailableValues(): void {
    const op = this.operator;
    const unavailable = new Set(this.unavailableValues);
    if (this.disabled || this.busy || !op || !unavailable.size) return;
    const kept = Object.entries(op.operatorProperties).filter(([key]) => !unavailable.has(key));
    this.actions.setOperatorProperty(op.operatorID, Object.fromEntries(kept));
  }
  constructor(
    public macros: MacroService,
    private actions: WorkflowActionService,
    private notification: NotificationService
  ) {}

  public async ngOnChanges(): Promise<void> {
    this.pending = undefined;
    const request = ++this.request;
    const d = this.definition;
    this.versions = [];
    this.latest = undefined;
    this.source = undefined;
    this.unavailable = false;
    this.busy = !!d;
    if (!d) return;
    try {
      const { metadata, revisions } = await this.macros.sourceFor(d);
      if (request !== this.request) return;
      this.source = metadata;
      this.versions = revisions.map((id, i) => ({ id, label: `Revision ${i + 1}` }));
      this.latest = this.versions.at(-1)?.id;
    } catch {
      if (request === this.request) this.unavailable = true;
    } finally {
      if (request === this.request) this.busy = false;
    }
  }

  public async use(version?: number, confirmed?: MacroVersionComponent["pending"]): Promise<void> {
    if (
      this.disabled ||
      this.busy ||
      !this.source ||
      !this.operatorID ||
      (version !== undefined && !this.versions.some(v => v.id === version))
    )
      return;
    this.busy = true;
    const before = confirmed?.before ?? JSON.stringify(this.actions.getWorkflow());
    const operatorID = confirmed?.id ?? this.operatorID;
    this.pending = undefined;
    try {
      const next = confirmed?.next ?? (await this.macros.pin(this.definition, version));
      if (this.disabled || this.operatorID !== operatorID || JSON.stringify(this.actions.getWorkflow()) !== before)
        throw new Error("The workflow changed. Select the revision again.");
      const losses = !confirmed && this.removals(operatorID, next);
      if (losses) {
        this.pending = { next, before, id: operatorID, losses };
        return;
      }
      this.macros.adoptVersion(operatorID, next);
      await this.ngOnChanges();
    } catch (error) {
      this.notification.error(error instanceof Error ? error.message : String(error));
    } finally {
      this.busy = false;
    }
  }

  private removals(id: string, next: MacroDefinition): string {
    const current = this.actions.getWorkflowContent();
    const updated = retargetMacro(current, id, next);
    const count = (c: typeof current) =>
      Object.keys(c.operators.find(o => o.operatorID === id)!.operatorProperties).length;
    const losses = {
      link: current.links.length - updated.links.length,
      override: count(current) - count(updated),
      "forwarded field": (current.formBinding?.fields.length ?? 0) - (updated.formBinding?.fields.length ?? 0),
    };
    return Object.entries(losses)
      .flatMap(([key, n]) => (n ? [`${n} ${key}${n === 1 ? "" : "s"}`] : []))
      .join(", ");
  }
}
