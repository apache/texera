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

import {
  ChangeDetectorRef,
  Component,
  EventEmitter,
  Input,
  OnChanges,
  OnInit,
  Output,
  SimpleChanges,
} from "@angular/core";
import { NgFor, NgIf } from "@angular/common";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { Subscription } from "rxjs";
import { filter } from "rxjs/operators";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { WorkflowActionService } from "../../../service/workflow-graph/model/workflow-action.service";
import { WorkflowResultService } from "../../../service/workflow-result/workflow-result.service";
import { WorkflowCompilingService } from "../../../service/compile-workflow/workflow-compiling.service";
import { ExecuteWorkflowService } from "../../../service/execute-workflow/execute-workflow.service";
import { WorkflowConsoleService } from "../../../service/workflow-console/workflow-console.service";
import { ExecutionState } from "../../../types/execute-workflow.interface";

/** How many columns the preview shows before it says how many more there are. */
export const PREVIEW_COLUMN_LIMIT = 6;
/** How many rows the preview shows. */
export const PREVIEW_ROW_LIMIT = 5;
/** How many characters of a cell the preview shows; the rest is in the cell's tooltip. */
export const PREVIEW_CELL_LIMIT = 24;

/** A cell as the preview prints it: short, and never "[object Object]". */
export function formatPreviewCell(value: unknown): string {
  if (value === null || value === undefined) return "";
  const text = typeof value === "object" ? JSON.stringify(value) : String(value);
  return text.length > PREVIEW_CELL_LIMIT ? text.slice(0, PREVIEW_CELL_LIMIT - 1) + "…" : text;
}

export interface OperatorResultPreview {
  title: string;
  kind: "table" | "chart" | "error" | "none";
  summary: string;
  columns: readonly string[];
  moreColumns: number;
  detail?: string;
}

/**
 * What hovering an operator on the canvas shows about its result: the first rows of a table,
 * that it drew a chart, its error, or why there is nothing. The rows are fetched on their own
 * request, which leaves the page the result table is on alone.
 */
@UntilDestroy()
@Component({
  selector: "texera-operator-result-preview",
  templateUrl: "./operator-result-preview.component.html",
  styleUrls: ["./operator-result-preview.component.scss"],
  imports: [NgIf, NgFor, NzButtonComponent, NzIconDirective],
})
export class OperatorResultPreviewComponent implements OnInit, OnChanges {
  @Input() operatorId = "";
  // whether the card offers to pin the result next to the operator
  @Input() pinnable = false;
  @Output() pin = new EventEmitter<void>();

  // The first rows of a table result, one string per shown column; undefined while they load.
  rows: readonly (readonly string[])[] | undefined = undefined;
  // The columns the rows were stored with, as their page names them; undefined until rows come.
  private rowColumns?: readonly string[];
  private rowsSubscription?: Subscription;

  constructor(
    private workflowActionService: WorkflowActionService,
    private workflowResultService: WorkflowResultService,
    private workflowCompilingService: WorkflowCompilingService,
    private executeWorkflowService: ExecuteWorkflowService,
    private workflowConsoleService: WorkflowConsoleService,
    private changeDetectorRef: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    // A running operator's rows keep coming after the card opens, so fetch again until it has a full preview.
    this.workflowResultService
      .getResultUpdateStream()
      .pipe(
        filter(update => this.operatorId in update && (this.rows?.length ?? 0) < PREVIEW_ROW_LIMIT),
        untilDestroyed(this)
      )
      .subscribe(() => this.loadRows(true));
    // The rows on show can be out of date though the preview is full, as when an update names another
    // execution, which the computing unit's first push does when it replaces restored results.
    this.workflowResultService
      .getResultChangedStream()
      .pipe(
        // the preview is of the first output port, so a change about another port leaves it alone
        filter(
          change =>
            change.operatorID === undefined || (change.operatorID === this.operatorId && (change.portIndex ?? 0) === 0)
        ),
        untilDestroyed(this)
      )
      .subscribe(() => this.loadRows(true));
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes["operatorId"]) {
      this.loadRows();
    }
  }

  /** A refresh keeps the rows on show until the new ones come, so the card does not flash "Loading". */
  private loadRows(refresh = false): void {
    this.rowsSubscription?.unsubscribe();
    const paginated = this.workflowResultService.getPaginatedResultService(this.operatorId);
    if (!paginated || paginated.getCurrentTotalNumTuples() === 0) {
      this.rows = [];
      this.rowColumns = undefined;
      return;
    }
    if (!refresh) {
      this.rows = undefined;
      this.rowColumns = undefined;
    }
    // Replaced when another operator is hovered, and dropped with the preview when the pointer leaves.
    this.rowsSubscription = paginated
      .peekFirstRows(PREVIEW_ROW_LIMIT)
      .pipe(untilDestroyed(this))
      .subscribe(page => {
        // Read by the columns the rows were stored with, which their page names: the workflow as
        // compiled now can have others, as when the run was of an earlier version of it, and has none
        // until it compiles. A page with no rows, as when the read failed, names none worth showing.
        const columns = page.schema.map(attribute => attribute.attributeName);
        this.rowColumns = page.table.length > 0 ? columns : undefined;
        const shown = columns.slice(0, PREVIEW_COLUMN_LIMIT);
        this.rows = page.table.map(row =>
          shown.map(column => formatPreviewCell((row as Record<string, unknown>)[column]))
        );
        this.changeDetectorRef.detectChanges();
      });
  }

  get preview(): OperatorResultPreview {
    const id = this.operatorId;
    const graph = this.workflowActionService.getTexeraGraph();
    const operator = graph.hasOperator(id) ? graph.getOperator(id) : undefined;
    const title = operator?.customDisplayName ?? operator?.operatorType ?? id;
    const base = { title, columns: [], moreColumns: 0 };

    const error = this.executeWorkflowService
      .getErrorMessages()
      .concat(Object.values(this.workflowCompilingService.getWorkflowCompilationErrors()))
      .find(e => e.operatorId === id);
    if (error) {
      return { ...base, kind: "error", summary: "failed", detail: error.message };
    }
    // A bad tuple pauses the worker and writes an ERROR to the console rather than failing the run.
    const consoleError = (this.workflowConsoleService.getConsoleMessages(id) ?? []).find(
      message => message.msgType.name === "ERROR"
    );
    if (consoleError) {
      return { ...base, kind: "error", summary: "failed", detail: consoleError.title };
    }

    const paginated = this.workflowResultService.getPaginatedResultService(id);
    if (paginated) {
      // the columns of the rows on show, so the header names what is under it
      const columns = this.rowColumns ?? this.outputColumns(id);
      const rows = paginated.getCurrentTotalNumTuples();
      // The preview is of the first output port; the pinned window has a tab for each.
      const outputCount = operator?.outputPorts.length ?? 1;
      return {
        ...base,
        kind: "table",
        summary:
          `${rows.toLocaleString()} ${rows === 1 ? "row" : "rows"} · ${columns.length} ${
            columns.length === 1 ? "column" : "columns"
          }` + (outputCount > 1 ? ` · first of ${outputCount} outputs` : ""),
        columns: columns.slice(0, PREVIEW_COLUMN_LIMIT),
        moreColumns: Math.max(0, columns.length - PREVIEW_COLUMN_LIMIT),
      };
    }

    if (this.workflowResultService.hasResult(id)) {
      return { ...base, kind: "chart", summary: "chart" };
    }

    // Nothing to say for a run waiting in the queue: the run button already shows it.
    if (this.executeWorkflowService.getExecutionState().state === ExecutionState.Queued) {
      return { ...base, kind: "none", summary: "no result" };
    }
    const hasRun = this.executeWorkflowService.getExecutionState().state !== ExecutionState.Uninitialized;
    return {
      ...base,
      kind: "none",
      summary: "no result",
      detail: hasRun
        ? "This run did not keep this operator's result. Turn on its eye icon to keep it next time."
        : "Run the workflow to see its result.",
    };
  }

  /** The columns the operator's first output port was compiled to produce. */
  private outputColumns(operatorId: string): string[] {
    const ports = this.workflowCompilingService.getOperatorOutputSchemaMap(operatorId);
    const firstPort = ports ? Object.values(ports)[0] : undefined;
    return (firstPort ?? []).map(attribute => attribute.attributeName);
  }
}
