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

import { Component, EventEmitter, Input, Output } from "@angular/core";
import { OperatorMenuService } from "src/app/workspace/service/operator-menu/operator-menu.service";
import { WorkflowActionService } from "src/app/workspace/service/workflow-graph/model/workflow-action.service";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { WorkflowResultService } from "src/app/workspace/service/workflow-result/workflow-result.service";
import { WorkflowResultExportService } from "src/app/workspace/service/workflow-result-export/workflow-result-export.service";
import { NzModalService } from "ng-zorro-antd/modal";
import { ResultExportationComponent } from "../../../result-exportation/result-exportation.component";
import { ValidationWorkflowService } from "src/app/workspace/service/validation/validation-workflow.service";
import { WorkflowCompilingService } from "src/app/workspace/service/compile-workflow/workflow-compiling.service";
import { GuiConfigService } from "../../../../../common/service/gui-config.service";
import { NzMenuDirective, NzMenuItemComponent } from "ng-zorro-antd/menu";
import { NgIf } from "@angular/common";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";

@UntilDestroy()
@Component({
  selector: "texera-context-menu",
  templateUrl: "./context-menu.component.html",
  styleUrls: ["./context-menu.component.scss"],
  imports: [NzMenuDirective, NgIf, NzMenuItemComponent, ɵNzTransitionPatchDirective, NzIconDirective],
})
export class ContextMenuComponent {
  public isWorkflowModifiable: boolean = false;

  /**
   * Set by an embedded, structure-locked editor (the Form View's preview). Its edit mode turns
   * workflow modification back on for the property panel, which alone would also bring the
   * re-shaping commands here back; the lock keeps them off. Copy, the result toggles and export
   * do not change the graph and are left to their own rules.
   */
  @Input() structureLocked = false;

  /**
   * Asks the editor that owns this menu to pin an operator's result window. The hover card's Pin
   * button is the other way, and it is gone while Result preview is off or the heat-map is on.
   */
  @Output() pinResult = new EventEmitter<string>();

  /** Whether the graph may be re-shaped from this menu: modification on, and no structure lock. */
  public get canModify(): boolean {
    return this.isWorkflowModifiable && !this.structureLocked;
  }

  public highlightedOperatorIds: readonly string[] = [];
  public highlightedCommentBoxIds: readonly string[] = [];

  constructor(
    public workflowActionService: WorkflowActionService,
    public operatorMenuService: OperatorMenuService,
    public workflowResultExportService: WorkflowResultExportService,
    protected config: GuiConfigService,
    private workflowResultService: WorkflowResultService,
    private modalService: NzModalService,
    private validationWorkflowService: ValidationWorkflowService,
    private workflowCompilingService: WorkflowCompilingService
  ) {
    this.registerWorkflowModifiableChangedHandler();
    this.operatorMenuService.highlightedOperators$
      .pipe(untilDestroyed(this))
      .subscribe(ids => (this.highlightedOperatorIds = ids));
    this.operatorMenuService.highlightedCommentBoxes$
      .pipe(untilDestroyed(this))
      .subscribe(ids => (this.highlightedCommentBoxIds = ids));
  }

  public canExecuteOperator(): boolean {
    if (!this.hasExactlyOneOperatorSelected() || !this.isWorkflowModifiable) {
      return false;
    }

    const operatorID = this.getSelectedOperatorID();
    return this.isOperatorExecutable(operatorID);
  }

  private hasExactlyOneOperatorSelected(): boolean {
    return this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedOperatorIDs().length === 1;
  }

  private getSelectedOperatorID(): string {
    return this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedOperatorIDs()[0];
  }

  private isOperatorExecutable(operatorID: string): boolean {
    return (
      this.validationWorkflowService.validateOperator(operatorID).isValid &&
      !this.workflowActionService.getTexeraGraph().isOperatorDisabled(operatorID) &&
      this.isSubDAGCompilable(operatorID)
    );
  }

  /**
   * Executing to an operator runs the operator together with everything upstream of it, so the entry has to be
   * disabled when any operator in that sub-DAG failed to compile, not only when the target operator itself did.
   */
  private isSubDAGCompilable(operatorID: string): boolean {
    const compilationErrors = this.workflowCompilingService.getWorkflowCompilationErrors();
    return this.workflowActionService
      .getTexeraGraph()
      .getSubDAG(operatorID)
      .operators.every(operator => !(operator.operatorID in compilationErrors));
  }

  public hasHighlightedLinks(): boolean {
    return this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedLinkIDs().length > 0;
  }

  /** Runs the workflow up to the highlighted operator when the menu item is enabled. */
  public onExecuteUpToOperator(): void {
    // nzDisabled only greys the item out; it does not stop the template (click).
    if (!this.canExecuteOperator()) {
      return;
    }
    this.operatorMenuService.executeUpToOperator();
  }

  public onCopy(): void {
    this.operatorMenuService.saveHighlightedElements();
  }

  public onPinResult(): void {
    this.pinResult.emit(this.highlightedOperatorIds[0]);
  }

  public onPaste(): void {
    this.operatorMenuService.performPasteOperation();
  }

  public onCut(): void {
    this.onCopy();
    this.onDelete();
  }

  public onDelete(): void {
    // Capture all highlighted IDs before starting deletion to avoid modification during iteration
    const highlightedOperatorIDs = Array.from(
      this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedOperatorIDs()
    );
    const highlightedCommentBoxIDs = Array.from(
      this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedCommentBoxIDs()
    );
    const highlightedLinkIDs = Array.from(
      this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedLinkIDs()
    );

    // Bundle all deletions together for proper undo/redo support
    this.workflowActionService.getTexeraGraph().bundleActions(() => {
      // Delete operators and their connected links
      this.workflowActionService.deleteOperatorsAndLinks(highlightedOperatorIDs);

      // Delete standalone selected links
      highlightedLinkIDs.forEach(highlightedLinkID => {
        // Only delete if the link still exists (might have been deleted with operators)
        if (this.workflowActionService.getTexeraGraph().hasLinkWithID(highlightedLinkID)) {
          this.workflowActionService.deleteLinkWithID(highlightedLinkID);
        }
      });

      // Delete comment boxes
      highlightedCommentBoxIDs.forEach(highlightedCommentBoxID =>
        this.workflowActionService.deleteCommentBox(highlightedCommentBoxID)
      );
    });
  }

  /** A comment box is added to exactly one selected operator, with nothing else selected. */
  public canAddCommentBoxToOperator(): boolean {
    return (
      this.canModify &&
      this.highlightedOperatorIds.length === 1 &&
      this.highlightedCommentBoxIds.length === 0 &&
      !this.hasHighlightedLinks()
    );
  }

  /** Adds a comment box beside the selected operator, anchored to it. */
  public onAddCommentBoxToOperator(): void {
    if (!this.canAddCommentBoxToOperator()) {
      return;
    }
    this.workflowActionService.addCommentBoxToOperator(this.highlightedOperatorIds[0]);
  }

  /**
   * Anchoring takes the selected comment boxes and exactly one selected operator to anchor them to,
   * each box within <code>COMMENT_BOX_DETACH_DISTANCE</code> (px, edge to edge) of the operator.
   */
  public canAnchorCommentBoxes(): boolean {
    return (
      this.canModify &&
      this.highlightedOperatorIds.length === 1 &&
      this.highlightedCommentBoxIds.length > 0 &&
      !this.hasHighlightedLinks() &&
      this.highlightedCommentBoxIds.every(commentBoxID =>
        this.workflowActionService.isCommentBoxWithinAnchorReach(commentBoxID, this.highlightedOperatorIds[0])
      )
    );
  }

  /** Anchors every selected comment box to the selected operator. */
  public onAnchorCommentBoxes(): void {
    if (!this.canAnchorCommentBoxes()) {
      return;
    }
    const operatorID = this.highlightedOperatorIds[0];
    const commentBoxIDs = Array.from(this.highlightedCommentBoxIds);
    this.workflowActionService
      .getTexeraGraph()
      .bundleActions(() =>
        commentBoxIDs.forEach(commentBoxID => this.workflowActionService.anchorCommentBox(commentBoxID, operatorID))
      );
  }

  private getSelectedAnchoredCommentBoxIDs(): string[] {
    const texeraGraph = this.workflowActionService.getTexeraGraph();
    // The highlight stream can still name a comment box that has just been deleted.
    return this.highlightedCommentBoxIds.filter(
      commentBoxID =>
        texeraGraph.hasCommentBox(commentBoxID) &&
        texeraGraph.getCommentBox(commentBoxID).anchoredOperatorID !== undefined
    );
  }

  public canDetachCommentBoxes(): boolean {
    return (
      this.canModify &&
      this.highlightedOperatorIds.length === 0 &&
      !this.hasHighlightedLinks() &&
      this.getSelectedAnchoredCommentBoxIDs().length > 0
    );
  }

  /** Detaches the selected anchored comment boxes, so they float again. */
  public onDetachCommentBoxes(): void {
    if (!this.canDetachCommentBoxes()) {
      return;
    }
    const commentBoxIDs = this.getSelectedAnchoredCommentBoxIDs();
    this.workflowActionService
      .getTexeraGraph()
      .bundleActions(() =>
        commentBoxIDs.forEach(commentBoxID => this.workflowActionService.detachCommentBox(commentBoxID))
      );
  }

  private registerWorkflowModifiableChangedHandler() {
    this.workflowActionService
      .getWorkflowModificationEnabledStream()
      .pipe(untilDestroyed(this))
      .subscribe(modifiable => (this.isWorkflowModifiable = modifiable));
  }

  /**
   * This is the handler for the execution result export button for only highlighted operators.
   *
   */
  public onClickExportHighlightedExecutionResult(): void {
    this.modalService.create({
      nzTitle: "Export Highlighted Operators Result",
      nzContent: ResultExportationComponent,
      nzData: {
        workflowName: this.workflowActionService.getWorkflowMetadata()?.name,
        sourceTriggered: "context-menu",
      },
      nzFooter: null,
    });
  }
}
