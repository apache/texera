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
  ElementRef,
  HostListener,
  Input,
  OnChanges,
  OnDestroy,
  OnInit,
  SimpleChanges,
  Type,
  ViewChild,
  ViewRef,
} from "@angular/core";
import { merge, skip } from "rxjs";
import { WorkflowActionService } from "../../service/workflow-graph/model/workflow-action.service";
import { OperatorPropertyEditFrameComponent } from "./operator-property-edit-frame/operator-property-edit-frame.component";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { PortPropertyEditFrameComponent } from "./port-property-edit-frame/port-property-edit-frame.component";
import { NzResizeEvent, NzResizableDirective, NzResizeHandlesComponent } from "ng-zorro-antd/resizable";
import { calculateTotalTranslate3d } from "../../../common/util/panel-dock";
import { PanelService } from "../../service/panel/panel.service";
import { FormBindingService } from "../../service/form-binding/form-binding.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";
import { NzMenuDirective, NzMenuItemComponent, NzMenuDividerDirective } from "ng-zorro-antd/menu";
import { NgClass, NgIf, NgComponentOutlet } from "@angular/common";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { CdkDrag, CdkDragHandle } from "@angular/cdk/drag-drop";
import { NzSpaceCompactItemDirective } from "ng-zorro-antd/space";
import { NzButtonComponent } from "ng-zorro-antd/button";

/**
 * PropertyEditorComponent is the panel that allows user to edit operator properties.
 * Depending on the highlighted operator or link, it displays OperatorPropertyEditFrameComponent
 * or BreakpointPropertyEditFrameComponent accordingly
 *
 */
@UntilDestroy()
@Component({
  selector: "texera-property-editor",
  templateUrl: "property-editor.component.html",
  styleUrls: ["property-editor.component.scss"],
  imports: [
    NzMenuDirective,
    NgClass,
    NgIf,
    NzMenuItemComponent,
    ɵNzTransitionPatchDirective,
    NzIconDirective,
    NzTooltipDirective,
    CdkDrag,
    NzResizableDirective,
    NzSpaceCompactItemDirective,
    NzButtonComponent,
    NzMenuDividerDirective,
    CdkDragHandle,
    NgComponentOutlet,
    NzResizeHandlesComponent,
  ],
})
export class PropertyEditorComponent implements OnInit, OnDestroy, OnChanges {
  @ViewChild("contentWrapper") contentWrapperRef!: ElementRef;
  protected readonly window = window;
  id = -1;
  width = 260;
  height = Math.max(300, window.innerHeight * 0.6);
  currentComponent: Type<any> | null = null;
  @Input() exposeChoosing = false;
  /** Form View previews leave the docked panel’s placement alone. */
  @Input() persistPlacement = true;
  /** Read-only frames suppress shared edits and presence updates. */
  @Input() actsAsEditor = true;
  public get formViewFeatureEnabled(): boolean {
    return this.config.env.formViewEnabled;
  }

  public toggleChoosing(): void {
    this.formBindingService.setChoosing(!this.formBindingService.isChoosing());
  }

  public get choosing(): boolean {
    return this.exposeChoosing || this.formBindingService.isChoosing();
  }
  componentInputs = {};
  dragPosition = { x: 0, y: 0 };
  returnPosition = { x: 0, y: 0 };
  constructor(
    public workflowActionService: WorkflowActionService,
    private changeDetectorRef: ChangeDetectorRef,
    private panelService: PanelService,
    private formBindingService: FormBindingService,
    private config: GuiConfigService,
    private elementRef: ElementRef
  ) {
    const width = localStorage.getItem("right-panel-width");
    if (width) this.width = Number(width);
    this.height = Number(localStorage.getItem("right-panel-height")) || this.height;
  }

  // Formly builds the fields once per frame. Rebuild them when edit permissions change.
  ngOnChanges(changes: SimpleChanges): void {
    const remountOn = ["exposeChoosing", "actsAsEditor"];
    if (remountOn.some(input => changes[input] !== undefined && !changes[input].firstChange)) {
      this.remountOperatorFrame();
      if (this.currentComponent === PortPropertyEditFrameComponent)
        this.componentInputs = { ...this.componentInputs, actsAsEditor: this.actsAsEditor };
    }
  }

  ngOnInit(): void {
    if (this.persistPlacement) {
      const container = this.rightContainer()!;
      const style = localStorage.getItem("right-panel-style");
      if (style) container.style.cssText = style;
      const [xOffset, yOffset, _] = calculateTotalTranslate3d(container.style.transform);
      this.returnPosition = { x: -xOffset, y: -yOffset };
    }
    // The first frame reads the current value directly. Only later toggles need a remount.
    this.formBindingService.choosing$.pipe(skip(1), untilDestroyed(this)).subscribe(() => this.remountOperatorFrame());
    this.registerHighlightEventsHandler();
    this.panelService.closePanelStream.pipe(untilDestroyed(this)).subscribe(() => this.closePanel());
    this.panelService.resetPanelStream.pipe(untilDestroyed(this)).subscribe(() => {
      this.resetPanelPosition();
      this.openPanel();
    });
  }

  private updateHeightBasedOnContent(): void {
    setTimeout(() => {
      const contentEl = this.contentWrapperRef?.nativeElement;
      if (contentEl) {
        const contentHeight = contentEl.scrollHeight;
        const maxHeight = this.window.innerHeight * 0.6;
        this.height = Math.min(contentHeight + 40, maxHeight);
        this.changeDetectorRef.detectChanges();
      }
    });
  }

  /** Recreate Formly in the next change detection pass after flushing the old frame. */
  private remountOperatorFrame(): void {
    if (this.currentComponent !== OperatorPropertyEditFrameComponent) return;
    this.workflowActionService.editorChanging$.next();
    const inputs = { ...this.componentInputs, exposeChoosing: this.choosing, actsAsEditor: this.actsAsEditor };
    this.currentComponent = null;
    setTimeout(() => {
      if ((this.changeDetectorRef as ViewRef).destroyed) return;
      this.componentInputs = inputs;
      this.currentComponent = OperatorPropertyEditFrameComponent;
      this.changeDetectorRef.detectChanges();
      this.updateHeightBasedOnContent();
    });
  }

  @HostListener("window:beforeunload")
  ngOnDestroy(): void {
    if (this.persistPlacement) {
      localStorage.setItem("right-panel-width", String(this.width));
      localStorage.setItem("right-panel-height", String(this.height));

      const rightContainer = this.rightContainer();
      if (rightContainer) {
        localStorage.setItem("right-panel-style", rightContainer.style.cssText);
      }
    }
  }

  private rightContainer(): HTMLElement | null {
    return (this.elementRef.nativeElement as HTMLElement).querySelector<HTMLElement>("#right-container");
  }

  /**
   * Shows the selection the panel mounts into, then follows every change to it: one operator or
   * one port opens its frame, anything else (nothing, several things, a link) shows no frame.
   */
  registerHighlightEventsHandler() {
    // The selection outlives this panel: it lives in the graph wrapper, which both views of a
    // workflow share and hand over between them, so a panel mounting into an existing selection
    // never sees the event that made it. Show it now, then follow the changes -- otherwise the
    // panel looks empty until the selection changes, and clicking the very step it should be
    // showing is a no-op (an already-highlighted element emits nothing). Only when something is
    // selected: a fresh mount has no frame to clear, and the no-frame branch is for a selection
    // being dropped (it clears the editing marker and resizes the docked panel to its empty
    // content), which a mount must not do. A link or a comment box alone leaves the panel as it
    // mounted, empty -- what the branch would have shown anyway.
    const wrapper = this.workflowActionService.getJointGraphWrapper();
    if (wrapper.getCurrentHighlightedOperatorIDs().length > 0 || wrapper.getCurrentHighlightedPortIDs().length > 0) {
      this.showHighlighted();
    }
    merge(
      this.workflowActionService.getJointGraphWrapper().getJointOperatorHighlightStream(),
      this.workflowActionService.getJointGraphWrapper().getJointOperatorUnhighlightStream(),
      this.workflowActionService.getJointGraphWrapper().getLinkHighlightStream(),
      this.workflowActionService.getJointGraphWrapper().getLinkUnhighlightStream(),
      this.workflowActionService.getJointGraphWrapper().getJointCommentBoxHighlightStream(),
      this.workflowActionService.getJointGraphWrapper().getJointCommentBoxUnhighlightStream(),
      this.workflowActionService.getJointGraphWrapper().getJointPortHighlightStream(),
      this.workflowActionService.getJointGraphWrapper().getJointPortUnhighlightStream()
    )
      .pipe(untilDestroyed(this))
      .subscribe(_ => this.showHighlighted());
  }

  /**
   * Show whatever the shared selection holds right now: one operator, one port, or nothing. Not
   * while the graph is mid-sync with the shared model: the highlight set is then in flux and would
   * be read again when the sync ends.
   */
  private showHighlighted(): void {
    if (!this.workflowActionService.getTexeraGraph().getSyncTexeraGraph()) {
      return;
    }
    const highlightedOperators = this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedOperatorIDs();
    const highlightedLinks = this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedLinkIDs();
    const highlightedPorts = this.workflowActionService.getJointGraphWrapper().getCurrentHighlightedPortIDs();

    if (highlightedOperators.length === 1 && highlightedLinks.length === 0 && highlightedPorts.length === 0) {
      this.currentComponent = OperatorPropertyEditFrameComponent;
      this.componentInputs = {
        currentOperatorId: highlightedOperators[0],
        exposeChoosing: this.choosing,
        actsAsEditor: this.actsAsEditor,
      };
    } else if (highlightedPorts.length === 1 && highlightedLinks.length === 0) {
      this.currentComponent = PortPropertyEditFrameComponent;
      this.componentInputs = { currentPortID: highlightedPorts[0], actsAsEditor: this.actsAsEditor };
    } else {
      this.currentComponent = null;
      this.componentInputs = {};
      // Same gate as the frame's own broadcast: a viewer mount publishes nothing on the
      // shared awareness channel, in either direction.
      if (this.actsAsEditor) {
        this.workflowActionService.getTexeraGraph().updateSharedModelAwareness("currentlyEditing", undefined);
      }
    }
    this.changeDetectorRef.detectChanges();
    this.updateHeightBasedOnContent();
  }
  onResize({ width, height }: NzResizeEvent) {
    cancelAnimationFrame(this.id);
    this.id = requestAnimationFrame(() => {
      this.width = width!;
      this.height = height!;
    });
  }

  openPanel() {
    this.width = 280;
    this.height = 300;
    this.updateHeightBasedOnContent();
  }

  closePanel() {
    this.width = 0;
    this.height = 65;
  }

  resetPanelPosition() {
    this.dragPosition = { x: this.returnPosition.x, y: this.returnPosition.y };
  }
}
