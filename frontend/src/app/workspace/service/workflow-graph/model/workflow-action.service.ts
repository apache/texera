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

import { Injectable } from "@angular/core";

import * as joint from "jointjs";
import * as Y from "yjs";
import { v4 as uuid } from "uuid";
import { cloneDeep, isEqual } from "lodash-es";
import { BehaviorSubject, merge, Observable, Subject } from "rxjs";
import {
  ExecutionMode,
  getDefaultFormBinding,
  FormBindingConfig,
  Workflow,
  WorkflowContent,
  WorkflowSettings,
} from "../../../../common/type/workflow";
import { WorkflowMetadata } from "../../../../dashboard/type/workflow-metadata.interface";
import {
  Comment,
  CommentBox,
  LogicalPort,
  OperatorLink,
  OperatorPredicate,
  Point,
  PortDescription,
} from "../../../types/workflow-common.interface";
import { JointUIService } from "../../joint-ui/joint-ui.service";
import { OperatorMetadataService } from "../../operator-metadata/operator-metadata.service";
import { UndoRedoService } from "../../undo-redo/undo-redo.service";
import { WorkflowUtilService } from "../util/workflow-util.service";
import { JointGraphWrapper } from "./joint-graph-wrapper";
import { SyncTexeraModel } from "./sync-texera-model";
import { WorkflowGraph, WorkflowGraphReadonly } from "./workflow-graph";
import { filter } from "rxjs/operators";
import { isDefined } from "../../../../common/util/predicate";
import { remapParameterPermissions } from "../../../../common/util/parameter-permissions";
import { User } from "../../../../common/type/user";
import { SharedModelChangeHandler } from "./shared-model-change-handler";
import { ContentMetaKey, ContentMetaValue, SharedModel } from "./shared-model";
import { MacroTerminal, MacroTerminals } from "../../macro/macro-terminals";
import { createYTypeFromObject } from "../../../types/shared-editing.interface";
import { GuiConfigService } from "../../../../common/service/gui-config.service";
import {
  isMacro,
  assertWorkflowIDs,
  macroType,
  readMacroInterface,
  linkFitsMacroPorts,
  isMacroTerminal,
  mergeMacroDefinitions,
  MacroDefinition,
  MacroExpansion,
  MacroInterface,
} from "../../../../common/util/workflow-macro";

/** A content-meta seed waiting to land (see seedContentMeta): its identity, and how to stop
 *  listening for the sync it waits on once it is superseded or cancelled. */
interface ContentMetaSeed {
  detach?: () => void;
}

interface MacroUndoGroup {
  undone: boolean;
  items: [Y.UndoManager, Y.UndoManager["undoStack"][number]][];
}

interface ContentMetaState {
  pendingContentMeta: Map<ContentMetaKey, { value: ContentMetaValue; edit: boolean }>;
  contentMetaSeeds: Map<ContentMetaKey, ContentMetaSeed>;
  seedingContentMetaKeys: Set<ContentMetaKey>;
  roomOwnedContentMeta: Set<ContentMetaKey>;
  seededContentMetaKeys: Set<ContentMetaKey>;
}
export interface WorkflowEditorSession {
  shared: SharedModel;
  metadata: WorkflowMetadata;
  modifiable: boolean;
  viewport?: { zoom: number; offset: { tx: number; ty: number } };
}

export const DEFAULT_WORKFLOW_NAME = "Untitled Workflow";
export const DEFAULT_WORKFLOW = {
  name: DEFAULT_WORKFLOW_NAME,
  description: undefined,
  wid: 0,
  creationTime: undefined,
  lastModifiedTime: undefined,
  isPublished: 0,
  readonly: false,
};

/**
 *
 * WorkflowActionService exposes functions (actions) to modify the workflow graph model of Texera,
 *  such as addOperator, deleteOperator, addLink, deleteLink, etc.
 *
 * WorkflowActionService bundles a series of steps into atomic actions, like adding an operator and its outgoing link.
 *  It also checks the validity of these actions, for example, throws an error if deleting a nonsexist operator.
 *
 * All changes(actions) to the workflow graph should be called through WorkflowActionService,
 *
 * With the introduction of shared editing using yjs, WorkflowActionService will only make changes to its internal
 *  <code>{@link WorkflowGraph}</code>, and <code>{@link SharedModelChangeHandler}</code> will listen to changes to the
 *  WorkflowGraph to update JointGraph.
 *
 * For an overview of the services and updates with shared editing in WorkflowGraphModule, see workflow-graph-design.md.
 *
 */

import { MacroExpansionService } from "../../macro/macro-expansion.service";

@Injectable({
  providedIn: "root",
})
export class WorkflowActionService {
  private readonly texeraGraph: WorkflowGraph;
  private readonly jointGraph: joint.dia.Graph;
  private readonly jointGraphWrapper: JointGraphWrapper;
  public readonly macroTerminals: MacroTerminals;
  private readonly syncTexeraModel: SyncTexeraModel;
  private readonly sharedModelChangeHandler: SharedModelChangeHandler;
  // variable to temporarily hold the current workflow to switch view to a particular version
  private tempWorkflow?: Workflow;
  private workflowModificationEnabled = true;
  private enableModificationStream = new BehaviorSubject<boolean>(true);
  private highlightingEnabled = false;
  private centerPoint: Point = { x: 0, y: 0 };

  private workflowMetadata: WorkflowMetadata;
  private workflowMetadataChangeSubject: Subject<WorkflowMetadata> = new Subject<WorkflowMetadata>();

  private workflowResetSubject = new Subject<void>();
  public readonly macroChanged$ = new Subject<void>();
  public readonly editorChanging$ = new Subject<void>();
  private macroDefinitionsCache?: { source: MacroDefinition[]; definitions: MacroDefinition[] };
  public executionWorkflow?: () => Workflow;
  public runtimeMacroContent?: (current: WorkflowContent) => WorkflowContent | undefined;
  public runtimeOperatorIDs?: () => Record<string, string> | undefined;
  public runtimeProperties?: (id: string) => OperatorPredicate["operatorProperties"] | undefined;
  public runtimeBoundaryLinks?: () => { terminal: MacroTerminal; links: OperatorLink[] }[];
  public getExecutionWorkflowMetadata(): WorkflowMetadata {
    return this.executionWorkflow?.() ?? this.getWorkflowMetadata();
  }

  // The Form View definition. Presentation, not structure, but it still lives in the shared
  // doc (shared-model contentMetaMap, key "formBinding") so a co-editor sees it live and no
  // collaborator's whole-content autosave overwrites it with a stale copy. workflowSettings
  // is kept there too (key "settings") for the same reason.
  private formBindingChangeSubject = new Subject<FormBindingConfig>();
  public readonly formBindingChanged$: Observable<FormBindingConfig> = this.formBindingChangeSubject.asObservable();
  // A settings change, this client's or a co-editor's, for the settings panel to refresh from. Not
  // part of workflowChanged, unlike the form definition (see observeContentMeta).
  private workflowSettingsChangeSubject = new Subject<WorkflowSettings>();
  public readonly workflowSettingsChanged$: Observable<WorkflowSettings> =
    this.workflowSettingsChangeSubject.asObservable();
  private readonly contentMetaStates = new WeakMap<SharedModel, ContentMetaState>();
  private readonly observedModels = new WeakSet<SharedModel>();
  private get contentMetaState(): ContentMetaState {
    return this.stateFor(this.texeraGraph.sharedModel);
  }
  private stateFor(shared: SharedModel): ContentMetaState {
    let state = this.contentMetaStates.get(shared);
    if (!state) {
      state = {
        pendingContentMeta: new Map(),
        contentMetaSeeds: new Map(),
        seedingContentMetaKeys: new Set(),
        roomOwnedContentMeta: new Set(),
        seededContentMetaKeys: new Set(),
      };
      this.contentMetaStates.set(shared, state);
    }
    return state;
  }

  constructor(
    private operatorMetadataService: OperatorMetadataService,
    private jointUIService: JointUIService,
    private undoRedoService: UndoRedoService,
    private workflowUtilService: WorkflowUtilService,
    private config: GuiConfigService,
    public readonly macroExpansion: MacroExpansionService
  ) {
    this.texeraGraph = new WorkflowGraph();
    this.operatorMetadataService.setMacroProvider(() => this.getMacroDependencies());
    this.jointGraph = new joint.dia.Graph();
    this.jointGraphWrapper = new JointGraphWrapper(this.jointGraph);

    this.syncTexeraModel = new SyncTexeraModel(this.texeraGraph, this.jointGraphWrapper);
    this.sharedModelChangeHandler = new SharedModelChangeHandler(
      this.texeraGraph,
      this.jointGraph,
      this.jointGraphWrapper,
      this.jointUIService
    );
    this.sharedModelChangeHandler.setConfigService(this.config);
    this.workflowMetadata = DEFAULT_WORKFLOW;
    this.undoRedoService.setUndoManager(this.texeraGraph.sharedModel.undoManager);

    // Watch the shared content map, re-attaching whenever the shared model is recreated
    // (opening another workflow), the same way SharedModelChangeHandler re-attaches its
    // graph observers. A formBinding change from a local edit or a co-editor is republished
    // on formBindingChanged$ so the Form View re-renders and the existing autosave picks it
    // up. The reload seed is skipped -- like the graph seed -- so opening a workflow is not
    // announced as an edit and does not save on every open.
    this.observeContentMeta();
    this.texeraGraph.newYDocLoadedSubject.subscribe(() => this.observeContentMeta());

    this.handleJointElementDrag();
    this.macroTerminals = new MacroTerminals(this);
  }

  private observeContentMeta(): void {
    const shared = this.texeraGraph.sharedModel;
    if (this.observedModels.has(shared)) return;
    this.observedModels.add(shared);
    const state = this.stateFor(shared);
    const contentMetaMap = shared.contentMetaMap;
    contentMetaMap.observe(event => {
      if (!event.transaction.local) {
        // An entry that arrived from the room belongs to the room, a co-editor's value or its
        // cleared mark alike: the seed a workflow is opened with yields to it (see seedContentMeta).
        // The first sync delivers the room's state as a remote transaction, which is how an
        // opening client learns what the room already holds.
        for (const key of event.changes.keys.keys()) {
          state.roomOwnedContentMeta.add(key as ContentMetaKey);
        }
      }
      if (shared !== this.texeraGraph.sharedModel || this.jointGraphWrapper.getReloadingWorkflow()) {
        return;
      }
      if (event.changes.keys.has("formBinding") && this.announces("formBinding")) {
        this.formBindingChangeSubject.next(this.getFormBinding());
      }
      if (
        ["macroInterface", "macroDependencies"].some(
          key => event.changes.keys.has(key) && this.announces(key as ContentMetaKey)
        )
      ) {
        this.macroChanged$.next();
      }
      // Settings are announced the same way, so a co-editor's change reaches the settings panel,
      // which refreshes from this stream, instead of sitting stale until an unrelated edit. Not
      // through workflowChanged, though: the panel persists a settings change itself, and the
      // autosave behind workflowChanged would save it a second time, cutting a second version.
      if (event.changes.keys.has("settings") && this.announces("settings")) {
        this.workflowSettingsChangeSubject.next(this.getWorkflowSettings());
      }
    });
    shared.yDoc.on("destroy", () => {
      for (const key of [...state.contentMetaSeeds.keys()]) this.cancelContentMetaSeed(key, state);
    });
    shared.undoManager.on("stack-item-popped", ({ stackItem, type }) => {
      const destination = type === "undo" ? shared.undoManager.redoStack : shared.undoManager.undoStack;
      const parents: MacroUndoGroup | undefined = stackItem.meta.get("macroParents");
      if (parents) {
        parents.undone = type === "undo";
        const inverse: MacroUndoGroup["items"] = [];
        for (const [manager, item] of parents.items.slice().reverse()) {
          // Do not undo a later, unrelated edit in a suspended parent document.
          if ((parents.undone ? manager.undoStack : manager.redoStack).at(-1) !== item) continue;
          manager[type]();
          inverse.push([manager, (parents.undone ? manager.redoStack : manager.undoStack).at(-1)!]);
        }
        parents.items = inverse;
        destination.at(-1)?.meta.set("macroParents", parents);
      }
      if (stackItem.meta.has("macroContent"))
        destination.at(-1)?.meta.set("macroContent", stackItem.meta.get("macroContent"));
      const snapshots = stackItem.meta.get("macroContent");
      if (!snapshots) return;
      shared.yDoc.transact(() => {
        for (const [key, value] of snapshots[type === "undo" ? "before" : "after"]) {
          this.seedContentMeta(key, value, true, shared);
        }
      }, "macro-content-undo");
      this.formBindingChangeSubject.next(this.getFormBinding());
      this.macroChanged$.next();
    });
  }

  /** Whether a change to a key in the shared map is announced: not a seed's own write, which is an
   *  open and not an edit; and not while an edit held for the first sync owns the key -- that edit
   *  was announced when it was made, reads answer it, and its landing is a seed's write. */
  private announces(key: ContentMetaKey): boolean {
    return (
      !this.contentMetaState.seedingContentMetaKeys.has(key) && !this.contentMetaState.pendingContentMeta.get(key)?.edit
    );
  }

  private getDefaultSettings(): WorkflowSettings {
    return {
      dataTransferBatchSize: this.config.env.defaultDataTransferBatchSize,
      executionMode: this.config.env.defaultExecutionMode,
    };
  }

  /**
   * Workflow modification lock interface (allows or prevents commands that would modify the workflow graph).
   */
  public enableWorkflowModification() {
    if (!this.workflowMetadata.readonly && !this.workflowModificationEnabled) {
      this.workflowModificationEnabled = true;
      this.enableModificationStream.next(true);
      this.undoRedoService.enableWorkFlowModification();
    }
  }

  public disableWorkflowModification() {
    this.workflowModificationEnabled = false;
    this.enableModificationStream.next(false);
    this.undoRedoService.disableWorkFlowModification();
  }

  public checkWorkflowModificationEnabled(): boolean {
    return this.workflowModificationEnabled;
  }

  public getWorkflowModificationEnabledStream(): Observable<boolean> {
    return this.enableModificationStream.asObservable();
  }

  /**
   * Gets joint paper, mainly used for co-editor presence.
   */
  public getJointGraph(): joint.dia.Graph {
    return this.jointGraph;
  }

  /**
   * Gets the read-only version of the TexeraGraph
   *  to access the properties and event streams.
   *
   * Texera Graph contains information about the logical workflow plan of Texera,
   *  such as the types and properties of the operators.
   */
  public getTexeraGraph(): WorkflowGraphReadonly {
    return this.texeraGraph;
  }

  /**
   * Gets the JointGraph Wrapper, which contains
   *  getter for properties and event streams as RxJS Observables.
   *
   * JointJS Graph contains information about the UI,
   *  such as the position of operator elements, and the event of user dragging a cell around.
   */
  public getJointGraphWrapper(): JointGraphWrapper {
    return this.jointGraphWrapper;
  }

  public getCenterPoint(): Point {
    return this.centerPoint;
  }

  //////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
  //                                      Below are all the actions available.                                        //
  //////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * Adds an operator to the workflow graph at a point.
   * Throws an Error if the operator ID already existed in the Workflow Graph.
   *
   * @param operator
   * @param point
   */
  public addOperator(operator: OperatorPredicate, point: Point): void {
    this.texeraGraph.assertOperatorNotExists(operator.operatorID);
    let dependencies: MacroDefinition[] | undefined;
    if (isMacro(operator) && !this.getMacroDependencies().some(d => macroType(d) === operator.operatorType)) {
      const definition = this.operatorMetadataService.getMacroDefinition(operator.operatorType);
      if (!definition) throw new Error("Missing pinned macro version");
      dependencies = [...this.getMacroDependencies(), definition, ...(definition.content.macroDependencies ?? [])];
    }
    // turn off multiselect since there's only one operator added
    this.jointGraphWrapper.setMultiSelectMode(false);
    // check that the operator type exists
    if (!this.operatorMetadataService.operatorTypeExists(operator.operatorType)) {
      throw new Error(`operator type ${operator.operatorType} is invalid`);
    }

    this.texeraGraph.bundleActions(() => {
      if (dependencies) this.setMacroDependencies(dependencies);
      // add operator to texera graph
      this.texeraGraph.addOperator(operator);
      this.texeraGraph.sharedModel.elementPositionMap?.set(operator.operatorID, point);
    });
  }

  /**
   * Deletes an operator from the workflow graph, also deleting associated links.
   * Throws an Error if the operator ID doesn't exist in the Workflow Graph.
   * @param operatorID
   */
  public deleteOperator(operatorID: string): void {
    this.unhighlightOperators(operatorID);
    this.texeraGraph.bundleActions(() => {
      this.getTexeraGraph()
        .getAllLinks()
        .filter(link => link.source.operatorID === operatorID || link.target.operatorID === operatorID)
        .forEach(link => this.deleteLinkWithID(link.linkID));
      this.texeraGraph.assertOperatorExists(operatorID);
      this.texeraGraph.deleteOperator(operatorID);
      if (this.texeraGraph.sharedModel.elementPositionMap.has(operatorID))
        this.texeraGraph.sharedModel.elementPositionMap.delete(operatorID);
    });
  }

  public addPort(operatorID: string, isInput: boolean, disallowMultiInputs?: boolean): void {
    const operator = this.texeraGraph.getOperator(operatorID);
    // TODO: use uniform serde to calculate the portID
    const prefix = isInput ? "input-" : "output-";
    let suffix = isInput ? operator.inputPorts.length : operator.outputPorts.length;
    let portID = prefix + suffix;
    // make sure portID has no conflict
    while ((isInput ? operator.inputPorts : operator.outputPorts).some(p => p.portID === portID)) {
      suffix += 1;
      portID = prefix + suffix;
    }

    const terminal = isMacroTerminal(operator);
    const port: PortDescription = {
      portID: terminal ? prefix + uuid() : portID,
      displayName: terminal ? (isInput ? "Output" : "Input") : "",
      disallowMultiInputs: terminal && isInput ? true : disallowMultiInputs,
      isDynamicPort: true,
      dependencies: [],
    };

    if (!operator.dynamicInputPorts && isInput) {
      throw new Error(`operator ${operatorID} does not have dynamic input ports`);
    }
    if (!operator.dynamicOutputPorts && !isInput) {
      throw new Error(`operator ${operatorID} does not have dynamic output ports`);
    }
    if (!isInput && disallowMultiInputs !== undefined) {
      throw new Error("error: disallowMultiInputs property of an output port should not be specified");
    }

    this.texeraGraph.bundleActions(() => {
      // add port to the operator
      this.texeraGraph.assertOperatorExists(operatorID);
      this.texeraGraph.addPort(operatorID, port, isInput);
    });
  }

  public removePort(operatorID: string, isInput: boolean): void {
    this.texeraGraph.bundleActions(() => {
      this.texeraGraph.assertOperatorExists(operatorID);
      const selected = this.jointGraphWrapper.getCurrentHighlightedPortIDs().find(p => p.operatorID === operatorID);
      this.texeraGraph.removePort(operatorID, isInput, selected?.portID);
    });
  }

  /**
   * Unhighlight currently selected elements and adds a comment box.
   * @param commentBox
   */
  public addCommentBox(commentBox: CommentBox): void {
    const currentHighlights = this.jointGraphWrapper.getCurrentHighlights();
    this.jointGraphWrapper.unhighlightElements(currentHighlights);
    this.jointGraphWrapper.setMultiSelectMode(false);
    this.texeraGraph.bundleActions(() => {
      this.texeraGraph.addCommentBox({ ...commentBox, comments: [] });
      for (const comment of commentBox.comments) {
        this.addComment(comment, commentBox.commentBoxID);
      }
    });
  }

  /**
   * Adds given operators and links to the workflow graph.
   * @param operatorsAndPositions
   * @param links
   * @param commentBoxes
   */
  public addOperatorsAndLinks(
    operatorsAndPositions: readonly { op: OperatorPredicate; pos: Point }[],
    links?: readonly OperatorLink[],
    commentBoxes?: ReadonlyArray<CommentBox>
  ): void {
    const current = this.getWorkflowContent();
    assertWorkflowIDs({
      ...current,
      operators: [...current.operators, ...operatorsAndPositions.map(item => item.op)],
      links: [...current.links, ...(links ?? [])],
      commentBoxes: [...current.commentBoxes, ...(commentBoxes ?? [])],
    });
    // remember currently highlighted operators and groups
    const currentHighlights = this.jointGraphWrapper.getCurrentHighlights();
    // unhighlight previous highlights
    this.jointGraphWrapper.unhighlightElements(currentHighlights);
    this.jointGraphWrapper.setMultiSelectMode(operatorsAndPositions.length > 1);
    this.texeraGraph.bundleActions(() => {
      for (const operatorsAndPosition of operatorsAndPositions) {
        this.addOperator(operatorsAndPosition.op, operatorsAndPosition.pos);
      }
      if (links) {
        for (let i = 0; i < links.length; i++) {
          this.addLink(links[i]);
        }
      }
      if (isDefined(commentBoxes)) {
        commentBoxes.forEach(commentBox => this.addCommentBox(commentBox));
      }
    });
  }

  /**
   * Deletes a comment box.
   * @param commentBoxID
   */
  public deleteCommentBox(commentBoxID: string): void {
    this.texeraGraph.assertCommentBoxExists(commentBoxID);
    this.texeraGraph.deleteCommentBox(commentBoxID);
  }

  /**
   * Deletes given operators and links from the workflow graph.
   * @param operatorIDs
   */
  public deleteOperatorsAndLinks(operatorIDs: readonly string[]): void {
    const operatorIDsCopy = Array.from(new Set(operatorIDs));
    this.texeraGraph.bundleActions(() => {
      // delete links related to the deleted operator
      this.getTexeraGraph()
        .getAllLinks()
        .filter(
          link => operatorIDsCopy.includes(link.source.operatorID) || operatorIDsCopy.includes(link.target.operatorID)
        )
        .forEach(link => this.deleteLinkWithID(link.linkID));
      operatorIDsCopy.forEach(operatorID => {
        this.deleteOperator(operatorID);
      });
    });
  }

  /**
   * Handles the auto layout function
   *
   */
  // Originally: drag Operator
  public autoLayoutWorkflow(): void {
    // This also changes element positions, but we handle this separately.
    this.texeraGraph.bundleActions(() => {
      this.undoRedoService.setListenJointCommand(false);
      this.jointGraphWrapper.autoLayoutJoint();
      for (const operator of this.texeraGraph.getAllOperators()) {
        const operatorID = operator.operatorID;
        const newPosition = this.jointGraphWrapper.getElementPosition(operatorID);
        if (this.texeraGraph.sharedModel.elementPositionMap.get(operatorID) !== newPosition) {
          this.texeraGraph.sharedModel.elementPositionMap.set(operatorID, newPosition);
        }
      }
      for (const commentBox of this.texeraGraph.getAllCommentBoxes()) {
        const commentBoxID = commentBox.commentBoxID;
        const newPosition = this.jointGraphWrapper.getElementPosition(commentBoxID);
        if (this.texeraGraph.sharedModel.elementPositionMap.get(commentBoxID) !== newPosition) {
          this.texeraGraph.sharedModel.elementPositionMap.set(commentBoxID, newPosition);
        }
      }
      this.undoRedoService.setListenJointCommand(true);
    });
  }

  /**
   * Calculating the top-left (minimum x and y) position of all operators
   */
  public calculateTopLeftOperatorPosition(): void {
    const positions = this.jointGraph
      .getElements()
      .filter(e => this.texeraGraph.hasOperator(String(e.id)))
      .map(e => e.position());
    if (positions.length)
      this.centerPoint = {
        x: Math.min(...positions.map(p => p.x)),
        y: Math.min(...positions.map(p => p.y)),
      };
  }

  /**
   * Adds a link to the workflow graph
   * Throws an Error if the link ID or the link with same source and target already exists.
   * @param link
   */
  public addLink(link: OperatorLink): void {
    this.texeraGraph.assertLinkNotExists(link);
    this.texeraGraph.assertLinkIsValid(link);
    this.texeraGraph.addLink(link);
  }

  /**
   * Deletes a link with the linkID from the workflow graph
   * Throws an Error if the linkID doesn't exist in the workflow graph.
   * @param linkID
   */
  public deleteLinkWithID(linkID: string): void {
    this.texeraGraph.assertLinkWithIDExists(linkID);
    this.unhighlightLinks(linkID);
    this.texeraGraph.deleteLinkWithID(linkID);
  }

  /**
   * Deletes a link based on the source and target port.
   * @param source
   * @param target
   */
  public deleteLink(source: LogicalPort, target: LogicalPort): void {
    const link = this.getTexeraGraph().getLink(source, target);
    this.deleteLinkWithID(link.linkID);
  }

  /**
   * Replaces the property object with a new one. This is a coarse-grained method for shared-editing.
   * @param operatorID
   * @param newProperty
   */
  public setOperatorProperty(operatorID: string, newProperty: object): void {
    this.texeraGraph.bundleActions(() => {
      const binding = this.getFormBinding();
      const operator = this.texeraGraph.getOperator(operatorID);
      const previous = operator.operatorProperties;
      const next = newProperty as Record<string, unknown>;
      // Remap list grants in the same undo transaction as the author's change.
      const fields = binding.fields.map(field => {
        const { propertyKey, permissions } = field;
        if (field.operatorID !== operatorID || !permissions || previous[propertyKey] === next[propertyKey])
          return field;
        const schema = isMacro(operator)
          ? this.operatorMetadataService.getOperatorSchema(operator.operatorType).jsonSchema.properties?.[propertyKey]
          : undefined;
        const property = typeof schema === "object" ? schema : undefined;
        const child = property?.widget?.formlyConfig.props?.["parameterPermissions"];
        const updated = remapParameterPermissions(
          permissions,
          previous[propertyKey] ?? property?.default,
          next[propertyKey] ?? property?.default,
          child && { child, defaults: property?.default }
        );
        return isEqual(permissions, updated) ? field : { ...field, permissions: updated };
      });
      this.texeraGraph.setOperatorProperty(operatorID, newProperty);
      if (fields.some((field, i) => field !== binding.fields[i])) this.setFormBinding({ ...binding, fields });
    });
  }

  public setPortProperty(operatorPortID: LogicalPort, newProperty: object) {
    this.texeraGraph.bundleActions(() => {
      this.texeraGraph.setPortProperty(operatorPortID, newProperty);
    });
  }

  public addComment(comment: Comment, commentBoxID: string): void {
    this.texeraGraph.bundleActions(() => {
      this.texeraGraph.addCommentToCommentBox(comment, commentBoxID);
    });
  }

  public deleteComment(creatorID: number, creationTime: string, commentBoxID: string): void {
    this.texeraGraph.bundleActions(() => {
      this.texeraGraph.deleteCommentFromCommentBox(creatorID, creationTime, commentBoxID);
    });
  }

  public editComment(creatorID: number, creationTime: string, commentBoxID: string, newContent: string): void {
    this.texeraGraph.bundleActions(() => {
      this.texeraGraph.editCommentInCommentBox(creatorID, creationTime, commentBoxID, newContent);
    });
  }

  public highlightOperators(multiSelect: boolean, ...ops: string[]): void {
    this.getJointGraphWrapper().setMultiSelectMode(multiSelect);
    this.getJointGraphWrapper().highlightOperators(...ops);
    this.getTexeraGraph().updateSharedModelAwareness(
      "highlighted",
      this.jointGraphWrapper.getCurrentHighlightedOperatorIDs()
    );
  }

  public unhighlightOperators(...ops: string[]): void {
    this.getJointGraphWrapper().unhighlightOperators(...ops);
    this.getTexeraGraph().updateSharedModelAwareness(
      "highlighted",
      this.jointGraphWrapper.getCurrentHighlightedOperatorIDs()
    );
  }

  public highlightLinks(multiSelect: boolean, ...links: string[]): void {
    this.getJointGraphWrapper().setMultiSelectMode(multiSelect);
    this.getJointGraphWrapper().highlightLinks(...links);
  }

  public unhighlightLinks(...links: string[]): void {
    this.getJointGraphWrapper().unhighlightLinks(...links);
  }

  public highlightCommentBoxes(multiSelect: boolean, ...commentBoxIDs: string[]): void {
    this.getJointGraphWrapper().setMultiSelectMode(multiSelect);
    this.getJointGraphWrapper().highlightCommentBoxes(...commentBoxIDs);
  }

  public highlightElements(multiSelect: boolean, ...elementIDs: string[]): void {
    this.getJointGraphWrapper().setMultiSelectMode(multiSelect);
    this.highlightOperators(multiSelect, ...elementIDs.filter(id => this.texeraGraph.hasOperator(id)));
    this.highlightLinks(multiSelect, ...elementIDs.filter(id => this.texeraGraph.hasLinkWithID(id)));
    this.highlightCommentBoxes(multiSelect, ...elementIDs.filter(id => this.texeraGraph.hasCommentBox(id)));
  }

  public highlightPorts(multiSelect: boolean, ...ports: LogicalPort[]): void {
    this.getJointGraphWrapper().setMultiSelectMode(multiSelect);
    this.getJointGraphWrapper().highlightPorts(...ports);
  }

  public unhighlightPorts(...ports: LogicalPort[]): void {
    this.getJointGraphWrapper().unhighlightPorts(...ports);
  }

  public disableOperators(ops: readonly string[]): void {
    this.texeraGraph.bundleActions(() => {
      ops.forEach(op => {
        this.getTexeraGraph().disableOperator(op);
      });
    });
  }

  public enableOperators(ops: readonly string[]): void {
    this.texeraGraph.bundleActions(() => {
      ops.forEach(op => {
        this.getTexeraGraph().enableOperator(op);
      });
    });
  }

  public markReuseResults(ops: readonly string[]): void {
    this.texeraGraph.bundleActions(() => {
      ops.forEach(op => {
        this.getTexeraGraph().markReuseResult(op);
      });
    });
  }

  public removeMarkReuseResults(ops: readonly string[]): void {
    this.texeraGraph.bundleActions(() => {
      ops.forEach(op => {
        this.getTexeraGraph().removeMarkReuseResult(op);
      });
    });
  }

  public setViewOperatorResults(ops: readonly string[]): void {
    this.texeraGraph.bundleActions(() => {
      ops.forEach(op => {
        this.getTexeraGraph().setViewOperatorResult(op);
      });
    });
  }

  public unsetViewOperatorResults(ops: readonly string[]): void {
    this.texeraGraph.bundleActions(() => {
      ops.forEach(op => {
        this.getTexeraGraph().unsetViewOperatorResult(op);
      });
    });
  }

  public setOperatorVersion(operatorId: string, newVersion: string): void {
    this.getTexeraGraph().changeOperatorVersion(operatorId, newVersion);
  }

  //////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
  //                             Below are workflow-level and metadata-related methods.                               //
  //////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

  /** Retain the document and its undo history while another workflow occupies the canvas. */
  public get editorDocument(): object {
    return this.texeraGraph.sharedModel;
  }

  public suspendWorkflow(): WorkflowEditorSession {
    const paper = this.jointGraphWrapper.getMainJointPaper();
    return {
      shared: this.texeraGraph.sharedModel,
      metadata: this.workflowMetadata,
      modifiable: this.checkWorkflowModificationEnabled(),
      viewport: paper ? { zoom: paper.scale().sx, offset: paper.translate() } : undefined,
    };
  }

  public getSessionWorkflow(session: WorkflowEditorSession): Workflow {
    return { ...session.metadata, content: this.getWorkflowContent(session.shared) };
  }

  /** Keep asynchronous parent propagation on the initiating edit's existing Yjs undo item. */
  public captureMacroUndo(): MacroUndoGroup | undefined {
    const item = this.texeraGraph.sharedModel.undoManager.undoStack.at(-1);
    if (!item) return;
    const group: MacroUndoGroup = item.meta.get("macroParents") ?? { undone: false, items: [] };
    item.meta.set("macroParents", group);
    return group;
  }

  public updateMacroUsage(
    operatorID: string,
    content: WorkflowContent,
    session?: WorkflowEditorSession,
    origin?: MacroUndoGroup
  ): void {
    const shared = session?.shared ?? this.texeraGraph.sharedModel;
    const updated = content.operators.find(o => o.operatorID === operatorID)!;
    this.bundleMacroActions(() => {
      if (content.macroDependencies) this.setMacroDependencies(content.macroDependencies, shared);
      if (content.formBinding) this.setFormBinding(content.formBinding, shared);
      for (const [id, link] of shared.operatorLinkMap) {
        if (!linkFitsMacroPorts(link, updated)) shared.operatorLinkMap.delete(id);
      }
      shared.operatorIDMap.set(operatorID, createYTypeFromObject(updated));
    }, shared);
    if (origin) {
      const manager = shared.undoManager,
        item = manager.undoStack.at(-1);
      if (item) {
        if (origin.undone) manager.undo();
        origin.items.push([manager, origin.undone ? manager.redoStack.at(-1)! : item]);
      }
    }
  }

  public openWorkflowDraft(workflow: Workflow, sharedEditing = false): Y.UndoManager {
    this.jointGraphWrapper.setReloadingWorkflow(true);
    this.jointGraphWrapper.unhighlightElements(this.jointGraphWrapper.getCurrentHighlights());
    const previous = this.texeraGraph.getAllOperators();
    this.texeraGraph.sharedModel = new SharedModel(
      sharedEditing ? workflow.wid : undefined,
      this.texeraGraph.sharedModel.user,
      this.config.env.productionSharedEditingServer
    );
    if (!sharedEditing) this.texeraGraph.sharedModel.wsProvider.disconnect();
    this.texeraGraph.newYDocLoadedSubject.next(undefined);
    previous.forEach(op => this.texeraGraph.operatorDeleteSubject.next({ deletedOperatorID: op.operatorID }));
    this.undoRedoService.setUndoManager(this.texeraGraph.sharedModel.undoManager);
    this.reloadWorkflow(workflow, false);
    return this.texeraGraph.sharedModel.undoManager;
  }

  public resumeWorkflow(session: WorkflowEditorSession): void {
    this.texeraGraph.sharedModel.destroy();
    const previous = this.texeraGraph.getAllOperators();
    this.jointGraphWrapper.setReloadingWorkflow(true);
    this.texeraGraph.setSyncTexeraGraph(false);
    try {
      this.jointGraphWrapper.unhighlightElements(this.jointGraphWrapper.getCurrentHighlights());
      this.jointGraph.clear();
      previous.forEach(op => this.texeraGraph.operatorDeleteSubject.next({ deletedOperatorID: op.operatorID }));
      this.texeraGraph.sharedModel = session.shared;
      this.texeraGraph.newYDocLoadedSubject.next(undefined);
      this.undoRedoService.setUndoManager(session.shared.undoManager);
      this.operatorMetadataService.registerMacros(this.getMacroDependencies());
      this.sharedModelChangeHandler.render();
      this.setWorkflowMetadata(session.metadata);
      if (session.modifiable) this.enableWorkflowModification();
      else this.disableWorkflowModification();
    } finally {
      this.texeraGraph.setSyncTexeraGraph(true);
      this.jointGraphWrapper.setReloadingWorkflow(false);
    }
    this.formBindingChangeSubject.next(this.getFormBinding());
    this.macroChanged$.next();
    if (session.viewport) {
      this.jointGraphWrapper.setZoomProperty(session.viewport.zoom);
      this.jointGraphWrapper.getMainJointPaper().translate(session.viewport.offset.tx, session.viewport.offset.ty);
    } else this.texeraGraph.triggerCenterEvent();
  }

  /**
   * Refreshes the internal shared model and joins a new shared-editing room.
   *
   * This method also updates the undo manager.
   * @param workflowId optional, but needed if you want to join shared editing.
   * @param user optional, but needed if you want to have user presence.
   */
  public setNewSharedModel(workflowId?: number, user?: User) {
    this.texeraGraph.loadNewYModel(workflowId, user, this.config.env.productionSharedEditingServer);
    this.undoRedoService.setUndoManager(this.texeraGraph.sharedModel.undoManager);
  }

  /**
   * Destroys shared-editing related structures and quits the shared editing session.
   */
  public destroySharedModel(): void {
    this.texeraGraph.destroyYModel();
  }

  /**
   * Whether this page already holds `workflowId` open: the shared document is in that workflow's
   * co-editing room, so the graph, the undo history and the room membership are the live ones.
   *
   * The operator canvas and the Form View are two views of one open workflow and hand the session
   * over between them rather than each building its own. The arriving view asks this before
   * loading: seeding a second document for the same workflow would leave the room and rejoin it,
   * which is what used to leave a ghost of yourself in the co-editor list.
   *
   * A workflow that was open and has since been left does not answer true here, and the reason is
   * worth stating because it is not local: `destroyYModel` destroys the document but keeps the
   * object, `wid` and all. What clears it is `clearWorkflow` going on to `reloadWorkflow(undefined)`,
   * which seeds a fresh model with no `wid`. Were that to stop happening, a canvas re-entered from
   * the dashboard would attach to a destroyed document instead of loading. Pinned by a test.
   */
  public hasWorkflowOpen(workflowId: number | undefined): boolean {
    return !!workflowId && this.texeraGraph.sharedModel.wid === workflowId;
  }

  /**
   * The workflow whose co-editing room the shared document is in, or undefined when it is in none:
   * a brand-new canvas, or a workflow created in this session, whose first autosave gave the
   * metadata an id while the document stayed in the private room it was seeded with.
   *
   * This, and not the metadata's id, is what both views key the hand-over on. The departing view
   * asks whether it is leaving this workflow; the arriving view asks whether this workflow is
   * already open. Keyed on different ids, the two answered differently for a workflow created in
   * this session -- the canvas kept the session, the Form View declined it and reloaded -- so both
   * ask about the room, and such a workflow is simply rebuilt on its first switch, as it is today.
   */
  public getOpenWorkflowId(): number | undefined {
    return this.texeraGraph.sharedModel.wid || undefined;
  }

  /**
   * Announce the metadata already in hand, unchanged, for a view that arrived on a workflow that
   * was already open.
   *
   * `workflowMetaDataChanged()` is a plain Subject, so it carries no current value: a subscriber
   * that arrives after the metadata was set hears nothing until the next change. Everything a
   * view puts on screen about the workflow -- its name and id in the menu, the computing unit it
   * last ran on, whether this user may write to it -- is learnt only from that stream, and a view
   * handed an open workflow never sets the metadata, because it is already right. Without this
   * they would each sit at their initial value until the next edit happened to save.
   *
   * `setWorkflowMetadata` cannot do the job: it returns early for the value it already holds.
   */
  public republishWorkflowMetadata(): void {
    this.workflowMetadataChangeSubject.next(this.workflowMetadata);
  }

  /**
   * Reload the given workflow, update workflowMetadata and workflowContent.
   * This method is based on the assumption that this is on a new SharedModel.
   *
   * <b>Warning: this resets the workflow but not the SharedModel, so make sure to quit the shared-editing session
   * (<code>{@link destroySharedModel}</code>) before using this method.</b>
   */
  public reloadWorkflow(
    workflow: Readonly<Workflow> | undefined,
    asyncRendering = this.config.env.asyncRenderingEnabled,
    restoreViewport = true
  ): void {
    if (workflow) assertWorkflowIDs(workflow.content);
    this.jointGraphWrapper.setReloadingWorkflow(true);
    this.jointGraphWrapper.jointGraphContext.withContext({ async: asyncRendering }, () => {
      this.setWorkflowMetadata(workflow);
      // remove the existing operators on the paper currently

      this.deleteOperatorsAndLinks(
        this.getTexeraGraph()
          .getAllOperators()
          .map(op => op.operatorID)
      );

      this.getTexeraGraph()
        .getAllCommentBoxes()
        .forEach(commentBox => this.deleteCommentBox(commentBox.commentBoxID));

      this.jointGraphWrapper.jointGraph.clear();

      if (workflow === undefined) {
        // A blank workflow starts on a fresh document, which carries no settings and no Form View
        // definition; a copy the previously open workflow left waiting goes with the old document
        // (see observeContentMeta), so neither can leak into this workflow's next save.
        this.setNewSharedModel();
        return;
      }

      const workflowContent: WorkflowContent = workflow.content;
      this.hydrateSettings(workflowContent.settings);
      this.hydrateFormBinding(workflowContent.formBinding);
      this.seedContentMeta("macroInterface", workflowContent.macroInterface);
      this.seedContentMeta("macroDependencies", workflowContent.macroDependencies);

      let operatorsAndPositions: { op: OperatorPredicate; pos: Point }[] = [];
      workflowContent.operators.forEach(op => {
        const opPosition = workflowContent.operatorPositions[op.operatorID];
        if (!opPosition) {
          throw new Error(`position error: ${op.operatorID}`);
        }
        operatorsAndPositions.push({ op: op, pos: opPosition });
      });

      const links: OperatorLink[] = workflowContent.links;

      const commentBoxes = workflowContent.commentBoxes;

      operatorsAndPositions = this.updateOperatorVersions(operatorsAndPositions);

      this.addOperatorsAndLinks(operatorsAndPositions, links, commentBoxes);

      // restore the view point
      if (restoreViewport) {
        this.getJointGraphWrapper().restoreDefaultZoomAndOffset();
      }
    });
    this.jointGraphWrapper.setReloadingWorkflow(false);

    // After reloading a workflow, need to clear undo/redo stacks because some of the actions involved in reloading
    // may remain in the undo manager.

    this.undoRedoService.clearUndoStack();
    this.undoRedoService.clearRedoStack();
  }

  public workflowChanged(): Observable<unknown> {
    return merge(
      this.getTexeraGraph().getOperatorAddStream(),
      this.getTexeraGraph().getOperatorDeleteStream(),
      this.getTexeraGraph().getLinkAddStream(),
      this.getTexeraGraph().getLinkDeleteStream(),
      this.getTexeraGraph().getPortAddedOrDeletedStream(),
      this.getTexeraGraph().getOperatorPropertyChangeStream(),
      this.getJointGraphWrapper().getElementPositionChangeEvent(),
      this.getTexeraGraph().getDisabledOperatorsChangedStream(),
      this.getTexeraGraph().getCommentBoxAddStream(),
      this.getTexeraGraph().getCommentBoxDeleteStream(),
      this.getTexeraGraph().getCommentBoxAddCommentStream(),
      this.getTexeraGraph().getCommentBoxDeleteCommentStream(),
      this.getTexeraGraph().getCommentBoxEditCommentStream(),
      this.getTexeraGraph().getViewResultOperatorsChangedStream(),
      this.getTexeraGraph().getReuseCacheOperatorsChangedStream(),
      this.getTexeraGraph().getOperatorDisplayNameChangedStream(),
      this.getTexeraGraph().getOperatorVersionChangedStream(),
      this.getTexeraGraph().getPortDisplayNameChangedSubject(),
      this.getTexeraGraph().getPortPropertyChangedStream(),
      this.formBindingChanged$,
      this.macroChanged$,
      this.workflowResetSubject.asObservable()
    );
  }

  public workflowMetaDataChanged(): Observable<WorkflowMetadata> {
    return this.workflowMetadataChangeSubject.asObservable();
  }

  /**
   * This is not included in shared editing.
   * @param workflowMetaData
   */
  public setWorkflowMetadata(workflowMetaData: WorkflowMetadata | undefined): void {
    if (this.workflowMetadata === workflowMetaData) {
      return;
    }

    const newMetadata = workflowMetaData === undefined ? DEFAULT_WORKFLOW : workflowMetaData;
    this.workflowMetadata = newMetadata;
    this.workflowMetadataChangeSubject.next(newMetadata);
  }

  public setWorkflowSettings(workflowSettings: WorkflowSettings | undefined): void {
    const newSettings = workflowSettings === undefined ? this.getDefaultSettings() : workflowSettings;
    // Skip a redundant write: setting the same value would still cut a Yjs update and observer
    // churn for every collaborator.
    if (isEqual(this.getWorkflowSettings(), newSettings)) {
      return;
    }
    this.writeContentMeta("settings", newSettings, () => this.workflowSettingsChangeSubject.next(newSettings));
  }

  public getWorkflowSettings(): WorkflowSettings {
    return (this.readContentMeta("settings") as WorkflowSettings) ?? this.getDefaultSettings();
  }

  /**
   * Seed workflowSettings into the shared model while opening a workflow (see seedContentMeta).
   * Called under the reloading flag, so the seed is not announced as an edit.
   */
  public hydrateSettings(workflowSettings: WorkflowSettings | undefined): void {
    this.seedContentMeta("settings", workflowSettings);
  }

  /**
   * Load a definition into the shared model while opening a workflow (see seedContentMeta).
   * Called under the reloading flag, so the shared-map observer skips this seed and opening a
   * workflow is not announced as an edit.
   */
  public hydrateFormBinding(formBinding: FormBindingConfig | undefined): void {
    this.seedContentMeta("formBinding", formBinding);
  }

  /**
   * Put the database's copy of a content-meta value into the shared model as a workflow opens,
   * without taking a co-editor's newer one away.
   *
   * The document is created and connected just before this runs, so the provider has usually not
   * synced yet. Writing straight away is a concurrent whole-value write, and Yjs resolves those
   * by client id rather than by recency: the copy the database handed us could win over an edit a
   * co-editor has not saved yet -- the lost update this all exists to prevent. So wait for the
   * first sync, then write only when the key is still absent; a value that came from the room is
   * authoritative, whether it is a co-editor's edit or our own from another tab.
   *
   * Meanwhile the value is not lost: reads fall back to the copy held here, so the page shows it
   * and an autosave that fires before the sync carries it rather than an empty one. The wait is
   * not bounded: a copy published before the sync would be the concurrent write above, on a room
   * that is slow to answer as much as on one that never does. For as long as the room stays out
   * of reach the copy is read from here and every save carries it, and it goes into the document
   * when the sync eventually comes -- or never, which loses nothing, since nobody else was in that
   * document either.
   *
   * A local edit of the key while the seed waits replaces it (see writeContentMeta): the edit is
   * what goes in then, and the copy -- or the clearing, for a workflow opened without a value --
   * must neither write over it nor undo it.
   *
   * The room's precedence is for the first seed of a key on a document, the one a workflow is
   * opened with: it yields to what the room put there by then, a co-editor's value or the mark
   * that the key was cleared (`null`, written by whoever opened or reloaded a workflow that
   * carries none). The mark is what lets a joining client see the clearing at all -- a deletion
   * would leave nothing in the room's state to learn from, and a client whose database copy has
   * not caught up with the clearing would put the value back. Anything else the document holds,
   * a value this client wrote before the reload included, the seed replaces. A later reload into
   * the same document -- a version shown, or returned from; an agent's rewrite -- is the intent,
   * and its seed replaces whatever the document holds, a co-editor's value included; `undefined`
   * then marks the key cleared, so a version that carries no settings or no form definition does
   * not keep the open workflow's.
   *
   * An edit made before the first sync (`edit`) is held the same way: written straight into the
   * document it would be one more concurrent whole-value write, settled by client id, that could
   * lose to a value the room holds or take it over unseen. Held, it is read from and announced at
   * once (see writeContentMeta), and goes in after the sync as a write that follows the room's
   * state and replaces it -- which is what an edit means -- so it yields to nothing.
   */
  private seedContentMeta(
    key: ContentMetaKey,
    value: ContentMetaValue | undefined,
    edit = false,
    shared = this.texeraGraph.sharedModel
  ): void {
    const state = this.stateFor(shared);
    // This seed replaces any the key was still waiting on (and stops its listening); it has an
    // identity of its own, since a cleared key (undefined) has no value to be told apart by.
    this.cancelContentMetaSeed(key, state);
    const seed: ContentMetaSeed = {};
    state.contentMetaSeeds.set(key, seed);
    if (value !== undefined) {
      state.pendingContentMeta.set(key, { value, edit });
    }
    // Runs at once or when the sync comes, and then for this seed only: a later seed of the key, a
    // local edit of it and the loading of another document all detach the listening before they
    // would make this seed stale (see cancelContentMetaSeed, observeContentMeta).
    const land = () => {
      this.cancelContentMetaSeed(key, state);
      const first = !state.seededContentMetaKeys.has(key);
      state.seededContentMetaKeys.add(key);
      // Over the first seed the room's word wins, a value or the cleared mark, whether a
      // co-editor's or this client's from another tab; a later reload, or an edit, replaces it.
      if (first && !edit && state.roomOwnedContentMeta.has(key)) {
        return;
      }
      const stored = value ?? null;
      // Opening a workflow is not an edit, so the seed is not announced (see observeContentMeta).
      state.seedingContentMetaKeys.add(key);
      try {
        if (!isEqual(shared.contentMetaMap.get(key), stored)) {
          shared.yDoc.transact(() => shared.contentMetaMap.set(key, stored), "content-meta-seed");
        }
      } finally {
        state.seedingContentMetaKeys.delete(key);
      }
    };
    if (!shared.wsProvider.shouldConnect || shared.wsProvider.synced) {
      land();
      return;
    }
    // Listening is undone by land itself (through cancelContentMetaSeed) and by whatever supersedes
    // or cancels the seed, so a document that never syncs does not collect a listener per reload.
    const onSync = () => land();
    seed.detach = () => shared.wsProvider.off("sync", onSync);
    shared.wsProvider.on("sync", onSync);
  }

  /** Forget the seed a key is waiting on, stop its listening, and drop the copy it holds; the
   *  document's value stands. */
  private cancelContentMetaSeed(key: ContentMetaKey, state = this.contentMetaState): void {
    state.contentMetaSeeds.get(key)?.detach?.();
    state.contentMetaSeeds.delete(key);
    state.pendingContentMeta.delete(key);
  }

  /** An edit still waiting for the first sync, which is going to replace whatever the document
   *  holds; else the shared document's value for a key -- none, if the document marks it cleared
   *  -- or, for a key the document says nothing about yet, the database copy still waiting to go in. */
  private readContentMeta(key: ContentMetaKey, shared = this.texeraGraph.sharedModel): ContentMetaValue | undefined {
    const pending = this.stateFor(shared).pendingContentMeta.get(key);
    if (pending?.edit) {
      return pending.value;
    }
    const held = shared.contentMetaMap.get(key);
    if (held !== undefined) {
      return held ?? undefined;
    }
    return pending?.value;
  }

  /**
   * An edit of a content-meta value: into the document, where the map's observer announces it --
   * unless the document has not had its first sync yet, when the edit is held and announced here
   * instead, and goes in after the sync (see seedContentMeta).
   */
  private writeContentMeta(
    key: ContentMetaKey,
    value: ContentMetaValue,
    announce: () => void,
    shared = this.texeraGraph.sharedModel
  ): void {
    if (shared.wsProvider.shouldConnect && !shared.wsProvider.synced) {
      this.seedContentMeta(key, value, true, shared);
      if (shared === this.texeraGraph.sharedModel) announce();
      return;
    }
    shared.contentMetaMap.set(key, value);
  }

  /**
   * Replace the definition as an edit. The shared map's observer republishes it on
   * `formBindingChanged$`, which feeds workflowChanged() and so reaches the existing autosave.
   */
  public setFormBinding(formBinding: FormBindingConfig, shared = this.texeraGraph.sharedModel): void {
    // Skip a redundant write (as setWorkflowSettings does): an unchanged value would still cut a
    // Yjs update and re-fire the observer for every collaborator.
    if (isEqual(this.getFormBinding(shared), formBinding)) {
      return;
    }
    this.writeContentMeta("formBinding", formBinding, () => this.formBindingChangeSubject.next(formBinding), shared);
  }

  public getFormBinding(shared = this.texeraGraph.sharedModel): FormBindingConfig {
    return (this.readContentMeta("formBinding", shared) as FormBindingConfig) ?? getDefaultFormBinding();
  }

  public getWorkflowMetadata(): WorkflowMetadata {
    return this.workflowMetadata;
  }

  public getMacroDependencies(): MacroDefinition[] {
    const source = this.readContentMeta("macroDependencies") as MacroDefinition[] | undefined;
    if (source === undefined) return [];
    if (this.macroDefinitionsCache?.source !== source) {
      this.macroDefinitionsCache = { source, definitions: mergeMacroDefinitions(source) };
    }
    return this.macroDefinitionsCache.definitions;
  }

  public getMacroExpansion(): MacroExpansion | undefined {
    try {
      const current = this.getWorkflowContent();
      if (!current.macroInterface && !current.operators.some(isMacro)) return;
      const content = this.runtimeMacroContent ? this.runtimeMacroContent(current) : current;
      return content && this.macroExpansion.get(content, this.editorDocument);
    } catch {
      return undefined; // Compilation reports malformed edits; runtime streams stay alive.
    }
  }

  public setMacroDependencies(definitions: MacroDefinition[], shared = this.texeraGraph.sharedModel): void {
    definitions = mergeMacroDefinitions(definitions);
    assertWorkflowIDs({ macroDependencies: definitions });
    if (shared === this.texeraGraph.sharedModel) this.operatorMetadataService.registerMacros(definitions);
    if (isEqual(this.readContentMeta("macroDependencies", shared), definitions)) return;
    this.writeContentMeta("macroDependencies", definitions, () => this.macroChanged$.next(), shared);
  }

  /** Pending metadata has not entered Yjs yet; attach it to the same undo item as the collapse. */
  public bundleMacroActions(action: () => void, shared = this.texeraGraph.sharedModel): void {
    const keys: ContentMetaKey[] = ["formBinding", "macroDependencies", "macroInterface"];
    const pending = shared.wsProvider.shouldConnect && !shared.wsProvider.synced;
    const before = keys.map(key => [key, cloneDeep(this.readContentMeta(key, shared))]);
    shared.undoManager.stopCapturing();
    shared.transact(() => {
      action();
      // An interface-only edit still needs an Undo item while its authoritative write waits for sync.
      if (pending)
        keys.forEach((key, i) => {
          const value = this.readContentMeta(key, shared);
          if (!isEqual(before[i][1], value)) shared.contentMetaMap.set(key, cloneDeep(value) ?? null);
        });
    });
    if (pending)
      shared.undoManager.undoStack.at(-1)?.meta.set("macroContent", {
        before,
        after: keys.map(key => [key, cloneDeep(this.readContentMeta(key, shared))]),
      });
    shared.undoManager.stopCapturing();
  }

  public getMacroInterface(): MacroInterface | undefined {
    return readMacroInterface({
      operators: this.texeraGraph.getAllOperators(),
      links: this.texeraGraph.getAllLinks(),
      macroInterface: this.readContentMeta("macroInterface") as { id: string } | undefined,
    });
  }

  public setMacroInterface(boundary: { id: string }): void {
    if (!this.checkWorkflowModificationEnabled()) return;
    this.writeContentMeta("macroInterface", { id: boundary.id }, () => this.macroChanged$.next());
  }

  public getWorkflowContent(shared = this.texeraGraph.sharedModel): WorkflowContent {
    const read = (key: ContentMetaKey) => this.readContentMeta(key, shared);
    const formBinding = read("formBinding") as FormBindingConfig | undefined;
    const dependencies = read("macroDependencies") as MacroDefinition[] | undefined;
    return {
      operators: [...shared.operatorIDMap.values()].map(op => op.toJSON()),
      links: [...shared.operatorLinkMap.values()],
      operatorPositions: Object.fromEntries(shared.elementPositionMap.entries()),
      commentBoxes: [...shared.commentBoxMap.values()].map(box => box.toJSON()),
      settings: (read("settings") as WorkflowSettings) ?? this.getDefaultSettings(),
      ...(read("macroInterface") ? { macroInterface: read("macroInterface") as { id: string } } : {}),
      ...(dependencies?.length ? { macroDependencies: mergeMacroDefinitions(dependencies) } : {}),
      ...(formBinding ? { formBinding } : {}),
    };
  }

  public getWorkflow(): Workflow {
    return { ...this.workflowMetadata, content: this.getWorkflowContent() };
  }

  /**
   * Used for previewing a version. Will clean-up shared editing session before doing so.
   * @param workflow
   */
  public setTempWorkflow(workflow: Workflow): void {
    if (this.texeraGraph.sharedModel.wsProvider.shouldConnect) {
      this.texeraGraph.sharedModel.wsProvider.disconnect();
    }
    this.tempWorkflow = workflow;
  }

  /**
   * Used for ending version preview. Will re-connect to shared editing session after doing so.
   */
  public resetTempWorkflow(): void {
    this.tempWorkflow = undefined;
    this.texeraGraph.sharedModel.wsProvider.connect();
  }

  public getTempWorkflow(): Workflow | undefined {
    return this.tempWorkflow;
  }

  /**
   * This is not included in shared editing.
   * @param name
   */
  public setWorkflowName(name: string): void {
    const newName = name.trim().length > 0 ? name : DEFAULT_WORKFLOW_NAME;
    this.setWorkflowMetadata({ ...this.workflowMetadata, name: newName });
  }

  public setWorkflowDataTransferBatchSize(size: number): void {
    if (size > 0 && size != null) {
      this.setWorkflowSettings({ ...this.getWorkflowSettings(), dataTransferBatchSize: size });
    }
  }

  public updateExecutionMode(mode: ExecutionMode): void {
    this.setWorkflowSettings({ ...this.getWorkflowSettings(), executionMode: mode });
  }

  public clearWorkflow(): void {
    this.destroySharedModel();
    this.setWorkflowMetadata(undefined);
    // The settings go back to the defaults with the fresh document the blank reload creates, like
    // the form definition: written here they would go into the document just destroyed and be
    // announced as an edit.
    this.reloadWorkflow(undefined);
    this.setHighlightingEnabled(false);
  }

  public setWorkflowIsPublished(newPublishState: number): void {
    this.setWorkflowMetadata({ ...this.workflowMetadata, isPublished: newPublishState });
  }

  /**
   * Need to quit shared-editing room at first.
   */
  public resetAsNewWorkflow() {
    this.destroySharedModel();
    this.reloadWorkflow(undefined);
    this.workflowResetSubject.next();
  }

  //////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
  //                                          Below are private methods.                                              //
  //////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * Subscribes to element position changes from joint graph and updates them in TexeraGraph.
   *
   * Also subscribes to element position change event stream,
   *  checks if the element (operator) is moved by user and
   *  if the moved element is currently highlighted,
   *  if it is, moves other highlighted elements (operators) along with it,
   *    links will automatically move with operators.
   *
   *  The subscriptions need and only need to be initiated once,
   *    unlike observers in <code>{@link SharedModelChangeHandler}</code>.
   * @private
   */
  private handleJointElementDrag(): void {
    this.jointGraphWrapper
      .getElementPositionChangeEvent()
      .pipe(
        filter(() => this.jointGraphWrapper.getListenPositionChange()),
        filter(() => this.undoRedoService.listenJointCommand),
        filter(() => this.texeraGraph.getSyncTexeraGraph()),
        filter(movedElement =>
          this.jointGraphWrapper
            .getCurrentHighlightedOperatorIDs()
            .concat(this.jointGraphWrapper.getCurrentHighlightedCommentBoxIDs())
            .includes(movedElement.elementID)
        )
      )
      .subscribe(movedElement => {
        this.texeraGraph.bundleActions(() => {
          if (
            this.texeraGraph.sharedModel.elementPositionMap.get(movedElement.elementID) !== movedElement.newPosition
          ) {
            // For syncing ops/comment boxes in shared editing
            this.texeraGraph.sharedModel.elementPositionMap.set(movedElement.elementID, movedElement.newPosition);
            // For moving all highlighted operators
            const selectedElements = this.jointGraphWrapper
              .getCurrentHighlightedOperatorIDs()
              .concat(this.jointGraphWrapper.getCurrentHighlightedCommentBoxIDs());
            const offsetX = movedElement.newPosition.x - movedElement.oldPosition.x;
            const offsetY = movedElement.newPosition.y - movedElement.oldPosition.y;
            this.jointGraphWrapper.setListenPositionChange(false);
            this.undoRedoService.setListenJointCommand(false);
            // Persistence and shared-editing syncing for comment boxes have different interfaces.
            // Setting positions inside commentBoxes here only for persistence.
            // Syncing uses elementPositionMap.
            selectedElements
              .filter(elementID => elementID.includes("commentBox"))
              .forEach(elementID => {
                this.texeraGraph.sharedModel.commentBoxMap
                  .get(elementID)
                  ?.set("commentBoxPosition", this.jointGraphWrapper.getElementPosition(elementID));
              });
            // Move other highlighted operators.
            selectedElements
              .filter(elementID => elementID !== movedElement.elementID)
              .forEach(elementID => {
                this.jointGraphWrapper.setElementPosition(elementID, offsetX, offsetY);
                this.texeraGraph.sharedModel.elementPositionMap.set(
                  elementID,
                  this.jointGraphWrapper.getElementPosition(elementID)
                );
              });
            this.jointGraphWrapper.setListenPositionChange(true);
            this.undoRedoService.setListenJointCommand(true);
          }
        });
      });
  }

  private updateOperatorVersions(operatorsAndPositions: { op: OperatorPredicate; pos: Point }[]) {
    const updatedOperators: { op: OperatorPredicate; pos: Point }[] = [];
    for (const operatorsAndPosition of operatorsAndPositions) {
      updatedOperators.push({
        op: this.workflowUtilService.updateOperatorVersion(operatorsAndPosition.op),
        pos: operatorsAndPosition.pos,
      });
    }
    return updatedOperators;
  }

  public setHighlightingEnabled(enabled: boolean): void {
    this.highlightingEnabled = enabled;
  }

  public getHighlightingEnabled() {
    return this.highlightingEnabled;
  }
}
