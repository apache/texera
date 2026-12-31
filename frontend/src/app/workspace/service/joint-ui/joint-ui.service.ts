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
  CONTROL_VARIABLE_COLOR,
  CONTROL_VARIABLE_PORT_GROUP,
  CONTROL_VARIABLE_PORT_ID,
  isControlVariableLink,
} from "../workflow-graph/model/control-variable-port";
import { Injectable } from "@angular/core";
import { OperatorMetadataService } from "../operator-metadata/operator-metadata.service";
import { OperatorSchema } from "../../types/operator-schema.interface";
import { CommentBox, OperatorLink, OperatorPredicate, Point } from "../../types/workflow-common.interface";
import { OperatorState, OperatorStatistics } from "../../types/execute-workflow.interface";
import * as joint from "jointjs";
import { fromEventPattern, Observable } from "rxjs";
import { Coeditor } from "../../../common/type/user";
import { OperatorResultCacheStatus } from "../../types/workflow-websocket.interface";
import { HEATMAP_NO_DATA_COLOR, scoreToColor } from "../heatmap/heatmap-color";

/** Height of the heat-map strip along the bottom of an operator body. */
const HEATMAP_STRIP_HEIGHT = 8;
/** `rect.body`'s own stroke width and corner radius, which the strip has to sit inside. */
const OPERATOR_BODY_STROKE_WIDTH = 2;
const OPERATOR_BODY_CORNER_RADIUS = 5;

/**
 * Defines the SVG path for the delete button
 */
const deleteButtonPath =
  "M14.59 8L12 10.59 9.41 8 8 9.41 10.59 12 8 14.59 9.41 16 12 13.41" +
  " 14.59 16 16 14.59 13.41 12 16 9.41 14.59 8zM12 2C6.47 2 2 6.47 2" +
  " 12s4.47 10 10 10 10-4.47 10-10S17.53 2 12 2zm0 18c-4.41 0-8-3.59-8-8s3.59-8 8-8 8 3.59 8 8-3.59 8-8 8z";

/**
 * Defines the HTML SVG element for the delete button and customizes the look
 */
const deleteButtonSVG = `
  <svg class="delete-button" height="24" width="24">
    <path d="M0 0h24v24H0z" fill="none" pointer-events="visible" />
    <path d="${deleteButtonPath}"/>
    <title>delete operator</title>
  </svg>`;

const addPortButtonPath = `
<path d="M215.037,36.846c-49.129-49.128-129.063-49.128-178.191,0c-49.127,49.127-49.127,129.063,0,178.19
c24.564,24.564,56.83,36.846,89.096,36.846s64.531-12.282,89.096-36.846C264.164,165.909,264.164,85.973,215.037,36.846z
 M49.574,202.309c-42.109-42.109-42.109-110.626,0-152.735c21.055-21.054,48.711-31.582,76.367-31.582s55.313,10.527,76.367,31.582
c42.109,42.109,42.109,110.626,0,152.735C160.199,244.417,91.683,244.417,49.574,202.309z"/>
<path d="M194.823,116.941h-59.882V57.059c0-4.971-4.029-9-9-9s-9,4.029-9,9v59.882H57.059c-4.971,0-9,4.029-9,9s4.029,9,9,9h59.882
v59.882c0,4.971,4.029,9,9,9s9-4.029,9-9v-59.882h59.882c4.971,0,9-4.029,9-9S199.794,116.941,194.823,116.941z"/>
`;

const removePortButtonPath = `
<path d="M215.037,36.846c-49.129-49.128-129.063-49.128-178.191,0c-49.127,49.127-49.127,129.063,0,178.19
c24.564,24.564,56.83,36.846,89.096,36.846s64.531-12.282,89.096-36.846C264.164,165.909,264.164,85.973,215.037,36.846z
 M49.574,202.309c-42.109-42.109-42.109-110.626,0-152.735c21.055-21.054,48.711-31.582,76.367-31.582s55.313,10.527,76.367,31.582
c42.109,42.109,42.109,110.626,0,152.735C160.199,244.417,91.683,244.417,49.574,202.309z"/>
<path d="M194.823,116.941H57.059c-4.971,0-9,4.029-9,9s4.029,9,9,9h137.764c4.971,0,9-4.029,9-9S199.794,116.941,194.823,116.941z"
/>`;
const addInputPortButtonSVG = `
  <svg class="add-input-port-button">
    <g transform="scale(0.075)">
      ${addPortButtonPath}
      <rect x="0" y="0" width="252" height="252" fill="transparent" pointer-events="all"/>
    </g>
    <title>add port</title>
  </svg>
`;

const removeInputPortButtonSVG = `
  <svg class="remove-input-port-button">
    <g transform="scale(0.075)">
      ${removePortButtonPath}
      <rect x="0" y="0" width="252" height="252" fill="transparent" pointer-events="all"/>
    </g>
    <title>remove port</title>
  </svg>
`;

const addOutputPortButtonSVG = `
  <svg class="add-output-port-button">
    <g transform="scale(0.075)">
      ${addPortButtonPath}
      <rect x="0" y="0" width="252" height="252" fill="transparent" pointer-events="all"/>
    </g>
    <title>add port</title>
  </svg>
`;

const removeOutputPortButtonSVG = `
  <svg class="remove-output-port-button">
    <g transform="scale(0.075)">
      ${removePortButtonPath}
      <rect x="0" y="0" width="252" height="252" fill="transparent" pointer-events="all"/>
    </g>
    <title>remove port</title>
  </svg>
`;

/**
 * Defines the SVG for the chat button (message icon)
 * This button allows users to send feedback to agents about this operator
 */
const chatButtonSVG = `
  <svg class="chat-button" height="20" width="20" viewBox="0 0 24 24">
    <rect x="0" y="0" width="24" height="24" fill="transparent" pointer-events="visible" />
    <path d="M20 2H4c-1.1 0-2 .9-2 2v18l4-4h14c1.1 0 2-.9 2-2V4c0-1.1-.9-2-2-2zm0 14H6l-2 2V4h16v12z"/>
    <title>Chat with agent about this operator</title>
  </svg>
`;

/**
 * Defines the handle (the square at the end) of the source operator for a link
 */
const sourceOperatorHandle = "M 0 0 L 0 8 L 8 8 L 8 0 z";

/**
 * Defines the handle (the arrow at the end) of the target operator for a link
 */
const targetOperatorHandle = "M 12 0 L 0 6 L 12 12 z";

const operatorReuseCacheTextClass = "texera-operator-result-reuse-text";
const operatorReuseCacheIconClass = "texera-operator-result-reuse-icon";
const operatorViewResultIconClass = "texera-operator-view-result-icon";
export const operatorStateClass = "texera-operator-state";
export const operatorCoeditorEditingClass = "texera-operator-coeditor-editing";
export const operatorCoeditorChangedPropertyClass = "texera-operator-coeditor-changed-property";
export const operatorAgentActionProgressClass = "texera-operator-agent-action-progress";

const operatorIconClass = "texera-operator-icon";
export const operatorNameClass = "texera-operator-name";
const operatorFriendlyNameClass = "texera-operator-friendly-name";
export const operatorPortMetricsClass = "texera-operator-port-metrics";
export const heatmapStripClass = "texera-heatmap-strip";
const operatorWorkerCountClass = "operator-worker-count";

export const linkPathStrokeColor = "#919191";

/**
 * Extends a basic Joint operator element and adds our own HTML markup.
 * Our own HTML markup includes the SVG element for the delete button,
 *   which will show a red delete button on the top right corner
 */
class TexeraCustomJointElement extends joint.shapes.devs.Model {
  static getMarkup(dynamicInputPorts: boolean, dynamicOutputPorts: boolean): string {
    return `
    <g class="element-node">
      <rect class="body"></rect>
      <path class="${heatmapStripClass}"></path>
      <image class="${operatorIconClass}"></image>
      <text class="${operatorFriendlyNameClass}"></text>
      <text class="${operatorNameClass}"></text>
      <text class="${operatorPortMetricsClass}"></text>
      <text class="${operatorWorkerCountClass}"></text>
      <text class="${operatorStateClass}"></text>
      <text class="${operatorReuseCacheTextClass}"></text>
      <text class="${operatorCoeditorEditingClass}"></text>
      <text class="${operatorCoeditorChangedPropertyClass}"></text>
      <text class="${operatorAgentActionProgressClass}"></text>
      <image class="${operatorViewResultIconClass}"></image>
      <image class="${operatorReuseCacheIconClass}"></image>
      <text class="${operatorCoeditorEditingClass}"></text>
      <text class="${operatorCoeditorChangedPropertyClass}"></text>
      <image class="${operatorViewResultIconClass}"></image>
      <rect class="boundary"></rect>
      <path class="left-boundary"></path>
      <path class="right-boundary"></path>
      ${deleteButtonSVG}
      ${chatButtonSVG}
      ${dynamicInputPorts ? addInputPortButtonSVG : ""}
      ${dynamicInputPorts ? removeInputPortButtonSVG : ""}
      ${dynamicOutputPorts ? addOutputPortButtonSVG : ""}
      ${dynamicOutputPorts ? removeOutputPortButtonSVG : ""}
    </g>
    `;
  }
}

class TexeraCustomCommentElement extends joint.shapes.devs.Model {
  markup = `<g class = "element-node">
  <line class = "anchor-connector"></line>
  <rect class = "body"></rect>
  ${deleteButtonSVG}
  <image></image>
  </g>`;
}
/**
 * JointUIService controls the shape of an operator and a link
 *  when they are displayed by JointJS.
 *
 * This service alters the basic JointJS element by:
 *  - setting the ID of the JointJS element to be the same as Texera's OperatorID
 *  - changing the look of the operator box (size, colors, lines, etc..)
 *  - adding input and output ports to the box based on the operator metadata
 *  - changing the SVG element and CSS styles of operators, links, ports, etc..
 *  - adding a new delete button and the callback function of the delete button,
 *      (original JointJS element doesn't have a built-in delete button)
 *
 * @author Henry Chen
 * @author Zuozhi Wang
 */
@Injectable({
  providedIn: "root",
})
export class JointUIService {
  public static readonly DEFAULT_OPERATOR_WIDTH = 60;
  public static readonly DEFAULT_OPERATOR_HEIGHT = 60;
  public static readonly DEFAULT_COMMENT_WIDTH = 32;
  public static readonly DEFAULT_COMMENT_HEIGHT = 32;
  /** How far above the operator its delete and chat buttons are drawn. */
  public static readonly OPERATOR_BUTTON_Y = -20;
  public static readonly MAX_OPERATOR_NAME_PIXELS = 200;
  private static readonly OPERATOR_NAME_FONT = "14px sans-serif";
  private static measureCtx: CanvasRenderingContext2D | null = null;

  private static getMeasureContext(): CanvasRenderingContext2D | null {
    if (JointUIService.measureCtx) return JointUIService.measureCtx;
    const ctx = document.createElement("canvas").getContext("2d");
    if (!ctx) return null;
    ctx.font = JointUIService.OPERATOR_NAME_FONT;
    JointUIService.measureCtx = ctx;
    return ctx;
  }

  public static measureOperatorNameWidth(text: string): number {
    const ctx = JointUIService.getMeasureContext();
    if (ctx) return ctx.measureText(text).width;
    // Fallback for jsdom-without-canvas: approximate at ~14px sans-serif.
    return text.length * 7;
  }

  // Split a string into grapheme clusters so truncation does not break
  // surrogate pairs (emoji) or ZWJ sequences (e.g. family emoji, flags).
  // Falls back to code-point iteration if Intl.Segmenter is unavailable.
  private static splitGraphemes(name: string): string[] {
    if (typeof Intl.Segmenter === "function") {
      return Array.from(new Intl.Segmenter().segment(name), s => s.segment);
    }
    return Array.from(name);
  }

  public static truncateOperatorDisplayName(
    name: string,
    measure: (text: string) => number = JointUIService.measureOperatorNameWidth
  ): string {
    if (!name) return name;
    const budget = JointUIService.MAX_OPERATOR_NAME_PIXELS;
    if (measure(name) <= budget) return name;
    const ellipsis = "…";
    const prefixBudget = budget - measure(ellipsis);
    const graphemes = JointUIService.splitGraphemes(name);
    // Binary-search the longest grapheme prefix that fits inside prefixBudget.
    let lo = 0;
    let hi = graphemes.length;
    while (lo < hi) {
      const mid = (lo + hi + 1) >>> 1;
      if (measure(graphemes.slice(0, mid).join("")) <= prefixBudget) lo = mid;
      else hi = mid - 1;
    }
    return graphemes.slice(0, lo).join("") + ellipsis;
  }

  private operatorSchemas: ReadonlyArray<OperatorSchema> = [];

  constructor(private operatorMetadataService: OperatorMetadataService) {
    // initialize the operator information
    // subscribe to operator metadata observable
    this.operatorMetadataService.getOperatorMetadata().subscribe(value => (this.operatorSchemas = value.operators));
  }

  /**
   * Gets the JointJS UI Element object based on the operator predicate.
   * A JointJS Element could be added to the JointJS graph to let JointJS display the operator accordingly.
   *
   * The function checks if the operatorType exists in the metadata,
   *  if it doesn't, the program will throw an error.
   *
   * The function returns an element that has our custom style,
   *  which are specified in getCustomOperatorStyleAttrs() and getCustomPortStyleAttrs()
   *
   *
   * @param operator OperatorPredicate, the type of the operator
   * @param point Point, the top-left-originated position of the operator element (relative to JointJS paper, not absolute position)
   *
   * @returns JointJS Element
   */

  public getJointOperatorElement(operator: OperatorPredicate, point: Point): joint.dia.Element {
    // check if the operatorType exists in the operator metadata
    const operatorSchema = this.operatorSchemas.find(op => op.operatorType === operator.operatorType);
    if (operatorSchema === undefined) {
      throw new Error(`operator type ${operator.operatorType} doesn't exist`);
    }

    // construct a custom Texera JointJS operator element
    //   and customize the styles of the operator box and ports
    const operatorElement = new TexeraCustomJointElement({
      position: point,
      size: {
        width: JointUIService.DEFAULT_OPERATOR_WIDTH,
        height: JointUIService.DEFAULT_OPERATOR_HEIGHT,
      },
      attrs: JointUIService.getCustomOperatorStyleAttrs(
        operator,
        JointUIService.truncateOperatorDisplayName(
          operator.customDisplayName ?? operatorSchema.additionalMetadata.userFriendlyName
        ),
        operatorSchema.operatorType,
        operatorSchema.additionalMetadata.userFriendlyName
      ),
      ports: {
        groups: {
          in: { attrs: JointUIService.getCustomPortStyleAttrs() },
          out: { attrs: JointUIService.getCustomPortStyleAttrs() },
          [CONTROL_VARIABLE_PORT_GROUP]: {
            position: { name: "bottom" },
            attrs: {
              ".port-body": { fill: CONTROL_VARIABLE_COLOR, r: 5, stroke: "none", magnet: "passive" },
              ".port-label": { visibility: "hidden" },
            },
          },
        },
      },
      markup: TexeraCustomJointElement.getMarkup(
        operator.dynamicInputPorts ?? false,
        operator.dynamicOutputPorts ?? false
      ),
    });

    // set operator element ID to be operator ID
    operatorElement.set("id", operator.operatorID);
    operatorElement.set("z", 1);

    // set the input ports and output ports based on operator predicate
    operator.inputPorts.forEach(port =>
      operatorElement.addPort({
        group: "in",
        id: port.portID,
        attrs: {
          ".port-label": {
            text: port.displayName ?? "",
            event: "input-port-label:pointerdown",
          },
        },
        label: {
          position: {
            name: "left",
            args: { x: -5, y: 10 },
          },
        },
      })
    );
    operator.outputPorts.forEach(port =>
      operatorElement.addPort({
        group: "out",
        id: port.portID,
        attrs: {
          ".port-label": {
            text: port.displayName ?? "",
            event: "output-port-label:pointerdown",
          },
        },
        label: {
          position: {
            name: "right",
            args: { x: 5, y: -10 },
          },
        },
      })
    );

    // Every operator, a source included, has the control-variable port.
    operatorElement.addPort({ group: CONTROL_VARIABLE_PORT_GROUP, id: CONTROL_VARIABLE_PORT_ID });

    return operatorElement;
  }

  /**
   * Renders the statistics sub-concept only (port row counts and worker
   * count); the operator's execution state is rendered separately via
   * {@link changeOperatorState}.
   */
  public changeOperatorStatistics(
    jointPaper: joint.dia.Paper,
    operatorID: string,
    statistics: OperatorStatistics | undefined
  ): void {
    if (!statistics) {
      return;
    }

    const element = jointPaper.getModelById(operatorID) as joint.shapes.devs.Model;
    const allPorts = element.getPorts();
    const inPorts = allPorts.filter(p => p.group === "in");
    const outPorts = allPorts.filter(p => p.group === "out");

    const inputMetrics = statistics.inputPortMetrics;
    const outputMetrics = statistics.outputPortMetrics;

    const workerCount = statistics.numWorkers ?? 1;
    element.attr(`.${operatorWorkerCountClass}/text`, "#workers: " + String(workerCount));

    // Absent map: no per-port information in this snapshot, so leave the labels alone.
    // Empty map: every port measured zero, so write the zeros.
    if (inputMetrics !== undefined) {
      inPorts.forEach(portDef => {
        const portId = portDef.id;
        if (portId != null) {
          const parts = portId.split("-");
          const numericSuffix = parts.length > 1 ? parts[1] : portId;
          const count: number = inputMetrics[numericSuffix] ?? 0;
          element.portProp(portId, "attrs/.port-label/text", count.toLocaleString());
        }
      });
    }

    if (outputMetrics !== undefined) {
      outPorts.forEach(portDef => {
        const portId = portDef.id;
        if (portId != null) {
          const parts = portId.split("-");
          const numericSuffix = parts.length > 1 ? parts[1] : portId;
          const count: number = outputMetrics[numericSuffix] ?? 0;
          element.portProp(portId, "attrs/.port-label/text", count.toLocaleString());
        }
      });
    }
  }
  public foldOperatorDetails(jointPaper: joint.dia.Paper, operatorID: string): void {
    jointPaper.getModelById(operatorID).attr({
      [`.${operatorStateClass}`]: { visibility: "hidden" },
      [`.${operatorPortMetricsClass}`]: { visibility: "hidden" },
      ".delete-button": { visibility: "hidden" },
      ".chat-button": { visibility: "hidden" },
      ".add-input-port-button": { visibility: "hidden" },
      ".add-output-port-button": { visibility: "hidden" },
      ".remove-input-port-button": { visibility: "hidden" },
      ".remove-output-port-button": { visibility: "hidden" },
    });
  }

  /**
   * Show a selected operator's details: its state and port counts, and (by default) its action
   * buttons: delete, chat with an agent, add/remove a port. A view whose structure is locked (the Form
   * View's preview) passes `withButtons = false`: none of those actions can happen there, and buttons
   * that do nothing would only suggest the preview can be edited. The buttons start hidden and
   * foldOperatorDetails hides them again, so leaving them out here is all it takes.
   */
  public unfoldOperatorDetails(jointPaper: joint.dia.Paper, operatorID: string, withButtons = true): void {
    jointPaper.getModelById(operatorID).attr({
      [`.${operatorStateClass}`]: { visibility: "visible" },
      [`.${operatorPortMetricsClass}`]: { visibility: "visible" },
      ...(withButtons
        ? {
            ".delete-button": { visibility: "visible" },
            ".chat-button": { visibility: "visible" },
            ".add-input-port-button": { visibility: "visible" },
            ".add-output-port-button": { visibility: "visible" },
            ".remove-input-port-button": { visibility: "visible" },
            ".remove-output-port-button": { visibility: "visible" },
          }
        : {}),
    });
  }

  public changeOperatorState(jointPaper: joint.dia.Paper, operatorID: string, operatorState: OperatorState): void {
    let fillColor: string;
    switch (operatorState) {
      case OperatorState.Ready:
        fillColor = "#a6bd37";
        break;
      case OperatorState.Completed:
        fillColor = "green";
        break;
      case OperatorState.Pausing:
      case OperatorState.Paused:
        fillColor = "magenta";
        break;
      case OperatorState.Running:
        fillColor = "orange";
        break;
      default:
        fillColor = "gray";
        break;
    }
    jointPaper.getModelById(operatorID).attr({
      [`.${operatorStateClass}`]: { text: operatorState.toString(), fill: fillColor },
      "rect.body": { stroke: fillColor },
      [`.${operatorPortMetricsClass}`]: { fill: fillColor },
      [`.${operatorWorkerCountClass}`]: { fill: fillColor },
    });
    const element = jointPaper.getModelById(operatorID) as joint.shapes.devs.Model;
    const allPorts = element.getPorts();
    const inPorts = allPorts.filter(p => p.group === "in");
    inPorts.forEach(p => {
      if (p.id != null) {
        element.portProp(p.id, "attrs/.port-label/fill", fillColor);
      }
    });

    const outPorts = allPorts.filter(p => p.group === "out");
    outPorts.forEach(p => {
      if (p.id != null) {
        element.portProp(p.id, "attrs/.port-label/fill", fillColor);
      }
    });
  }

  /**
   * This method will change the operator's color based on the validation status
   *  valid  : default color
   *  invalid: red
   *
   * @param jointPaper
   * @param operatorID
   * @param isOperatorValid
   */
  public changeOperatorColor(jointPaper: joint.dia.Paper, operatorID: string, isOperatorValid: boolean): void {
    this.paintOperatorBorder(jointPaper, operatorID, isOperatorValid ? "#CFCFCF" : "red");
  }

  /**
   * Sets the operator's border stroke, returning early when it is already that
   * color. A same-value attr() write would not re-render (Backbone's Model.set
   * no-ops via _.isEqual), but attr() still deep-clones and deep-compares the
   * whole attrs tree before reaching that check. On operator add the validation
   * pass and the operator-add restore both request a border color for the same
   * operator, so returning early here skips that clone/compare on the second
   * call.
   */
  private paintOperatorBorder(jointPaper: joint.dia.Paper, operatorID: string, color: string): void {
    const model = jointPaper.getModelById(operatorID);
    if (model.attr("rect.body/stroke") === color) {
      return;
    }
    model.attr("rect.body/stroke", color);
  }

  public changeOperatorDisableStatus(jointPaper: joint.dia.Paper, operator: OperatorPredicate): void {
    jointPaper.getModelById(operator.operatorID).attr("rect.body/fill", JointUIService.getOperatorFillColor(operator));
  }

  /**
   * Paints the performance heat-map overlay onto a strip along the bottom of the operator, so the
   * heat reads without flooding the whole body. The strip is the overlay's alone: the body fill
   * stays with enabled/disabled state and the border with execution status, so none of the three
   * can overwrite another.
   *
   * A neutral color means no heat is known for the operator — either no metrics captured yet, or
   * the active view is not measurable for it.
   */
  public applyHeatmapColor(jointPaper: joint.dia.Paper, operatorID: string, score: number | undefined): void {
    const fill = score === undefined ? HEATMAP_NO_DATA_COLOR : scoreToColor(score);
    jointPaper.getModelById(operatorID)?.attr({
      [`.${heatmapStripClass}`]: { fill, visibility: "visible" },
    });
  }

  /**
   * Hides the heat-map strip when the overlay is turned off. The body fill is restored too: it is
   * a no-op for anything this overlay did, but it clears a body fill left by an earlier build that
   * painted the heat there.
   */
  public restoreOperatorFill(jointPaper: joint.dia.Paper, operator: OperatorPredicate): void {
    jointPaper.getModelById(operator.operatorID)?.attr({
      [`.${heatmapStripClass}`]: { visibility: "hidden" },
      "rect.body": { fill: JointUIService.getOperatorFillColor(operator) },
    });
  }

  public changeOperatorViewResultStatus(
    jointPaper: joint.dia.Paper,
    operator: OperatorPredicate,
    viewResult?: boolean
  ): void {
    const icon = JointUIService.getOperatorViewResultIcon(operator);
    jointPaper.getModelById(operator.operatorID).attr(`.${operatorViewResultIconClass}/xlink:href`, icon);
  }

  public changeOperatorReuseCacheStatus(
    jointPaper: joint.dia.Paper,
    operator: OperatorPredicate,
    cacheStatus?: OperatorResultCacheStatus
  ): void {
    const cacheIcon = JointUIService.getOperatorCacheIcon(operator, cacheStatus);

    jointPaper.getModelById(operator.operatorID).attr(`.${operatorReuseCacheIconClass}/xlink:href`, cacheIcon);
    const icon = JointUIService.getOperatorViewResultIcon(operator);
    jointPaper.getModelById(operator.operatorID).attr(`.${operatorViewResultIconClass}/xlink:href`, icon);
  }

  public changeOperatorJointDisplayName(
    operator: OperatorPredicate,
    jointPaper: joint.dia.Paper,
    displayName: string
  ): void {
    jointPaper
      .getModelById(operator.operatorID)
      .attr(`.${operatorNameClass}/text`, JointUIService.truncateOperatorDisplayName(displayName));
  }

  public getCommentElement(commentBox: CommentBox): joint.dia.Element {
    const basic = new joint.shapes.standard.Rectangle();
    if (commentBox.commentBoxPosition) basic.position(commentBox.commentBoxPosition.x, commentBox.commentBoxPosition.y);
    else basic.position(0, 0);
    basic.resize(120, 50);
    const commentElement = new TexeraCustomCommentElement({
      position: commentBox.commentBoxPosition || { x: 0, y: 0 },
      size: {
        width: JointUIService.DEFAULT_COMMENT_WIDTH,
        height: JointUIService.DEFAULT_COMMENT_HEIGHT,
      },
      attrs: JointUIService.getCustomCommentStyleAttrs(),
    });
    commentElement.set("id", commentBox.commentBoxID);
    commentElement.attr("rect", JointUIService.getCommentBoxAnchorAttrs(commentBox.anchoredOperatorID !== undefined));
    return commentElement;
  }

  /**
   * The outline that tells an anchored comment box from a floating one: dashed for anchored, none for floating.
   * @param anchored whether the comment box is anchored to an operator
   */
  public static getCommentBoxAnchorAttrs(anchored: boolean): joint.attributes.SVGAttributes {
    return anchored
      ? { stroke: "#1890FF", "stroke-width": 2, "stroke-dasharray": "4 2" }
      : { stroke: "#CED4D9", "stroke-width": 0, "stroke-dasharray": "none" };
  }

  /**
   * The line that ties an anchored comment box to its operator, in the comment box's own coordinates:
   * from the comment box's center to the nearest point on the operator's edge. Hidden for a floating one.
   * @param commentBox the comment box's bounding box
   * @param operator the bounding box of the operator it is anchored to, undefined if it floats
   */
  public static getCommentBoxConnectorAttrs(
    commentBox: joint.g.Rect,
    operator: joint.g.Rect | undefined
  ): joint.attributes.SVGAttributes {
    if (operator === undefined) {
      return { display: "none" };
    }
    const centerX = commentBox.x + commentBox.width / 2;
    const centerY = commentBox.y + commentBox.height / 2;
    const clamp = (value: number, min: number, max: number) => Math.min(Math.max(value, min), max);
    return {
      display: "inline",
      x1: commentBox.width / 2,
      y1: commentBox.height / 2,
      x2: clamp(centerX, operator.x, operator.x + operator.width) - commentBox.x,
      y2: clamp(centerY, operator.y, operator.y + operator.height) - commentBox.y,
    };
  }
  /**
   * This function converts a Texera source and target OperatorPort to
   *   a JointJS link cell <joint.dia.Link> that could be added to the JointJS.
   *
   * @param link
   * @returns JointJS Link Cell
   */
  public static getJointLinkCell(link: OperatorLink): joint.dia.Link {
    const jointLinkCell = JointUIService.getDefaultLinkCell();
    jointLinkCell.set("source", {
      id: link.source.operatorID,
      port: link.source.portID,
    });
    jointLinkCell.set("target", {
      id: link.target.operatorID,
      port: link.target.portID,
    });
    jointLinkCell.set("id", link.linkID);
    jointLinkCell.set("z", 0);
    if (isControlVariableLink(link)) {
      JointUIService.paintControlVariableLink(jointLinkCell);
    }
    return jointLinkCell;
  }

  /** Draws a link into a control-variable port in the port's purple. */
  public static paintControlVariableLink(jointLinkCell: joint.dia.Link): void {
    jointLinkCell.attr(".connection/stroke", CONTROL_VARIABLE_COLOR);
    jointLinkCell.attr(".marker-target/fill", CONTROL_VARIABLE_COLOR);
  }

  /**
   * This function will creates a custom JointJS link cell using
   *  custom attributes / styles to display the operator.
   *
   * This function defines the svg properties for each part of link, such as the
   *   shape of the arrow or the link. Other styles are defined in the
   *   "app/workspace/component/workflow-editor/workflow-editor.component.scss".
   *
   * The reason for separating styles in svg and css is that while we can
   *   change the shape of the operators in svg, according to JointJS official
   *   website, https://resources.jointjs.com/tutorial/element-styling ,
   *   CSS properties have higher precedence over SVG attributes.
   *
   * As a result, a separate css/scss file is required to override the default
   * style of the operatorLink.
   *
   * @returns JointJS Link
   */
  public static getDefaultLinkCell(): joint.dia.Link {
    return new joint.dia.Link({
      router: {
        name: "manhattan",
      },
      connector: {
        name: "rounded",
      },
      toolMarkup: `<g class="link-tool">
          <g class="tool-remove" event="tool:remove">
          <circle r="11" />
            <path transform="scale(.8) translate(-16, -16)" d="M24.778,21.419 19.276,15.917 24.777
            10.415 21.949,7.585 16.447,13.087 10.945,7.585 8.117,10.415 13.618,15.917 8.116,21.419
            10.946,24.248 16.447,18.746 21.948,24.248z"/>
            <title>Remove link.</title>
           </g>
         </g>`,
      attrs: {
        ".connection": {
          stroke: linkPathStrokeColor,
          "stroke-width": "2px",
        },
        ".connection-wrap": {
          "stroke-width": "0px",
          // 'display': 'inline'
        },
        ".marker-source": {
          d: sourceOperatorHandle,
          stroke: "none",
          fill: "#919191",
        },
        ".marker-arrowhead-group-source .marker-arrowhead": {
          d: sourceOperatorHandle,
        },
        ".marker-target": {
          d: targetOperatorHandle,
          stroke: "none",
          fill: "#919191",
        },
        ".marker-arrowhead-group-target .marker-arrowhead": {
          d: targetOperatorHandle,
        },
        ".tool-remove": {
          fill: "#D8656A",
          width: 24,
          display: "none",
        },
        ".tool-remove path": {
          d: deleteButtonPath,
        },
        ".tool-remove circle": {},
      },
    });
  }

  /**
   * This function changes the default svg of the operator ports.
   * It hides the port label that will display 'out/in' beside the operators.
   *
   * @returns the custom attributes of the ports
   */
  public static getCustomPortStyleAttrs(): joint.attributes.SVGAttributes {
    return {
      ".port-body": {
        fill: "#A0A0A0",
        r: 5,
        stroke: "none",
      },
      ".port-label": {
        visibility: "visible",
        event: "input-label:evt",
        dblclick: "input-label:dbclick",
        pointerdblclick: "input-label:pointerdblclick",
        ref: ".port-body",
        "ref-y": 0.5,
        "y-alignment": "middle",
      },
    };
  }

  /**
   * This function creates a custom svg style for the operator.
   * This function also makes the delete button defined above to emit the delete event that will
   *   be captured by JointJS paper using event name *element:delete*
   *
   * @param operator
   * @param operatorDisplayName the name of the operator that will display on the UI
   * @param operatorType
   * @param operatorFriendlyName
   * @returns the custom attributes of the operator
   */
  public static getCustomOperatorStyleAttrs(
    operator: OperatorPredicate,
    operatorDisplayName: string,
    operatorType: string,
    operatorFriendlyName: string
  ): joint.shapes.devs.ModelSelectors {
    return {
      ".texera-operator-coeditor-editing": {
        text: "",
        "font-size": "14px",
        "font-weight": "bold",
        visibility: "hidden",
        "ref-x": -50,
        "ref-y": 100,
        ref: "rect.body",
        "y-alignment": "middle",
        "x-alignment": "start",
      },
      ".texera-operator-coeditor-changed-property": {
        text: "",
        "font-weight": "bold",
        "font-size": "14px",
        visibility: "hidden",
        "ref-x": 0.5,
        "ref-y": 120,
        ref: "rect.body",
        "y-alignment": "middle",
        "x-alignment": "middle",
      },
      ".texera-operator-agent-action-progress": {
        text: "",
        "font-size": "11px",
        "font-weight": "bold",
        "font-family": "'Inter', 'SF Pro Display', -apple-system, sans-serif",
        visibility: "hidden",
        "ref-x": 0.5,
        "ref-y": 95,
        ref: "rect.body",
        "text-anchor": "middle",
        "x-alignment": "middle",
        "y-alignment": "middle",
      },
      ".texera-operator-state": {
        text: "",
        "font-size": "14px",
        visibility: "hidden",
        "ref-x": 0.5,
        "ref-y": 100,
        ref: "rect.body",
        "y-alignment": "middle",
        "x-alignment": "middle",
      },
      ".texera-operator-port-metrics": {
        text: "",
        fill: "green",
        "font-size": "14px",
        visibility: "hidden",
        "ref-x": 0.5,
        "ref-y": -70,
        ref: "rect.body",
        "y-alignment": "middle",
        "x-alignment": "middle",
      },
      "rect.body": {
        fill: JointUIService.getOperatorFillColor(operator),
        "follow-scale": true,
        stroke: "red",
        "stroke-width": "2",
        rx: "5px",
        ry: "5px",
      },
      "rect.boundary": {
        fill: "rgba(0, 0, 0, 0)",
        width: this.DEFAULT_OPERATOR_WIDTH + 20,
        height: this.DEFAULT_OPERATOR_HEIGHT + 20,
        ref: "rect.body",
        "ref-x": -10,
        "ref-y": -10,
      },
      "path.right-boundary": {
        ref: "rect.body",
        d: "M 20 80 C 0 60 0 20 20 0",
        stroke: "rgba(0,0,0,0)",
        "stroke-width": "10",
        fill: "transparent",
        "ref-x": 70,
        "ref-y": -10,
      },
      "path.left-boundary": {
        ref: "rect.body",
        d: "M 0 80 C 20 60 20 20 0 0",
        stroke: "rgba(0,0,0,0)",
        "stroke-width": "10",
        fill: "transparent",
        "ref-x": -30,
        "ref-y": -10,
      },
      ".texera-operator-name": {
        text: operatorDisplayName,
        fill: "#595959",
        "font-size": "14px",
        "ref-x": 0.5,
        "ref-y": 80,
        ref: "rect.body",
        "y-alignment": "middle",
        "x-alignment": "middle",
      },
      ".texera-operator-friendly-name": {
        text: operatorFriendlyName,
        fill: "#888888",
        "font-size": "10px",
        "ref-x": 0.5,
        "ref-y": -12,
        ref: "rect.body",
        "y-alignment": "middle",
        "x-alignment": "middle",
      },
      [`.${operatorWorkerCountClass}`]: {
        "ref-x": -5,
        "ref-y": -35,
      },
      ".delete-button": {
        x: 60,
        y: JointUIService.OPERATOR_BUTTON_Y,
        cursor: "pointer",
        fill: "#D8656A",
        event: "element:delete",
        visibility: "hidden",
      },
      ".chat-button": {
        x: 85,
        y: JointUIService.OPERATOR_BUTTON_Y,
        cursor: "pointer",
        fill: "#1890ff",
        event: "element:chat",
        visibility: "hidden",
      },
      ".add-input-port-button": {
        x: -25,
        y: 65,
        cursor: "pointer",
        fill: "#565656",
        event: "element:add-input-port",
        visibility: "hidden",
      },
      ".remove-input-port-button": {
        x: -25,
        y: 85,
        cursor: "pointer",
        fill: "#565656",
        event: "element:remove-input-port",
        visibility: "hidden",
      },
      ".add-output-port-button": {
        x: 65,
        y: 65,
        cursor: "pointer",
        fill: "#565656",
        event: "element:add-output-port",
        visibility: "hidden",
      },
      ".remove-output-port-button": {
        x: 65,
        y: 85,
        cursor: "pointer",
        fill: "#565656",
        event: "element:remove-output-port",
        visibility: "hidden",
      },
      [`.${heatmapStripClass}`]: {
        d: JointUIService.heatmapStripPath(),
        fill: "transparent",
        visibility: "hidden",
      },
      ".texera-operator-icon": {
        "xlink:href": "assets/operator_images/" + operatorType + ".png",
        width: 35,
        height: 35,
        "ref-x": 0.5,
        "ref-y": 0.5,
        ref: "rect.body",
        "x-alignment": "middle",
        "y-alignment": "middle",
      },
      ".texera-operator-result-reuse-text": {
        text: JointUIService.getOperatorCacheDisplayText(operator) === "" ? "" : "cache",
        fill: "#595959",
        "font-size": "14px",
        visible: true,
        "ref-x": 80,
        "ref-y": 60,
        ref: "rect.body",
        "y-alignment": "middle",
        "x-alignment": "middle",
      },
      ".texera-operator-result-reuse-icon": {
        "xlink:href": JointUIService.getOperatorCacheIcon(operator),
        width: 40,
        height: 40,
        "ref-x": 75,
        "ref-y": 50,
        ref: "rect.body",
        "x-alignment": "middle",
        "y-alignment": "middle",
      },
      ".texera-operator-view-result-icon": {
        "xlink:href": JointUIService.getOperatorViewResultIcon(operator),
        width: 20,
        height: 20,
        "ref-x": 49,
        "ref-y": 9,
        ref: "rect.body",
        "x-alignment": "middle",
        "y-alignment": "middle",
      },
    };
  }

  /**
   * The heat-map strip, as a path hugging the inside of `rect.body`'s border.
   *
   * An SVG stroke straddles its path, so half of the body's 2px border sits inside the 60x60
   * box: the strip is inset by that half on three sides so it tucks under the border instead of
   * covering it, and its bottom corners carry the body's radius less the same inset, so the two
   * curves are concentric. Only the bottom corners are rounded — a plain `rect` with `rx` would
   * round the top two as well and show the body through the notches.
   */
  public static heatmapStripPath(): string {
    const inset = OPERATOR_BODY_STROKE_WIDTH / 2;
    const left = inset;
    const right = JointUIService.DEFAULT_OPERATOR_WIDTH - inset;
    const bottom = JointUIService.DEFAULT_OPERATOR_HEIGHT - inset;
    const top = bottom - HEATMAP_STRIP_HEIGHT;
    const r = OPERATOR_BODY_CORNER_RADIUS - inset;
    return [
      `M ${left} ${top}`,
      `H ${right}`,
      `V ${bottom - r}`,
      `A ${r} ${r} 0 0 1 ${right - r} ${bottom}`,
      `H ${left + r}`,
      `A ${r} ${r} 0 0 1 ${left} ${bottom - r}`,
      "Z",
    ].join(" ");
  }

  public static getOperatorFillColor(operator: OperatorPredicate): string {
    const isDisabled = operator.isDisabled ?? false;
    return isDisabled ? "#E0E0E0" : "#FFFFFF";
  }

  public static getOperatorCacheDisplayText(
    operator: OperatorPredicate,
    cacheStatus?: OperatorResultCacheStatus
  ): string {
    if (cacheStatus === undefined || !operator.markedForReuse) {
      return "";
    }
    return cacheStatus;
  }

  public static getOperatorCacheIcon(operator: OperatorPredicate, cacheStatus?: OperatorResultCacheStatus): string {
    if (!operator.markedForReuse) {
      return "";
    }
    if (cacheStatus === "cache valid") {
      return "assets/svg/operator-reuse-cache-valid.svg";
    } else {
      return "assets/svg/operator-reuse-cache-invalid.svg";
    }
  }

  public static getOperatorViewResultIcon(operator: OperatorPredicate): string {
    if (operator.viewResult) {
      return "assets/svg/operator-view-result.svg";
    } else {
      return "";
    }
  }

  public static getCustomCommentStyleAttrs(): joint.shapes.devs.ModelSelectors {
    return {
      rect: {
        fill: "#F2F4F5",
        "follow-scale": true,
        stroke: "#CED4D9",
        "stroke-width": "0",
        rx: "5px",
        ry: "5px",
      },
      image: {
        "xlink:href": "assets/operator_images/comment-bubble.png",
        width: 32,
        height: 32,
        "ref-x": 0.5,
        "ref-y": 0.5,
        ref: "rect",
        "x-alignment": "middle",
        "y-alignment": "middle",
      },
      ".delete-button": {
        x: 22,
        y: -16,
        cursor: "pointer",
        fill: "#D8656A",
        event: "element:delete",
      },
      ".anchor-connector": {
        display: "none",
        stroke: "#1890FF",
        "stroke-width": 1.5,
        "stroke-dasharray": "4 3",
        "pointer-events": "none",
      },
    };
  }

  public static getJointUserPointerCell(coeditor: Coeditor, position: Point, color: string): joint.dia.Element {
    const userCursor = new joint.shapes.standard.Circle({
      id: this.getJointUserPointerName(coeditor),
    });
    userCursor.resize(15, 15);
    userCursor.position(position.x, position.y);
    userCursor.attr("body/fill", color);
    userCursor.attr("body/stroke", color);
    userCursor.attr("text", {
      text: coeditor.name,
      "ref-x": 15,
      "ref-y": 20,
      stroke: coeditor.color,
    });
    return userCursor;
  }

  public static getJointUserPointerName(coeditor: Coeditor) {
    return "pointer_" + coeditor.clientId;
  }

  /**
   * Shows agent action labels (viewed/added/modified) on operators.
   * Displays bold agent name and action type as text below the operator.
   */
  public showAgentActionLabel(
    jointPaper: joint.dia.Paper,
    operatorID: string,
    actionType: "viewed" | "added" | "modified",
    agentName: string = "Agent"
  ): void {
    const element = jointPaper.getModelById(operatorID);
    if (!element) {
      return;
    }

    const labelText = `${agentName}: ${actionType}`;

    element.attr({
      [`.${operatorAgentActionProgressClass}`]: {
        text: labelText,
        fill: "#52c41a",
        "font-weight": "bold",
        visibility: "visible",
      },
    });
  }

  /**
   * Hides agent action labels on operators.
   */
  public hideAgentActionLabel(jointPaper: joint.dia.Paper, operatorID: string): void {
    const element = jointPaper.getModelById(operatorID);
    if (!element) {
      return;
    }

    element.attr({
      [`.${operatorAgentActionProgressClass}`]: {
        text: "",
        visibility: "hidden",
      },
    });
  }
}

export function fromJointPaperEvent<T extends keyof joint.dia.Paper.EventMap = keyof joint.dia.Paper.EventMap>(
  paper: joint.dia.Paper,
  eventName: T,
  context?: any
): Observable<Parameters<joint.dia.Paper.EventMap[T]>> {
  return fromEventPattern(
    handler => paper.on(eventName, handler, context), // addHandler
    (handler, signal) => paper.off(eventName as string, handler, context) // removeHandler
  );
}
