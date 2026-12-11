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
import { HttpClient } from "@angular/common/http";
import { Observable, catchError, map, of } from "rxjs";
import { OperatorLink, OperatorPredicate, Point } from "../../types/workflow-common.interface";
import { WorkflowActionService } from "../workflow-graph/model/workflow-action.service";
import { WorkflowUtilService } from "../workflow-graph/util/workflow-util.service";
import { JointUIService } from "../joint-ui/joint-ui.service";
import { GuiConfigService } from "../../../common/service/gui-config.service";

/**
 * A single operator suggestion returned by the agent-service
 * `/api/operator-recommendations` endpoint (apache/texera#5240). Mirrors the
 * backend `OperatorRecommendation`.
 */
export interface OperatorRecommendation {
  /** Recommended operator type, present in the backend's operator catalog. */
  operatorType: string;
  /**
   * Input port of the recommended operator that the source port should be wired
   * to (`input-<index>`). Matters for multi-input operators such as Sklearn
   * Prediction, whose first port takes a trained model and second takes data.
   */
  targetPortID: string;
  /** Confidence in `[0, 1]`, monotonically non-increasing down the list. */
  score: number;
  /** Short, human-readable rationale shown alongside the suggested operator. */
  reason: string;
  /** Display name from operator metadata, when available. */
  userFriendlyName?: string;
}

interface OperatorRecommendationResponse {
  recommendations: OperatorRecommendation[];
  strategy: "hardcoded" | "llm";
}

/**
 * Client for the ambient operator recommender. Asks the stateless agent-service
 * endpoint what operators are likely to follow the one just added, and turns a
 * chosen suggestion into a real operator wired onto the source's output port.
 *
 * The service never fails loudly: the recommender is a non-essential, ambient
 * aid, so a backend error or a disabled feature simply yields no suggestions
 * and the canvas behaves exactly as before.
 */
@Injectable({
  providedIn: "root",
})
export class OperatorRecommendationService {
  private static readonly RECOMMEND_API_URL = "/api/operator-recommendations";

  // Horizontal gap between the source operator and a materialized suggestion.
  private static readonly MATERIALIZE_GAP_X = 100;

  constructor(
    private http: HttpClient,
    private config: GuiConfigService,
    private workflowActionService: WorkflowActionService,
    private workflowUtilService: WorkflowUtilService
  ) {}

  /** Whether the opt-in recommender feature is turned on for this deployment. */
  public isEnabled(): boolean {
    return this.config.env.operatorRecommendationEnabled === true;
  }

  /**
   * Fetch ranked next-operator suggestions for the operator just added.
   *
   * Returns an empty list (never errors) when the feature is disabled, the
   * operator has no output port to suggest from, or the backend call fails. The
   * backend itself also answers with an empty list when it cannot check its
   * suggestions, such as while its operator catalog is still loading.
   *
   * How many suggestions come back is the backend's call: it defaults to three and
   * clamps any larger requested limit, so there is nothing useful to send from here.
   * The request carries the signed-in user's token, which the backend requires,
   * through the app-wide JWT interceptor.
   *
   * @param operator the operator that was just added to the canvas
   * @param sourceOutputPortID the output port suggestions will be wired from;
   *   defaults to the operator's first output port
   */
  public getRecommendations(
    operator: OperatorPredicate,
    sourceOutputPortID: string | undefined = operator.outputPorts[0]?.portID
  ): Observable<OperatorRecommendation[]> {
    // An operator with no output ports has no port to anchor suggestions on,
    // so we skip the backend call.
    if (!this.isEnabled() || sourceOutputPortID === undefined) {
      return of([]);
    }

    return this.http
      .post<OperatorRecommendationResponse>(OperatorRecommendationService.RECOMMEND_API_URL, {
        operatorType: operator.operatorType,
        sourcePortID: sourceOutputPortID,
      })
      .pipe(
        map(response => response.recommendations ?? []),
        // Ambient feature: swallow failures and fall back to "no suggestions".
        catchError(() => of([]))
      );
  }

  /**
   * Turn a chosen suggestion into a real operator: create it just to the right
   * of the source operator and link the source's output port to the input port
   * the backend named for it. Added as a single undoable action.
   *
   * The backend only suggests operators in its own catalog, but the frontend's
   * catalog can still disagree with it (for example during a rolling deploy), so
   * an unknown type can make `getNewOperatorPredicate` throw. Materializing is a
   * click on an ambient hint, not an action the user asked to be told about, so a
   * failure leaves the canvas untouched and returns `undefined` rather than
   * surfacing an error.
   *
   * @param sourceOperator the operator the suggestion was made from
   * @param sourceOutputPortID the output port the suggestion was anchored on
   * @param recommendation the suggestion the user clicked
   * @returns the new operator's ID, or `undefined` if it could not be created
   */
  public materialize(
    sourceOperator: OperatorPredicate,
    sourceOutputPortID: string,
    recommendation: OperatorRecommendation
  ): string | undefined {
    const recommendedType = recommendation.operatorType;
    try {
      const newOperator = this.workflowUtilService.getNewOperatorPredicate(recommendedType);

      const sourcePosition = this.workflowActionService
        .getJointGraphWrapper()
        .getElementPosition(sourceOperator.operatorID);
      const newPosition: Point = {
        x: sourcePosition.x + JointUIService.DEFAULT_OPERATOR_WIDTH + OperatorRecommendationService.MATERIALIZE_GAP_X,
        y: sourcePosition.y,
      };

      const links: OperatorLink[] = [];
      // The backend only suggests operators with an input port, and names the one
      // to wire to. Fall back to the first input port if this frontend's operator
      // has no port by that ID, and guard against having none at all, so a
      // catalog mismatch can never throw on the canvas.
      const targetPort =
        newOperator.inputPorts.find(port => port.portID === recommendation.targetPortID) ?? newOperator.inputPorts[0];
      if (targetPort) {
        links.push({
          linkID: this.workflowUtilService.getLinkRandomUUID(),
          source: { operatorID: sourceOperator.operatorID, portID: sourceOutputPortID },
          target: { operatorID: newOperator.operatorID, portID: targetPort.portID },
        });
      }

      this.workflowActionService.addOperatorsAndLinks([{ op: newOperator, pos: newPosition }], links);
      return newOperator.operatorID;
    } catch (error) {
      // Fail soft, but leave a breadcrumb: silently doing nothing on click is
      // otherwise indistinguishable from the feature being broken.
      console.warn(`Unable to materialize recommended operator "${recommendedType}".`, error);
      return undefined;
    }
  }
}
