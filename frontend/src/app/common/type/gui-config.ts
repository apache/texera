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
import { ExecutionMode } from "./workflow";

// Please refer to core/config/src/main/resources/gui.conf for the definition of each config item
export interface GuiConfig {
  exportExecutionResultEnabled: boolean;
  selectingFilesFromDatasetsEnabled: boolean;
  localLogin: boolean;
  googleLogin: boolean;
  orcidLogin: boolean;
  appleLogin: boolean;
  inviteOnly: boolean;
  emailVerification: boolean;
  userPresetEnabled: boolean;
  workflowExecutionsTrackingEnabled: boolean;
  linkBreakpointEnabled: boolean;
  asyncRenderingEnabled: boolean;
  timetravelEnabled: boolean;
  formViewEnabled: boolean;
  productionSharedEditingServer: boolean;
  pythonLanguageServerPort: string;
  defaultDataTransferBatchSize: number;
  defaultExecutionMode: ExecutionMode;
  workflowEmailNotificationEnabled: boolean;
  sharingComputingUnitEnabled: boolean;
  warehouseEnabled: boolean;
  operatorConsoleMessageBufferSize: number;
  defaultLocalUser?: { username?: string; password?: string };
  activeTimeInMinutes: number;
  copilotEnabled: boolean;
  operatorRecommendationEnabled: boolean;
  aiFixModel: string;
  limitColumns: number;
  attributionEnabled: boolean;
  pythonNotebookMigrationEnabled: boolean;
  pythonNotebookMigrationTimeoutMinutes: number;
  rNotebookMigrationEnabled: boolean;
  deploymentVersionCheckEnabled: boolean;
}

export interface SidebarTabs {
  hub_enabled: boolean;
  home_enabled: boolean;
  workflow_enabled: boolean;
  dataset_enabled: boolean;
  model_enabled: boolean;
  your_work_enabled: boolean;
  workflows_enabled: boolean;
  compute_enabled: boolean;
  datasets_enabled: boolean;
  models_enabled: boolean;
  quota_enabled: boolean;
  forum_enabled: boolean;
  about_enabled: boolean;
}
