/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.texera.common.config

import com.typesafe.config.{Config, ConfigFactory}

object GuiConfig {
  private val conf: Config = ConfigFactory.parseResources("gui.conf").resolve()

  // GUI Configuration
  // GUI Login Configuration
  val guiLoginLocalLogin: Boolean =
    conf.getBoolean("gui.login.local-login")
  val guiLoginGoogleLogin: Boolean =
    conf.getBoolean("gui.login.google-login")
  val guiLoginOrcidLogin: Boolean =
    conf.getBoolean("gui.login.orcid-login")
  val guiLoginAppleLogin: Boolean =
    conf.getBoolean("gui.login.apple-login")
  val guiLoginDefaultLocalUserUsername: String =
    if (conf.hasPath("gui.login.default-local-user.username"))
      conf.getString("gui.login.default-local-user.username")
    else ""
  val guiLoginDefaultLocalUserPassword: String =
    if (conf.hasPath("gui.login.default-local-user.password"))
      conf.getString("gui.login.default-local-user.password")
    else ""

  // GUI Workflow Workspace Configuration
  val guiWorkflowWorkspaceUserPresetEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.user-preset-enabled")
  val guiWorkflowWorkspaceExportExecutionResultEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.export-execution-result-enabled")
  val guiWorkflowWorkspaceDefaultExecutionMode: String =
    conf.getString("gui.workflow-workspace.default-execution-mode")
  val guiWorkflowWorkspaceSelectingFilesFromDatasetsEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.selecting-files-from-datasets-enabled")
  val guiWorkflowWorkspaceWorkflowExecutionsTrackingEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.workflow-executions-tracking-enabled")
  val guiWorkflowWorkspaceLinkBreakpointEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.link-breakpoint-enabled")
  val guiWorkflowWorkspaceAsyncRenderingEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.async-rendering-enabled")
  val guiWorkflowWorkspaceTimetravelEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.timetravel-enabled")
  val guiWorkflowWorkspaceFormViewEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.form-view-enabled")
  val guiWorkflowWorkspaceProductionSharedEditingServer: Boolean =
    conf.getBoolean("gui.workflow-workspace.production-shared-editing-server")
  val guiWorkflowWorkspacePythonLanguageServerPort: String =
    conf.getString("gui.workflow-workspace.python-language-server-port")
  val guiWorkflowWorkspaceOperatorConsoleMessageBufferSize: Int =
    conf.getInt("gui.workflow-workspace.operator-console-message-buffer-size")
  val guiWorkflowWorkspaceWorkflowEmailNotificationEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.workflow-email-notification-enabled")
  val guiWorkflowWorkspaceActiveTimeInMinutes: Int =
    conf.getInt("gui.workflow-workspace.active-time-in-minutes")
  val guiWorkflowWorkspaceCopilotEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.copilot-enabled")
  val guiWorkflowWorkspaceOperatorRecommendationEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.operator-recommendation-enabled")
  val guiWorkflowWorkspaceAiFixModel: String =
    conf.getString("gui.workflow-workspace.ai-fix-model")
  val guiWorkflowWorkspaceLimitColumns: Int =
    conf.getInt("gui.workflow-workspace.limit-columns")
  val guiAttributionEnabled: Boolean =
    conf.getBoolean("gui.attribution-enabled")
  val guiDeploymentVersionCheckEnabled: Boolean =
    conf.getBoolean("gui.deployment-version-check-enabled")
  val guiWorkflowWorkspacePythonNotebookMigrationEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.python-notebook-migration-enabled")
  val guiWorkflowWorkspacePythonNotebookMigrationTimeoutMinutes: Int =
    conf.getInt("gui.workflow-workspace.python-notebook-migration-timeout-minutes")
  val guiWorkflowWorkspaceRNotebookMigrationEnabled: Boolean =
    conf.getBoolean("gui.workflow-workspace.r-notebook-migration-enabled")
}
