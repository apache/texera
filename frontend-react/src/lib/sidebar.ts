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
  ActivityIcon,
  BrainCircuitIcon,
  CpuIcon,
  DatabaseIcon,
  GaugeIcon,
  HouseIcon,
  InfoIcon,
  LayoutGridIcon,
  type LucideIcon,
  MailIcon,
  MessageSquareIcon,
  MessagesSquareIcon,
  PackageIcon,
  SettingsIcon,
  UsersIcon,
  WarehouseIcon,
  WorkflowIcon,
} from "lucide-react";
import type { GuiConfig } from "@/lib/gui-config";
import type { SidebarTabs } from "@/lib/public-settings";
import { isAdmin, type Session } from "@/lib/session";
import type { FileRouteTypes } from "@/routeTree.gen";

/** The address of a page of the React app, such as "/user/dataset". TypeScript rejects one that has no route. */
type ReactPath = Exclude<FileRouteTypes["to"], `${string}$${string}`>;

/** What decides whether an entry of the sidebar shows. */
interface SidebarConditions {
  /** Who is signed in, or null. */
  session: Session | null;
  /** The sidebar switches of the public settings. */
  sidebarTabs: SidebarTabs;
  config: Partial<GuiConfig>;
}

/** Whether an entry or a submenu shows under the given conditions. */
type VisibleWhen = (conditions: SidebarConditions) => boolean;

/**
 * A link of the sidebar. Its page is still in the Angular frontend, which the browser loads at the same address
 * without the base path, or, with inReact, in the React app, which opens it through the router. TypeScript checks
 * that the path of a page in React is the path of a route.
 */
export type SidebarItem = {
  label: string;
  /** The text that shows when the pointer rests on the link. */
  tooltip?: string;
  icon: LucideIcon;
  /** Whether the link shows. Without it, the link always shows. */
  visible?: VisibleWhen;
} & ({ path: string; inReact?: false } | { path: ReactPath; inReact: true });

/** Links under a title, as Angular's submenus Hub, Your Work and Admin. */
interface SidebarSubmenu {
  /** The title, or none for the links that are not in a submenu. */
  title?: string;
  /** Whether the submenu shows. Without it, the submenu always shows. */
  visible?: VisibleWhen;
  items: SidebarItem[];
}

/**
 * The sidebar of every page, as Angular's DashboardComponent and HubComponent show it: the entries, their order,
 * titles and tooltips, the address of each page, and the setting switch, sign-in or role that shows each entry.
 */
export const sidebarMenu: SidebarSubmenu[] = [
  {
    title: "Hub",
    visible: ({ sidebarTabs }) => sidebarTabs.hub_enabled,
    items: [
      {
        label: "Home",
        tooltip: "Home Page",
        icon: HouseIcon,
        path: "/home",
        visible: ({ sidebarTabs }) => sidebarTabs.home_enabled,
      },
      {
        label: "Workflows",
        tooltip: "Search public workflows",
        icon: WorkflowIcon,
        path: "/hub/workflow/result",
        visible: ({ sidebarTabs }) => sidebarTabs.workflow_enabled,
      },
      {
        label: "Datasets",
        tooltip: "Search public dataset",
        icon: DatabaseIcon,
        path: "/hub/dataset/result",
        visible: ({ sidebarTabs }) => sidebarTabs.dataset_enabled,
      },
      {
        label: "Models",
        tooltip: "Search public models",
        icon: BrainCircuitIcon,
        path: "/hub/model/result",
        visible: ({ sidebarTabs }) => sidebarTabs.model_enabled,
      },
    ],
  },
  {
    title: "Your Work",
    visible: ({ session, sidebarTabs }) => session !== null && sidebarTabs.your_work_enabled,
    items: [
      {
        label: "Workflows",
        tooltip: "Open the saved workflows",
        icon: WorkflowIcon,
        path: "/user/workflow",
        visible: ({ sidebarTabs }) => sidebarTabs.workflows_enabled,
      },
      {
        label: "Datasets",
        tooltip: "Look up for datasets",
        icon: DatabaseIcon,
        path: "/user/dataset",
        visible: ({ sidebarTabs }) => sidebarTabs.datasets_enabled,
      },
      {
        label: "Models",
        tooltip: "Look up for models",
        icon: BrainCircuitIcon,
        path: "/user/model",
        visible: ({ sidebarTabs }) => sidebarTabs.models_enabled,
      },
      {
        label: "Compute",
        tooltip: "Manage computing units",
        icon: CpuIcon,
        path: "/user/compute",
        visible: ({ sidebarTabs }) => sidebarTabs.compute_enabled,
      },
      {
        label: "Warehouses",
        tooltip: "Manage warehouses",
        icon: WarehouseIcon,
        path: "/user/warehouse",
        visible: ({ config }) => config.warehouseEnabled === true,
      },
      {
        label: "Environments",
        tooltip: "Manage saved Python virtual environments",
        icon: PackageIcon,
        path: "/user/python-venv",
      },
      {
        label: "Quota",
        tooltip: "Quota information",
        icon: GaugeIcon,
        path: "/user/quota",
        visible: ({ sidebarTabs }) => sidebarTabs.quota_enabled,
      },
      {
        label: "Forum",
        tooltip: "Open the discussion forum",
        icon: MessagesSquareIcon,
        path: "/user/discussion",
        visible: ({ sidebarTabs }) => sidebarTabs.forum_enabled,
      },
    ],
  },
  {
    title: "Admin",
    visible: ({ session }) => isAdmin(session),
    items: [
      { label: "Users", tooltip: "Look up the users", icon: UsersIcon, path: "/admin/user" },
      { label: "Executions", tooltip: "View statistics", icon: ActivityIcon, path: "/admin/execution" },
      { label: "Computing Units", tooltip: "View all computing units", icon: CpuIcon, path: "/admin/compute" },
      { label: "Gmail", tooltip: "Setup gmail", icon: MailIcon, path: "/admin/gmail" },
      { label: "Settings", tooltip: "Settings", icon: SettingsIcon, path: "/admin/settings" },
      {
        label: "CU Images",
        tooltip: "Images a computing unit can be started from",
        icon: LayoutGridIcon,
        path: "/admin/cu-image",
      },
    ],
  },
  {
    items: [
      {
        label: "About",
        icon: InfoIcon,
        path: "/about",
        visible: ({ sidebarTabs }) => sidebarTabs.about_enabled,
      },
      {
        label: "Feedback",
        icon: MessageSquareIcon,
        path: "/user/feedback",
        visible: ({ session }) => session !== null,
      },
    ],
  },
];

/** The submenus and links that show under the given conditions. A submenu with no link left does not show. */
export function visibleSubmenus(submenus: SidebarSubmenu[], conditions: SidebarConditions): SidebarSubmenu[] {
  const isVisible = (entry: { visible?: VisibleWhen }) => entry.visible?.(conditions) ?? true;
  return submenus
    .filter(isVisible)
    .map(submenu => ({ ...submenu, items: submenu.items.filter(isVisible) }))
    .filter(submenu => submenu.items.length > 0);
}
