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

import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  useSidebar,
} from "@/components/ui/sidebar";
import { guiConfigQuery, preLoginConfigQuery } from "@/lib/queries/gui-config";
import { imageAddress, publicSettingsQuery } from "@/lib/queries/settings";
import { useSession } from "@/lib/session";
import { type SidebarItem, sidebarMenu, visibleSubmenus } from "@/lib/sidebar";

/**
 * The sidebar of every page, as Angular's DashboardComponent shows it: the logo, the entries of lib/sidebar.ts that
 * show, and "Powered by Texera". Collapsed, it shows the mini logo and only the icons of the entries.
 */
export function DashboardSidebar() {
  const session = useSession();
  const { data: preLoginConfig } = useQuery(preLoginConfigQuery);
  const { data: guiConfig = {} } = useQuery(guiConfigQuery);
  const { data: settings = {} } = useQuery(publicSettingsQuery);
  const logo = imageAddress(settings.logo);
  const miniLogo = imageAddress(settings.mini_logo);
  const { state, isMobile } = useSidebar();
  // On a narrow screen the sidebar is a drawer over the page, which shows the whole sidebar, collapsed or not.
  const collapsed = state === "collapsed" && !isMobile;
  const submenus = visibleSubmenus(sidebarMenu, { session, settings, guiConfig });

  return (
    <Sidebar collapsible="icon">
      <SidebarHeader className="h-16 items-center justify-center">
        {collapsed
          ? miniLogo && (
              <img
                src={miniLogo}
                alt="mini logo"
                className="size-8 object-contain"
              />
            )
          : logo && (
              <img
                src={logo}
                alt="logo"
                className="h-12"
              />
            )}
      </SidebarHeader>
      <SidebarContent>
        <nav
          aria-label="Sidebar"
          className="flex flex-col">
          {submenus.map(submenu => (
            <SidebarGroup key={submenu.title ?? ""}>
              {submenu.title && <SidebarGroupLabel>{submenu.title}</SidebarGroupLabel>}
              <SidebarMenu>
                {submenu.items.map(item => (
                  <SidebarLink
                    key={item.path}
                    item={item}
                    collapsed={collapsed}
                  />
                ))}
              </SidebarMenu>
            </SidebarGroup>
          ))}
        </nav>
      </SidebarContent>
      {!collapsed && preLoginConfig?.attributionEnabled && (
        <SidebarFooter className="items-center text-xs text-muted-foreground">
          <p>
            Powered by{" "}
            <a
              href="https://texera.io"
              target="_blank"
              rel="noopener noreferrer"
              className="hover:text-primary hover:underline">
              Texera
            </a>
          </p>
        </SidebarFooter>
      )}
    </Sidebar>
  );
}

/**
 * The link of one entry. A page in React opens through the router, and its link is marked while the page is open. A
 * page still in Angular opens with a full page load at its Angular address.
 */
function SidebarLink({ item, collapsed }: { item: SidebarItem; collapsed: boolean }) {
  const { setOpenMobile } = useSidebar();
  const Icon = item.icon;
  // As in Angular, the tooltip shows when the pointer rests on the link. The collapsed sidebar shows only the icon,
  // so there an entry without a tooltip shows its label.
  const tooltip = collapsed ? (item.tooltip ?? item.label) : item.tooltip;
  return (
    <SidebarMenuItem>
      <SidebarMenuButton
        // SidebarMenuButton hides a tooltip unless the sidebar is collapsed. Angular shows it either way.
        tooltip={tooltip === undefined ? undefined : { children: tooltip, hidden: false }}
        render={
          item.inReact ? (
            <Link
              to={item.path}
              activeProps={{ "data-active": "" }}
              // On a narrow screen the sidebar is a drawer over the page, which the page that opens closes.
              onClick={() => setOpenMobile(false)}
            />
          ) : (
            <a href={item.path} />
          )
        }>
        <Icon />
        <span>{item.label}</span>
      </SidebarMenuButton>
    </SidebarMenuItem>
  );
}
