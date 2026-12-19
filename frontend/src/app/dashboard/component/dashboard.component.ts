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

import { Component, NgZone, OnInit, ViewChild } from "@angular/core";
import { UserService } from "../../common/service/user/user.service";
import { UntilDestroy, untilDestroyed } from "@ngneat/until-destroy";
import { FlarumService } from "../service/user/flarum/flarum.service";
import { HttpErrorResponse } from "@angular/common/http";
import { ActivatedRoute, NavigationEnd, Router, RouterLink, RouterOutlet } from "@angular/router";
import { HubComponent } from "../../hub/component/hub.component";
import { AdminSettingsService } from "../service/admin/settings/admin-settings.service";
import { GuiConfigService } from "../../common/service/gui-config.service";

import {
  ABOUT,
  ADMIN_COMPUTING_UNIT,
  ADMIN_EXECUTION,
  ADMIN_GMAIL,
  ADMIN_SETTINGS,
  ADMIN_CU_IMAGE,
  ADMIN_USER,
  USER_COMPUTING_UNIT,
  USER_DATASET,
  USER_MODEL,
  USER_DISCUSSION,
  USER_PYTHON_VENV,
  USER_QUOTA,
  USER_WAREHOUSE,
  USER_WORKFLOW,
  USER_FEEDBACK,
  LOGIN,
} from "../../app-routing.constant";
import { Version } from "../../../environments/version";
import { SidebarTabs } from "../../common/type/gui-config";
import { User } from "../../common/type/user";
import { Role } from "../../common/type/user";
import { NzLayoutComponent, NzSiderComponent, NzContentComponent } from "ng-zorro-antd/layout";
import { NzMenuDirective, NzSubMenuComponent, NzMenuItemComponent } from "ng-zorro-antd/menu";
import { NgIf } from "@angular/common";
import { ɵNzTransitionPatchDirective } from "ng-zorro-antd/core/transition-patch";
import { NzTooltipDirective } from "ng-zorro-antd/tooltip";
import { NzIconDirective } from "ng-zorro-antd/icon";
import { NzButtonComponent } from "ng-zorro-antd/button";
import { SearchBarComponent } from "./user/search-bar/search-bar.component";
import { UserIconComponent } from "./user/user-icon/user-icon.component";
import { MODEL_ICON } from "../../common/icon/model-icon";

@Component({
  selector: "texera-dashboard",
  templateUrl: "dashboard.component.html",
  styleUrls: ["dashboard.component.scss"],
  imports: [
    NzLayoutComponent,
    NzSiderComponent,
    NzMenuDirective,
    NgIf,
    NzSubMenuComponent,
    ɵNzTransitionPatchDirective,
    HubComponent,
    NzMenuItemComponent,
    NzTooltipDirective,
    RouterLink,
    NzIconDirective,
    NzButtonComponent,
    SearchBarComponent,
    UserIconComponent,
    NzContentComponent,
    RouterOutlet,
  ],
})
@UntilDestroy()
export class DashboardComponent implements OnInit {
  @ViewChild(HubComponent) hubComponent!: HubComponent;

  isAdmin: boolean = this.userService.isAdmin();
  isLogin = this.userService.isLogin();
  public buildNumber: string = Version.buildNumber;
  displayForum: boolean = true;
  displayNavbar: boolean = true;
  isCollapsed: boolean = false;
  showLinks: boolean = false;
  logo: string = "";
  miniLogo: string = "";
  // Every tab starts hidden; loadTabs turns on the ones /config/settings/public
  // reports as enabled. The frontend keeps no copy of the default.conf gui.tabs
  // defaults, so an unfetched or failed load shows no tabs (each *ngIf sees
  // false) rather than a guessed set — the backend stays the single source.
  sidebarTabs: SidebarTabs = {
    hub_enabled: false,
    home_enabled: false,
    workflow_enabled: false,
    dataset_enabled: false,
    model_enabled: false,
    your_work_enabled: false,
    workflows_enabled: false,
    datasets_enabled: false,
    models_enabled: false,
    compute_enabled: false,
    quota_enabled: false,
    forum_enabled: false,
    about_enabled: false,
  };

  protected readonly LOGIN = LOGIN;
  protected readonly USER_WORKFLOW = USER_WORKFLOW;
  protected readonly USER_DATASET = USER_DATASET;
  protected readonly USER_MODEL = USER_MODEL;
  protected readonly MODEL_ICON = MODEL_ICON;
  protected readonly USER_COMPUTING_UNIT = USER_COMPUTING_UNIT;
  protected readonly USER_WAREHOUSE = USER_WAREHOUSE;
  protected readonly USER_PYTHON_VENV = USER_PYTHON_VENV;
  protected readonly USER_QUOTA = USER_QUOTA;
  protected readonly USER_DISCUSSION = USER_DISCUSSION;
  protected readonly USER_FEEDBACK = USER_FEEDBACK;
  protected readonly ADMIN_USER = ADMIN_USER;
  protected readonly ADMIN_GMAIL = ADMIN_GMAIL;
  protected readonly ADMIN_EXECUTION = ADMIN_EXECUTION;
  protected readonly ADMIN_COMPUTING_UNIT = ADMIN_COMPUTING_UNIT;
  protected readonly ADMIN_SETTINGS = ADMIN_SETTINGS;
  protected readonly ADMIN_CU_IMAGE = ADMIN_CU_IMAGE;
  protected readonly ABOUT = ABOUT;
  protected readonly String = String;

  constructor(
    private userService: UserService,
    private router: Router,
    private flarumService: FlarumService,
    private ngZone: NgZone,
    private route: ActivatedRoute,
    private adminSettingsService: AdminSettingsService,
    protected config: GuiConfigService
  ) {}

  ngOnInit(): void {
    this.isCollapsed = false;

    this.router.events.pipe(untilDestroyed(this)).subscribe(() => {
      this.checkRoute();
    });

    this.router.events.pipe(untilDestroyed(this)).subscribe(event => {
      if (event instanceof NavigationEnd) {
        this.checkRoute();
        this.showLinks = event.url.includes("about");
      }
    });

    this.userService
      .userChanged()
      .pipe(untilDestroyed(this))
      .subscribe(user => {
        this.ngZone.run(() => {
          this.isLogin = this.userService.isLogin();
          this.isAdmin = this.userService.isAdmin();
          this.forumLogin();
        });
      });

    this.loadLogos();

    this.loadTabs();
  }

  // A missing key or a failed settings fetch keeps the branding/tab defaults;
  // the error callbacks stop a single failed shared request from surfacing as
  // one unhandled RxJS error per subscription.
  loadLogos(): void {
    this.adminSettingsService
      .getPublicSetting("logo")
      .pipe(untilDestroyed(this))
      .subscribe({
        next: dataUri => {
          if (dataUri) {
            this.logo = dataUri;
          }
        },
        error: () => {},
      });

    this.adminSettingsService
      .getPublicSetting("mini_logo")
      .pipe(untilDestroyed(this))
      .subscribe({
        next: dataUri => {
          if (dataUri) {
            this.miniLogo = dataUri;
          }
        },
        error: () => {},
      });

    this.adminSettingsService
      .getPublicSetting("favicon")
      .pipe(untilDestroyed(this))
      .subscribe({
        next: dataUri => {
          if (dataUri) {
            this.applyFavicon(dataUri);
          }
        },
        error: () => {},
      });
  }

  // Rewrite only `rel="icon"` links so `apple-touch-icon` stays intact. Skip
  // the rewrite when an existing icon link already targets the same resource,
  // preserving the `?v=` query string and paired icon sizes shipped in
  // `index.html` when the setting is still at its default.
  private applyFavicon(faviconUrl: string): void {
    const iconLinks = Array.from(document.querySelectorAll<HTMLLinkElement>("link[rel='icon']"));
    if (iconLinks.some(link => this.matchesExistingIcon(link, faviconUrl))) {
      return;
    }
    iconLinks.forEach(link => {
      link.href = faviconUrl;
    });
  }

  private matchesExistingIcon(link: HTMLLinkElement, candidate: string): boolean {
    const existingHref = link.getAttribute("href");
    if (!existingHref) {
      return false;
    }
    try {
      const existing = new URL(existingHref, document.baseURI);
      const incoming = new URL(candidate, document.baseURI);
      if (existing.href === incoming.href) {
        return true;
      }
      const isHttp = incoming.protocol === "http:" || incoming.protocol === "https:";
      return (
        isHttp &&
        !incoming.search &&
        !incoming.hash &&
        existing.origin === incoming.origin &&
        existing.pathname === incoming.pathname
      );
    } catch {
      return false;
    }
  }

  loadTabs(): void {
    (Object.keys(this.sidebarTabs) as (keyof SidebarTabs)[]).forEach(tab => {
      this.adminSettingsService
        .getPublicSetting(tab)
        .pipe(untilDestroyed(this))
        .subscribe({
          next: value => {
            this.sidebarTabs[tab] = value === "true";
          },
          error: () => {},
        });
    });
  }

  forumLogin(attemptRegister: boolean = true) {
    if (!document.cookie.includes("flarum_remember") && this.isLogin) {
      this.flarumService
        .auth()
        .pipe(untilDestroyed(this))
        .subscribe({
          next: (response: any) => {
            document.cookie = `flarum_remember=${response.token};path=/`;
          },
          error: (err: unknown) => {
            // Stop retrying on a missing/broken forum service, or once we have
            // already attempted a registration, to avoid an infinite
            // auth -> register -> auth loop when auth keeps failing.
            if ([404, 500].includes((err as HttpErrorResponse).status) || !attemptRegister) {
              this.displayForum = false;
            } else {
              this.flarumService
                .register()
                .pipe(untilDestroyed(this))
                .subscribe({
                  next: () => this.forumLogin(false),
                  error: () => (this.displayForum = false),
                });
            }
          },
        });
    }
  }

  checkRoute() {
    const currentRoute = this.router.url;
    this.displayNavbar = this.isNavbarEnabled(currentRoute);
  }

  isNavbarEnabled(currentRoute: string) {
    // Hide navbar for workflow workspace pages (with numeric ID)
    if (currentRoute.match(/\/user\/workflow\/\d+/)) {
      return false;
    }
    return true;
  }

  handleCollapseChange(collapsed: boolean) {
    this.isCollapsed = collapsed;
    const resizeEvent = new Event("resize");
    const editor = document.getElementById("workflow-editor");
    if (editor) {
      setTimeout(() => {
        window.dispatchEvent(resizeEvent);
      }, 175);
    }
  }
}
