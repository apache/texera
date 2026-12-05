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

import { ComponentFixture, TestBed } from "@angular/core/testing";
import { DashboardComponent } from "./dashboard.component";
import { ChangeDetectorRef, EventEmitter, NgZone } from "@angular/core";
import { By } from "@angular/platform-browser";
import { EMPTY, of, throwError } from "rxjs";

import { UserService } from "../../common/service/user/user.service";
import { FlarumService } from "../service/user/flarum/flarum.service";
import { SocialAuthService } from "@abacritt/angularx-social-login";
import { AdminSettingsService } from "../service/admin/settings/admin-settings.service";
import {
  ActivatedRoute,
  ActivatedRouteSnapshot,
  convertToParamMap,
  Data,
  NavigationEnd,
  Params,
  Router,
  RouterLink,
  UrlSegment,
} from "@angular/router";
import type { Mock } from "vitest";
import { HttpClientTestingModule } from "@angular/common/http/testing";
import { commonTestProviders } from "../../common/testing/test-utils";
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
  USER_DISCUSSION,
  USER_QUOTA,
  USER_WAREHOUSE,
  USER_WORKFLOW,
} from "../../app-routing.constant";

describe("DashboardComponent", () => {
  let component: DashboardComponent;
  let fixture: ComponentFixture<DashboardComponent>;

  let userServiceMock: Partial<UserService>;
  let routerMock: Partial<Router>;
  let flarumServiceMock: Partial<FlarumService>;
  let cdrMock: Partial<ChangeDetectorRef>;
  let ngZoneMock: Partial<NgZone>;
  let socialAuthServiceMock: Partial<SocialAuthService>;
  let adminSettingsServiceMock: Partial<AdminSettingsService>;
  let activatedRouteMock: Partial<ActivatedRoute>;

  const activatedRouteSnapshotMock: Partial<ActivatedRouteSnapshot> = {
    queryParams: {},
    url: [] as UrlSegment[],
    params: {} as Params,
    fragment: null,
    data: {} as Data,
    paramMap: convertToParamMap({}),
    queryParamMap: convertToParamMap({}),
    outlet: "",
    routeConfig: null,
    root: null as any,
    parent: null as any,
    firstChild: null as any,
    children: [],
    pathFromRoot: [],
  };

  beforeEach(async () => {
    userServiceMock = {
      isAdmin: vi.fn().mockReturnValue(false),
      isLogin: vi.fn().mockReturnValue(false),
      userChanged: vi.fn().mockReturnValue(of(null)),
      getCurrentUser: vi.fn().mockReturnValue(undefined),
    };

    routerMock = {
      events: of(new NavigationEnd(1, "/", "/")),
      url: "/",
      navigateByUrl: vi.fn(),
    };

    flarumServiceMock = {
      auth: vi.fn().mockReturnValue(of({ token: "dummyToken" })),
      register: vi.fn().mockReturnValue(of(null)),
    };

    cdrMock = {
      detectChanges: vi.fn(),
    };

    ngZoneMock = {
      hasPendingMicrotasks: false,
      hasPendingMacrotasks: false,
      onUnstable: new EventEmitter<any>(),
      onMicrotaskEmpty: new EventEmitter<any>(),
      onStable: new EventEmitter<any>(),
      onError: new EventEmitter<any>(),
      run: (fn: () => any) => fn(),
      runGuarded: (fn: () => any) => fn(),
      runOutsideAngular: (fn: () => any) => fn(),
      runTask: (fn: () => any) => fn(),
    };

    socialAuthServiceMock = {
      authState: EMPTY,
      // GoogleSigninButtonDirective subscribes to initState in its constructor;
      // EMPTY keeps the subscription open without triggering google.accounts.id.renderButton.
      initState: EMPTY,
    };

    adminSettingsServiceMock = {
      getPublicSetting: vi.fn().mockReturnValue(EMPTY),
    };

    activatedRouteMock = {
      snapshot: activatedRouteSnapshotMock as ActivatedRouteSnapshot,
    };

    await TestBed.configureTestingModule({
      imports: [DashboardComponent, HttpClientTestingModule],
      providers: [
        { provide: UserService, useValue: userServiceMock },
        { provide: Router, useValue: routerMock },
        { provide: FlarumService, useValue: flarumServiceMock },
        { provide: ChangeDetectorRef, useValue: cdrMock },
        { provide: NgZone, useValue: ngZoneMock },
        { provide: SocialAuthService, useValue: socialAuthServiceMock },
        { provide: AdminSettingsService, useValue: adminSettingsServiceMock },
        { provide: ActivatedRoute, useValue: activatedRouteMock },
        ...commonTestProviders,
      ],
    }).compileComponents();
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(DashboardComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it("should create the component", () => {
    expect(component).toBeTruthy();
  });

  // Sign-in moved to the dedicated /login page, so the shell offers a link to it rather than
  // rendering a provider button of its own.
  it("should render a sign-in link, not a provider button, when the user is NOT logged in", () => {
    (userServiceMock.isLogin as Mock).mockReturnValue(false);
    component.isLogin = false;
    fixture.detectChanges();

    expect(fixture.debugElement.query(By.css("asl-google-signin-button"))).toBeNull();
    expect(fixture.debugElement.query(By.css(".nav-login-link"))).toBeTruthy();
  });

  it("should not render the sign-in link when the user IS logged in", () => {
    (userServiceMock.isLogin as Mock).mockReturnValue(true);
    component.isLogin = true;
    fixture.detectChanges();

    expect(fixture.debugElement.query(By.css(".nav-login-link"))).toBeNull();
  });

  it("should render the powered-by attribution when attributionEnabled is true", () => {
    TestBed.inject(GuiConfigService).env.attributionEnabled = true;
    fixture.detectChanges();

    expect(fixture.debugElement.query(By.css("#powered-by"))).toBeTruthy();
  });

  describe("forumLogin", () => {
    const clearForumCookie = () =>
      (document.cookie = "flarum_remember=; expires=Thu, 01 Jan 1970 00:00:00 GMT; path=/");

    beforeEach(() => {
      clearForumCookie();
      (userServiceMock.isLogin as Mock).mockReturnValue(true);
      component.isLogin = true;
      component.displayForum = true;
      (flarumServiceMock.auth as Mock).mockClear();
      (flarumServiceMock.register as Mock).mockClear();
    });

    afterEach(() => clearForumCookie());

    it("stores the flarum_remember cookie on successful auth and does not register", () => {
      (flarumServiceMock.auth as Mock).mockReturnValue(of({ token: "tok123" }));

      component.forumLogin();

      expect(document.cookie).toContain("flarum_remember=tok123");
      expect(flarumServiceMock.register).not.toHaveBeenCalled();
    });

    it("hides the forum and does not register when auth fails with 404/500", () => {
      (flarumServiceMock.auth as Mock).mockReturnValue(throwError(() => ({ status: 404 })));

      component.forumLogin();

      expect(component.displayForum).toBe(false);
      expect(flarumServiceMock.register).not.toHaveBeenCalled();
    });

    it("registers at most once and stops when auth keeps failing (no infinite loop)", () => {
      (flarumServiceMock.auth as Mock).mockReturnValue(throwError(() => ({ status: 401 })));
      (flarumServiceMock.register as Mock).mockReturnValue(of(null));

      component.forumLogin();

      // auth -> register -> auth -> stop: register fires once, auth twice, then it terminates.
      expect(flarumServiceMock.register).toHaveBeenCalledTimes(1);
      expect(flarumServiceMock.auth).toHaveBeenCalledTimes(2);
      expect(component.displayForum).toBe(false);
    });

    it("hides the forum when registration fails", () => {
      (flarumServiceMock.auth as Mock).mockReturnValue(throwError(() => ({ status: 401 })));
      (flarumServiceMock.register as Mock).mockReturnValue(throwError(() => ({ status: 500 })));

      component.forumLogin();

      expect(flarumServiceMock.register).toHaveBeenCalledTimes(1);
      expect(component.displayForum).toBe(false);
    });

    it("does nothing when a flarum_remember cookie is already present", () => {
      document.cookie = "flarum_remember=existing;path=/";

      component.forumLogin();

      expect(flarumServiceMock.auth).not.toHaveBeenCalled();
      expect(flarumServiceMock.register).not.toHaveBeenCalled();
    });
  });

  it("should hide the navbar on workflow workspace routes", () => {
    expect(component.isNavbarEnabled("/user/workflow/42")).toBe(false);
    expect(component.isNavbarEnabled("/user/workflow")).toBe(true);
  });

  it("exposes route constants without the legacy /dashboard prefix", () => {
    expect(USER_WORKFLOW).toBe("/user/workflow");
    expect(USER_DATASET).toBe("/user/dataset");
    expect(USER_COMPUTING_UNIT).toBe("/user/compute");
    expect(USER_WAREHOUSE).toBe("/user/warehouse");
    expect(USER_QUOTA).toBe("/user/quota");
    expect(USER_DISCUSSION).toBe("/user/discussion");
    expect(ADMIN_USER).toBe("/admin/user");
    expect(ADMIN_EXECUTION).toBe("/admin/execution");
    expect(ADMIN_COMPUTING_UNIT).toBe("/admin/compute");
    expect(ADMIN_GMAIL).toBe("/admin/gmail");
    expect(ADMIN_SETTINGS).toBe("/admin/settings");
    expect(ADMIN_CU_IMAGE).toBe("/admin/cu-image");
    expect(ABOUT).toBe("/about");
  });

  it("renders every sidebar tab's routerLink when fully enabled", () => {
    (userServiceMock.isLogin as Mock).mockReturnValue(true);
    component.isLogin = true;
    component.isAdmin = true;
    component.sidebarTabs = {
      hub_enabled: false,
      home_enabled: true,
      workflow_enabled: true,
      dataset_enabled: true,
      model_enabled: true,
      your_work_enabled: true,
      workflows_enabled: true,
      datasets_enabled: true,
      models_enabled: true,
      compute_enabled: true,
      quota_enabled: true,
      forum_enabled: true,
      about_enabled: true,
    };
    fixture.detectChanges();

    // 7 "Your Work" links (incl. Python Venvs and Models) + 6 admin links (incl. Computing Units
    // and CU Images) + 1 about link + 1 feedback link = 15
    expect(fixture.debugElement.queryAll(By.directive(RouterLink)).length).toBe(15);
  });

  const menuItemByLabel = (label: string) =>
    fixture.debugElement
      .queryAll(By.css("li[nz-menu-item]"))
      .find(de => (de.nativeElement.textContent || "").trim() === label);

  it("shows the Computing Units item to admins only", () => {
    (userServiceMock.isLogin as Mock).mockReturnValue(true);
    component.isLogin = true;

    component.isAdmin = false;
    fixture.detectChanges();
    expect(menuItemByLabel("Computing Units")).toBeUndefined();

    component.isAdmin = true;
    fixture.detectChanges();
    expect(menuItemByLabel("Computing Units")).toBeTruthy();
  });

  describe("warehouse tab gating (#6933)", () => {
    beforeEach(() => {
      (userServiceMock.isLogin as Mock).mockReturnValue(true);
      component.isLogin = true;
      component.sidebarTabs = { ...component.sidebarTabs, your_work_enabled: true };
    });

    it("shows the Warehouses item only while the deployment's config enables the feature", () => {
      TestBed.inject(GuiConfigService).env.warehouseEnabled = false;
      fixture.detectChanges();
      expect(menuItemByLabel("Warehouses")).toBeUndefined();

      TestBed.inject(GuiConfigService).env.warehouseEnabled = true;
      fixture.detectChanges();
      expect(menuItemByLabel("Warehouses")).toBeTruthy();
    });
  });

  // `componentInstance` is the `NzMenuItemComponent`; its `nzMatchRouter` input decides whether the item is
  // highlighted on its active route.
  describe("sidebar active-route highlighting (#3490)", () => {
    const fullSidebarTabs = {
      hub_enabled: false,
      home_enabled: true,
      workflow_enabled: true,
      dataset_enabled: true,
      model_enabled: true,
      your_work_enabled: true,
      workflows_enabled: true,
      datasets_enabled: true,
      models_enabled: true,
      compute_enabled: true,
      quota_enabled: true,
      forum_enabled: true,
      about_enabled: true,
    };

    beforeEach(() => {
      (userServiceMock.isLogin as Mock).mockReturnValue(true);
      component.isLogin = true;
      component.isAdmin = true;
      component.sidebarTabs = fullSidebarTabs;
      fixture.detectChanges();
    });

    it("enables nzMatchRouter on the About item so it highlights when active", () => {
      const about = menuItemByLabel("About");
      expect(about).toBeTruthy();
      expect(about!.componentInstance.nzMatchRouter).toBe(true);
    });

    it("enables nzMatchRouter on the Feedback item so it highlights when active", () => {
      const feedback = menuItemByLabel("Feedback");
      expect(feedback).toBeTruthy();
      expect(feedback!.componentInstance.nzMatchRouter).toBe(true);
    });

    it("(reference) Your Work items already enable nzMatchRouter", () => {
      const quota = menuItemByLabel("Quota");
      expect(quota).toBeTruthy();
      expect(quota!.componentInstance.nzMatchRouter).toBe(true);
    });
  });

  describe("public settings consumption", () => {
    it("applies logo, mini logo, and favicon from the public settings", () => {
      const favicon = document.createElement("link");
      favicon.setAttribute("rel", "icon");
      document.head.appendChild(favicon);
      const values: Record<string, string> = {
        logo: "custom-logo.png",
        mini_logo: "custom-mini.png",
        favicon: "custom-fav.ico",
      };
      (adminSettingsServiceMock.getPublicSetting as Mock).mockImplementation((key: string) => of(values[key] ?? null));

      component.loadLogos();

      expect(component.logo).toBe("custom-logo.png");
      expect(component.miniLogo).toBe("custom-mini.png");
      expect(favicon.href).toContain("custom-fav.ico");
      favicon.remove();
    });

    it("keeps the default branding when the settings are missing or the fetch fails", () => {
      component.logo = "";
      component.miniLogo = "";
      (adminSettingsServiceMock.getPublicSetting as Mock).mockReturnValue(of(null));
      component.loadLogos();
      expect(component.logo).toBe("");
      expect(component.miniLogo).toBe("");

      (adminSettingsServiceMock.getPublicSetting as Mock).mockReturnValue(throwError(() => new Error("401")));
      expect(() => component.loadLogos()).not.toThrow();
      expect(component.logo).toBe("");
    });

    it("toggles sidebar tabs from the public settings and treats missing keys as disabled", () => {
      (adminSettingsServiceMock.getPublicSetting as Mock).mockImplementation((key: string) =>
        of(key === "hub_enabled" ? "true" : key === "about_enabled" ? "false" : null)
      );

      component.loadTabs();

      expect(component.sidebarTabs.hub_enabled).toBe(true);
      expect(component.sidebarTabs.about_enabled).toBe(false);
      expect(component.sidebarTabs.forum_enabled).toBe(false);
    });

    it("leaves tabs unchanged when the settings fetch fails", () => {
      component.sidebarTabs.hub_enabled = true;
      (adminSettingsServiceMock.getPublicSetting as Mock).mockReturnValue(throwError(() => new Error("500")));

      expect(() => component.loadTabs()).not.toThrow();
      expect(component.sidebarTabs.hub_enabled).toBe(true);
    });

    it("hides every tab until the settings load (no hardcoded default copy)", () => {
      // The default mock returns EMPTY, so loadTabs never overrides. The
      // frontend keeps no copy of the default.conf tab defaults: every tab
      // starts false so an unfetched or failed load shows no tabs, and the
      // backend /config/settings/public is the single source of the real values.
      expect(Object.values(component.sidebarTabs).every(enabled => enabled === false)).toBe(true);
    });

    // Regression tests for apache/texera#9659: `index.html` ships versioned
    // `apple-touch-icon`, 32x32 and 16x16 `icon`, and `manifest` links, while
    // `common/config/src/main/resources/default.conf` sets `gui.logo.favicon`
    // to the unversioned `"assets/logos/favicon-32x32.png"`.
    describe("favicon link updates (#9659)", () => {
      let addedLinks: HTMLLinkElement[];

      const appendHeadLink = (rel: string, href: string, sizes?: string): HTMLLinkElement => {
        const link = document.createElement("link");
        link.setAttribute("rel", rel);
        link.setAttribute("href", href);
        if (sizes) {
          link.setAttribute("sizes", sizes);
        }
        document.head.appendChild(link);
        addedLinks.push(link);
        return link;
      };

      const seedIndexHtmlLinks = () => ({
        appleTouchIcon: appendHeadLink("apple-touch-icon", "assets/logos/apple-touch-icon.png?v=2", "180x180"),
        icon32: appendHeadLink("icon", "assets/logos/favicon-32x32.png?v=2", "32x32"),
        icon16: appendHeadLink("icon", "assets/logos/favicon-16x16.png?v=2", "16x16"),
        manifest: appendHeadLink("manifest", "assets/logos/site.webmanifest?v=2"),
      });

      const mockFaviconSetting = (value: string | null) => {
        (adminSettingsServiceMock.getPublicSetting as Mock).mockImplementation((key: string) =>
          of(key === "favicon" ? value : null)
        );
      };

      beforeEach(() => {
        addedLinks = [];
      });

      afterEach(() => {
        addedLinks.forEach(link => link.remove());
      });

      it("updates only link[rel='icon'] for a custom favicon, leaving apple-touch-icon and manifest untouched", () => {
        // Expected per #9659: custom favicon (as uploaded via AdminSettingsComponent
        // FileReader.readAsDataURL) replaces only `link[rel='icon']`, not
        // `link[rel='apple-touch-icon']` or `link[rel='manifest']`.
        const { appleTouchIcon, icon32, icon16, manifest } = seedIndexHtmlLinks();
        const customFavicon = "data:image/png;base64,iVBORw0KGgo=";
        mockFaviconSetting(customFavicon);

        component.loadLogos();

        expect(icon32.getAttribute("href")).toBe(customFavicon);
        expect(icon16.getAttribute("href")).toBe(customFavicon);
        expect(appleTouchIcon.getAttribute("href")).toBe("assets/logos/apple-touch-icon.png?v=2");
        expect(manifest.getAttribute("href")).toBe("assets/logos/site.webmanifest?v=2");
      });

      it("skips rewriting icon links when the setting matches the shipped default icon", () => {
        // Expected per #9659 and default.conf (`gui.logo.favicon = "assets/logos/favicon-32x32.png"`):
        // when the setting matches an existing shipped icon (unversioned, with a
        // leading slash, or exact versioned match), keep `?v=2` and the 16x16 icon intact.
        const { appleTouchIcon, icon32, icon16, manifest } = seedIndexHtmlLinks();

        for (const defaultValue of [
          "assets/logos/favicon-32x32.png",
          "/assets/logos/favicon-32x32.png",
          "assets/logos/favicon-32x32.png?v=2",
        ]) {
          mockFaviconSetting(defaultValue);
          component.loadLogos();

          expect(icon32.getAttribute("href")).toBe("assets/logos/favicon-32x32.png?v=2");
          expect(icon16.getAttribute("href")).toBe("assets/logos/favicon-16x16.png?v=2");
          expect(appleTouchIcon.getAttribute("href")).toBe("assets/logos/apple-touch-icon.png?v=2");
          expect(manifest.getAttribute("href")).toBe("assets/logos/site.webmanifest?v=2");
        }
      });

      it("updates link[rel='icon'] when the setting carries an explicit new query string", () => {
        // Expected: an explicit version bump (e.g. via GUI_LOGO_FAVICON) differs
        // from index.html's `?v=2` and should not be skipped as an unversioned default.
        const { appleTouchIcon, icon32, icon16 } = seedIndexHtmlLinks();
        mockFaviconSetting("assets/logos/favicon-32x32.png?v=3");

        component.loadLogos();

        expect(icon32.getAttribute("href")).toBe("assets/logos/favicon-32x32.png?v=3");
        expect(icon16.getAttribute("href")).toBe("assets/logos/favicon-32x32.png?v=3");
        expect(appleTouchIcon.getAttribute("href")).toBe("assets/logos/apple-touch-icon.png?v=2");
      });

      it("updates link[rel='icon'] for a cross-origin URL even if the pathname matches", () => {
        // Expected: a different origin points to an external asset rather than
        // the shipped icon and must still update `link[rel='icon']`.
        const { appleTouchIcon, icon32, icon16 } = seedIndexHtmlLinks();
        const externalFavicon = "https://cdn.example.com/assets/logos/favicon-32x32.png";
        mockFaviconSetting(externalFavicon);

        component.loadLogos();

        expect(icon32.getAttribute("href")).toBe(externalFavicon);
        expect(icon16.getAttribute("href")).toBe(externalFavicon);
        expect(appleTouchIcon.getAttribute("href")).toBe("assets/logos/apple-touch-icon.png?v=2");
      });

      it("updates link[rel='icon'] when the setting includes a URL hash fragment", () => {
        // Expected: an explicit fragment differs from the unversioned default path
        // and must not be treated as a no-op match.
        const { appleTouchIcon, icon32, icon16 } = seedIndexHtmlLinks();
        const hashedFavicon = "assets/logos/favicon-32x32.png#custom";
        mockFaviconSetting(hashedFavicon);

        component.loadLogos();

        expect(icon32.getAttribute("href")).toBe(hashedFavicon);
        expect(icon16.getAttribute("href")).toBe(hashedFavicon);
        expect(appleTouchIcon.getAttribute("href")).toBe("assets/logos/apple-touch-icon.png?v=2");
      });

      it("falls back to updating link[rel='icon'] without throwing on a malformed URL", () => {
        // Expected: malformed URL input hits the catch fallback instead of
        // aborting `loadLogos()` while still scoping writes to `link[rel='icon']`.
        const { appleTouchIcon, icon32, icon16 } = seedIndexHtmlLinks();
        const malformedFavicon = "http://[invalid";
        mockFaviconSetting(malformedFavicon);

        expect(() => component.loadLogos()).not.toThrow();

        expect(icon32.getAttribute("href")).toBe(malformedFavicon);
        expect(icon16.getAttribute("href")).toBe(malformedFavicon);
        expect(appleTouchIcon.getAttribute("href")).toBe("assets/logos/apple-touch-icon.png?v=2");
      });

      it("restores the default path if icon links currently hold a custom favicon", () => {
        // Expected: matching against the current DOM links avoids getting stuck on
        // a previously applied custom favicon if settings revert without a reload.
        const { appleTouchIcon, icon32, icon16 } = seedIndexHtmlLinks();
        mockFaviconSetting("data:image/png;base64,iVBORw0KGgo=");
        component.loadLogos();

        mockFaviconSetting("assets/logos/favicon-32x32.png");
        component.loadLogos();

        expect(icon32.getAttribute("href")).toBe("assets/logos/favicon-32x32.png");
        expect(icon16.getAttribute("href")).toBe("assets/logos/favicon-32x32.png");
        expect(appleTouchIcon.getAttribute("href")).toBe("assets/logos/apple-touch-icon.png?v=2");
      });
    });
  });
});
