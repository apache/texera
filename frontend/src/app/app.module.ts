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

import { DatePipe, registerLocaleData } from "@angular/common";
import { HTTP_INTERCEPTORS, HttpClientModule } from "@angular/common/http";
import en from "@angular/common/locales/en";
import { APP_INITIALIZER, APP_BOOTSTRAP_LISTENER, ErrorHandler, NgModule } from "@angular/core";
import { BrowserModule } from "@angular/platform-browser";
import { BrowserAnimationsModule } from "@angular/platform-browser/animations";
import { FormlyModule } from "@ngx-formly/core";
import { NzButtonModule } from "ng-zorro-antd/button";
import { NzDropDownModule } from "ng-zorro-antd/dropdown";
import { AppRoutingModule } from "./app-routing.module";
import { AppComponent } from "./app.component";
import { TEXERA_FORMLY_CONFIG } from "./common/formly/formly-config";
import { UserService } from "./common/service/user/user.service";
import { GuiConfigService } from "./common/service/gui-config.service";
import { GlobalErrorHandler } from "./common/service/global-error-handler/global-error-handler.service";
import { BlobErrorHttpInterceptor } from "./common/service/blob-error-http-interceptor.service";
import { UnauthorizedHttpInterceptor } from "./common/service/unauthorized-http-interceptor.service";
import { JwtModule } from "@auth0/angular-jwt";
import { AuthService } from "./common/service/user/auth.service";
import { AdminGuardService } from "./dashboard/service/admin/guard/admin-guard.service";
import { AuthGuardService } from "./common/service/user/auth-guard.service";
import { MarkdownModule } from "ngx-markdown";
import { DragDropModule } from "@angular/cdk/drag-drop";
import { FormlyNgZorroAntdModule } from "@ngx-formly/ng-zorro-antd";
import { NzModalModule } from "ng-zorro-antd/modal";
import { OverlayModule } from "@angular/cdk/overlay";
import { FOLLOW_OR_CLOSE_SCROLL_STRATEGY_PROVIDER } from "./common/overlay/follow-or-close-scroll-strategy";
import { en_US, provideNzI18n } from "ng-zorro-antd/i18n";
import { GoogleAuthService } from "./common/service/user/google-auth.service";
import { GoogleLoginProvider, SocialAuthServiceConfig, SocialLoginModule } from "@abacritt/angularx-social-login";
import { catchError, firstValueFrom, lastValueFrom, of } from "rxjs";
import { JupyterPanelService } from "./workspace/service/jupyter-panel/jupyter-panel.service";

registerLocaleData(en);

@NgModule({
  declarations: [AppComponent],
  imports: [
    BrowserModule,
    AppRoutingModule,
    HttpClientModule,
    JwtModule.forRoot({
      config: {
        tokenGetter: AuthService.getAccessToken,
        skipWhenExpired: true,
        throwNoTokenError: false,
        // The React frontend has its own copy of the two api/config addresses, which must match: anonymousPaths in
        // frontend-react/src/lib/api.ts.
        disallowedRoutes: ["forum/api/users", "api/config/pre-login", "api/config/settings/public"],
      },
    }),
    BrowserAnimationsModule,
    FormlyModule.forRoot(TEXERA_FORMLY_CONFIG),
    FormlyNgZorroAntdModule,
    OverlayModule,
    NzDropDownModule,
    NzButtonModule,
    NzModalModule,
    MarkdownModule.forRoot(),
    DragDropModule,
    SocialLoginModule,
  ],
  providers: [
    { provide: ErrorHandler, useClass: GlobalErrorHandler },
    FOLLOW_OR_CLOSE_SCROLL_STRATEGY_PROVIDER,
    provideNzI18n(en_US),
    AuthGuardService,
    AdminGuardService,
    DatePipe,
    {
      provide: HTTP_INTERCEPTORS,
      useClass: BlobErrorHttpInterceptor,
      multi: true,
    },
    {
      provide: HTTP_INTERCEPTORS,
      useClass: UnauthorizedHttpInterceptor,
      multi: true,
    },
    {
      provide: "SocialAuthServiceConfig",
      useFactory: (googleAuthService: GoogleAuthService, userService: UserService) => {
        return lastValueFrom(googleAuthService.getClientId()).then(clientId => ({
          providers: [
            {
              id: GoogleLoginProvider.PROVIDER_ID,
              provider: new GoogleLoginProvider(clientId, { oneTapEnabled: !userService.isLogin() }),
            },
          ],
        })) as Promise<SocialAuthServiceConfig>;
      },
      deps: [GoogleAuthService, UserService],
    },
    {
      provide: APP_INITIALIZER,
      useFactory: (configService: GuiConfigService) => () =>
        firstValueFrom(
          configService.load().pipe(
            catchError((err: unknown) => {
              console.error("Failed to load GUI config during app init:", err);
              // swallow error so the app can still bootstrap; app.component.ts will show the error message as HTML.
              return of(null);
            })
          )
        ),
      deps: [GuiConfigService],
      multi: true,
    },
    {
      provide: APP_BOOTSTRAP_LISTENER,
      useFactory: (jupyterPanelService: JupyterPanelService) => () => jupyterPanelService.init(),
      deps: [JupyterPanelService],
      multi: true,
    },
  ],
  bootstrap: [AppComponent],
})
export class AppModule {}
