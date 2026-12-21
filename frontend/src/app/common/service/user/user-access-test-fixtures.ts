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

import { TemplateRef, Type, ViewContainerRef } from "@angular/core";
import { ComponentFixture, TestBed } from "@angular/core/testing";
import { NZ_MODAL_DATA } from "ng-zorro-antd/modal";
import { Router } from "@angular/router";
import { UserService } from "./user.service";
import { StubUserService } from "./stub-user.service";
import { commonTestProviders } from "../../testing/test-utils";

export function setupUserGuardTest<T>(guardType: Type<T>) {
  const routerSpy = { navigate: vi.fn() };
  TestBed.configureTestingModule({
    providers: [
      guardType,
      { provide: UserService, useClass: StubUserService },
      { provide: Router, useValue: routerSpy },
      ...commonTestProviders,
    ],
  });
  return {
    guard: TestBed.inject(guardType),
    userService: TestBed.inject(UserService) as unknown as StubUserService,
    routerSpy,
  };
}

export function modalFixtureFor<T extends { data: unknown }>(component: Type<T>) {
  return async (data: T["data"] | undefined): Promise<ComponentFixture<T>> => {
    await TestBed.configureTestingModule({
      imports: [component],
      providers: [{ provide: NZ_MODAL_DATA, useValue: data }, ...commonTestProviders],
    }).compileComponents();
    return TestBed.createComponent(component);
  };
}

/**
 * `modalTitle` is an <ng-template> handed to nz-modal as its title, so nothing renders it during a plain
 * component render: instantiate it explicitly, then check its label and the Texera logo.
 */
export function expectRequestModalTitle<T extends { modalTitle: TemplateRef<unknown> }>(
  fixture: ComponentFixture<T>,
  cssPrefix: string,
  title: string
): void {
  fixture.detectChanges();
  const view = fixture.debugElement.injector
    .get(ViewContainerRef)
    .createEmbeddedView(fixture.componentInstance.modalTitle);
  view.detectChanges();

  const root: HTMLElement = view.rootNodes.find((node: HTMLElement) => node.classList?.contains(cssPrefix + "-title"));
  expect(root).toBeTruthy();
  expect(root.querySelector("span")?.textContent?.trim()).toBe(title);
  const logo = root.querySelector("img." + cssPrefix + "-logo") as HTMLImageElement;
  expect(logo.getAttribute("src")).toBe("assets/logos/full_logo_small.png");
  expect(logo.getAttribute("alt")).toBe("Texera logo");
}

/** Types `text` into `field` the way a user would. */
export function typeIntoRequestField(field: HTMLInputElement | HTMLTextAreaElement, text: string): void {
  field.value = text;
  field.dispatchEvent(new Event("input"));
}
