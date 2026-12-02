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
import { Subject } from "rxjs";

import { VisualizationFrameContentComponent } from "./visualization-frame-content.component";
import { WorkflowResultService } from "../../service/workflow-result/workflow-result.service";

describe("VisualizationFrameContentComponent", () => {
  let fixture: ComponentFixture<VisualizationFrameContentComponent>;
  let snapshotProvider: () => unknown[] | undefined;

  function makeResultSnapshot(html: string): unknown[] {
    return [{ "html-content": html }];
  }

  beforeEach(() => {
    snapshotProvider = () => undefined;

    const workflowResultServiceSpy = {
      getResultUpdateStream: vi.fn().mockReturnValue(new Subject().asObservable()),
      getResultService: vi.fn().mockReturnValue({ getCurrentResultSnapshot: () => snapshotProvider() }),
    };

    TestBed.configureTestingModule({
      imports: [VisualizationFrameContentComponent],
      providers: [{ provide: WorkflowResultService, useValue: workflowResultServiceSpy }],
    });
  });

  function buildComponent(operatorId: string | undefined): void {
    fixture = TestBed.createComponent(VisualizationFrameContentComponent);
    fixture.componentInstance.operatorId = operatorId;
    fixture.detectChanges();
  }

  function renderedSrcdoc(): string {
    return (fixture.nativeElement.querySelector("iframe") as HTMLIFrameElement).getAttribute("srcdoc")!;
  }

  // The iframe reads script text raw, so an escaped "&gt;" would break the script.
  it("keeps <, > and & inside an inline script as written", () => {
    const script = 'if (a > b && b < a) { label = "R&D"; }';
    snapshotProvider = () => makeResultSnapshot(`<html><body><div>chart</div><script>${script}</script></body></html>`);

    buildComponent("op-1");

    expect(renderedSrcdoc()).toContain(`<script>${script}</script>`);
  });

  // Style text is raw too: an escaped "&gt;" would turn a child combinator into an invalid rule.
  it("keeps > inside an inline style as written", () => {
    const css = "div > span { color: red; }";
    snapshotProvider = () =>
      makeResultSnapshot(`<html><head><style>${css}</style></head><body><div>chart</div></body></html>`);

    buildComponent("op-1");

    expect(renderedSrcdoc()).toContain(`<style>${css}</style>`);
  });

  // Elsewhere escapes must survive, or a literal "<b>" in a result would turn into markup.
  it("keeps <, > and & escaped in text outside a script", () => {
    snapshotProvider = () => makeResultSnapshot("<html><body><div>a &lt;b&gt; &amp; c</div></body></html>");

    buildComponent("op-1");

    const srcdoc = renderedSrcdoc();
    expect(srcdoc).toContain("a &lt;b&gt; &amp; c");
    expect(new DOMParser().parseFromString(srcdoc, "text/html").body.querySelector("b")).toBeNull();
  });

  it("still sizes the page and its first div to the frame", () => {
    snapshotProvider = () => makeResultSnapshot("<html><body><div>chart</div></body></html>");

    buildComponent("op-1");

    const doc = new DOMParser().parseFromString(renderedSrcdoc(), "text/html");
    expect(doc.documentElement.style.height).toBe("100%");
    expect(doc.body.style.height).toBe("95%");
    expect(doc.body.querySelector("div")!.style.height).toBe("100%");
  });

  it("keeps the result's doctype, and adds none when it has none", () => {
    snapshotProvider = () => makeResultSnapshot("<!DOCTYPE html><html><body><div>chart</div></body></html>");
    buildComponent("op-1");
    expect(renderedSrcdoc().toLowerCase().startsWith("<!doctype html>")).toBe(true);

    snapshotProvider = () => makeResultSnapshot("<html><body><div>chart</div></body></html>");
    buildComponent("op-1");
    expect(renderedSrcdoc().toLowerCase()).not.toContain("<!doctype");
  });
});
