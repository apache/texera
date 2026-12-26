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

import { FormControl } from "@angular/forms";
import { PaginatedArrayComponent } from "./paginated-array.type";

// A component wired to a control holding `items`, as formly would pass it.
function make(items: unknown[]): PaginatedArrayComponent {
  const component = new PaginatedArrayComponent();
  component.field = {
    key: "typeCastingUnits",
    formControl: new FormControl(items),
    props: { label: "Casts", itemFieldArray: { type: "object" } },
  };
  component.ngOnInit();
  return component;
}

function rows(n: number): { v: number }[] {
  return Array.from({ length: n }, (_, i) => ({ v: i }));
}

describe("PaginatedArrayComponent", () => {
  it("splits a large array into pages of 20", () => {
    const component = make(rows(45));

    expect(component.totalRows).toBe(45);
    expect(component.pageCount).toBe(3);
    expect(component.rangeStart).toBe(1);
    expect(component.rangeEnd).toBe(20);
    expect(component.pageModel.items.length).toBe(20);
    expect(component.pageModel.items[0]).toEqual({ v: 0 });
  });

  it("keeps a small array on a single page", () => {
    const component = make(rows(5));

    expect(component.pageCount).toBe(1);
    expect(component.rangeEnd).toBe(5);
  });

  it("shows the next slice after moving a page forward", () => {
    const component = make(rows(45));

    component.nextPage();

    expect(component.pageIndex).toBe(1);
    expect(component.rangeStart).toBe(21);
    expect(component.rangeEnd).toBe(40);
    expect(component.pageModel.items[0]).toEqual({ v: 20 });
  });

  it("writes an edit on a later page back into the full array", () => {
    const component = make(rows(45));
    component.nextPage();
    const edited = component.pageModel.items.map(item => ({ ...(item as { v: number }) }));
    edited[0].v = 999;

    component.onPageModelChange({ items: edited });

    const full = component.formControl.value as { v: number }[];
    expect(full.length).toBe(45);
    expect(full[20].v).toBe(999);
    expect(full[0].v).toBe(0);
    expect(full[44].v).toBe(44);
  });

  it("does not touch the control on a no-op page emission", () => {
    const component = make(rows(30));
    const setValue = vi.spyOn(component.formControl, "setValue");

    component.onPageModelChange({ items: component.pageModel.items });

    expect(setValue).not.toHaveBeenCalled();
    expect((component.formControl.value as unknown[]).length).toBe(30);
  });

  it("splices a shorter page back without dropping other pages", () => {
    const component = make(rows(45));

    component.onPageModelChange({ items: [{ v: 0 }] });

    const full = component.formControl.value as { v: number }[];
    expect(full.length).toBe(26);
    expect(full[0].v).toBe(0);
    expect(full[1].v).toBe(20);
  });
});
