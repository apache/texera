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
import { inheritedParameterPermissions, parameterRowSources, remapParameterPermissions } from "./parameter-permissions";

describe("reopening a parent's list of predicates", () => {
  const price = (value: number) => ({ column: "price", condition: "<", value });
  const rules = { editable: ["/0/value"], add: [], remove: [""] };
  const defaults = [price(5), price(10)];

  it("keeps a matching locked predicate instead of treating it as an edit of a removed predicate", () => {
    const remaining = [price(10)];
    expect(parameterRowSources(defaults, remaining, rules, "")).toEqual([1]);
    expect(inheritedParameterPermissions(rules, defaults, remaining)).toEqual({ ...rules, editable: [] });
    expect(parameterRowSources(defaults, [price(0)], rules, "")).toEqual([0]);
    expect(parameterRowSources(defaults, [], rules, "")).toEqual([]);
  });

  it("only prefers a later exact match when the following predicates can still be bound in order", () => {
    const rows = [price(10), price(0)];
    expect(parameterRowSources([...defaults, price(0)], rows, rules, "")).toEqual([1, 2]);
    expect(parameterRowSources([price(5), price(0), price(10)], rows, rules, "")).toEqual([0, 1]);
    expect(parameterRowSources(defaults, [{ ...price(5), column: "cost" }], rules, "")).toEqual([undefined]);
  });

  it("does not transfer conflicting permissions from indistinguishable deleted rows", () => {
    const duplicates = [price(5), price(5)];
    const remaining = [price(5)];
    expect(inheritedParameterPermissions(rules, duplicates, remaining).editable).toEqual([]);
    const sameGrants = { ...rules, editable: ["/0/value", "/1/value"] };
    expect(inheritedParameterPermissions(sameGrants, duplicates, remaining).editable).toEqual(["/0/value"]);
  });

  it("keeps the child defaults associated with the original rows after an insertion", () => {
    const insert = { editable: ["/0/value"], add: [""], remove: [] };
    expect(parameterRowSources(defaults, [price(7), ...defaults], insert, "")).toEqual([undefined, 0, 1]);
    expect(parameterRowSources(defaults, [price(7), price(10), price(5)], insert, "")).toEqual([0, 1, undefined]);
  });

  it("retains a locked prefix when an add-only list has a malformed trailing row", () => {
    const insert = { editable: [], add: [""], remove: [] };
    const rows = [price(5), { column: "other", value: null }];
    expect(parameterRowSources(defaults, rows, insert, "")).toEqual([0, undefined]);
  });

  it("preserves nested list permissions only on the surviving child rows", () => {
    const nested = { editable: ["/0/group/0/value"], add: [], remove: ["", "/0/group"] };
    const before = [{ group: defaults }, { group: [price(4)] }];
    const after = [{ group: [price(10)] }];
    expect(inheritedParameterPermissions(nested, before, after)).toEqual({ ...nested, editable: [] });
  });

  it("maps forwarded edits back through nested row removals without guessing between duplicate defaults", () => {
    const saved = [{ group: [price(0)] }, { group: defaults }];
    const used = [{ group: [price(7)] }];
    const child = { editable: ["/1/group/1/value"], add: [], remove: ["", "/1/group"] };
    const forwarded = { editable: ["/0/group/0/value"], add: [], remove: [] };
    const reset = remapParameterPermissions(forwarded, used, saved, { child, defaults: saved });
    expect(reset).toEqual({ ...forwarded, editable: ["/1/group/1/value"] });
    expect(remapParameterPermissions(reset, saved, used, { child, defaults: saved })).toEqual(forwarded);

    const duplicate = [price(5), price(5)];
    expect(
      remapParameterPermissions(rules, [price(5)], duplicate, { child: rules, defaults: duplicate }).editable
    ).toEqual([]);
  });

  it("keeps a forwarded grant on an added row during an edit, without granting a new row", () => {
    const context = { child: { editable: [], add: [""], remove: [] }, defaults: [price(5)] };
    const rights = { editable: ["/1/value"], add: [], remove: [] };
    const edited = [price(5), price(8)];
    expect(remapParameterPermissions(rights, [price(5), price(7)], edited, context)).toEqual(rights);
    expect(remapParameterPermissions(rights, edited, [...edited, price(9)], context)).toEqual(rights);
  });
});
