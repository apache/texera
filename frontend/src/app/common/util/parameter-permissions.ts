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
import { isEqual, memoize } from "lodash-es";
import type { ParameterPermissions } from "../type/workflow";

export function parameterPath(path: string, key: string): string {
  return path + "/" + key.replace(/~/g, "~0").replace(/\//g, "~1");
}

/** Map displayed rows back to the default rows that grant their permissions.
 * For one-way list edits use the same ordered matching as MacroValidation.permits.
 * A caller allowed to replace the list can also add completely new rows. */
export function parameterRowSources(
  defaults: unknown[],
  rows: unknown[],
  rules: ParameterPermissions | undefined,
  path: string
): (number | undefined)[] {
  if (!rules) return retainedRows(defaults, rows, () => true);
  const add = rules.add.includes(path);
  const remove = rules.remove.includes(path);
  if (!add && !remove) return rows.map((_, i) => i);
  if (add && remove)
    return retainedRows(defaults, rows, (i, row) => accepts(defaults[i], row, rules, parameterPath(path, String(i))));
  const { required, available, matches, latest } = orderedRows(defaults, rows, rules, path);
  const sources: (number | undefined)[] = Array(rows.length).fill(undefined);
  const grants = rowGrants(rules, path);
  let next = 0;
  for (let j = 0; j < required.length; j++) {
    // Leave room for later matches and prefer an unchanged row to a possible edit.
    const unchanged: number[] = [];
    const edited: number[] = [];
    // A malformed suffix must not turn a valid prefix into user-added rows.
    const end = latest[j] < 0 ? available.length - 1 : latest[j];
    for (let k = next; k <= end; k++) {
      if (isEqual(required[j], available[k])) unchanged.push(k);
      else if (!unchanged.length && matches(j, k)) edited.push(k);
    }
    const [source, ...others] = unchanged.length ? unchanged : edited;
    if (source === undefined) break;
    // If indistinguishable survivors have different permissions, keep the row locked.
    if (!remove) sources[source] = j;
    else if (others.every(i => isEqual(grants(i), grants(source)))) sources[j] = source;
    next = source + 1;
  }
  return sources;
}

// Removing keeps a subsequence of the defaults. Inserting keeps the defaults
// as a subsequence of the new rows. Match backwards to bound each choice.
function orderedRows(defaults: unknown[], rows: unknown[], rules: ParameterPermissions, path: string) {
  const remove = rules.remove.includes(path);
  const [required, available] = remove ? [rows, defaults] : [defaults, rows];
  const matches = (j: number, k: number) => {
    const i = remove ? k : j;
    return accepts(defaults[i], rows[remove ? j : k], rules, parameterPath(path, String(i)));
  };
  const latest: number[] = [];
  let k = available.length;
  for (let j = required.length - 1; j >= 0; j--) {
    k--;
    while (k >= 0 && !matches(j, k)) k--;
    latest[j] = k;
  }
  return { required, available, matches, latest };
}

function accepts(original: unknown, current: unknown, rules: ParameterPermissions, path: string): boolean {
  if (isEqual(original, current)) return true;
  if (original == null && Array.isArray(current)) return rules.add.includes(path);
  if (current == null && Array.isArray(original)) return rules.remove.includes(path);
  if (Array.isArray(original) && Array.isArray(current)) {
    if (rules.add.includes(path) && rules.remove.includes(path)) return true;
    if (!rules.add.includes(path) && !rules.remove.includes(path))
      return (
        original.length === current.length &&
        original.every((item, i) => accepts(item, current[i], rules, parameterPath(path, String(i))))
      );
    const { latest } = orderedRows(original, current, rules, path);
    return latest.length === 0 || latest[0] >= 0;
  }
  const structured = (v: unknown): v is Record<string, unknown> => v != null && typeof v === "object";
  if (structured(original) || structured(current)) {
    if (!structured(original) || !structured(current) || Array.isArray(original) || Array.isArray(current))
      return false;
    return Object.keys({ ...original, ...current }).every(key =>
      accepts(original[key], current[key], rules, parameterPath(path, key))
    );
  }
  return rules.editable.includes(path) && (original == null || current == null || typeof original === typeof current);
}

// Claim unchanged rows before matching edited ones so a newly inserted row
// cannot take the permissions of an unchanged row that moved further down.
function retainedRows(before: unknown[], after: unknown[], edited?: (i: number, value: unknown) => boolean) {
  const used = new Set<number>();
  const claim = (i: number) => {
    if (i < 0) return undefined;
    used.add(i);
    return i;
  };
  const exact = after.map(row => claim(before.findIndex((old, i) => !used.has(i) && isEqual(old, row))));
  return edited
    ? after.map((row, j) => exact[j] ?? claim(before.findIndex((_, i) => !used.has(i) && edited(i, row))))
    : exact;
}

function rowGrants(rules: ParameterPermissions, path: string) {
  return memoize((i: number) => {
    const prefix = parameterPath(path, String(i));
    return [rules.editable, rules.add, rules.remove].map(paths =>
      paths
        .filter(p => p === prefix || p.startsWith(prefix + "/"))
        .map(p => p.slice(prefix.length))
        .sort()
    );
  });
}

function authorRowSources(
  before: unknown[],
  after: unknown[],
  rules: ParameterPermissions,
  path: string,
  inherited?: { before: (number | undefined)[]; after: (number | undefined)[]; add: boolean }
) {
  const exact = retainedRows(before, after);
  // Only a full permutation identifies a reorder. Editing one row to equal another keeps both locks in place.
  const retained = before.length === after.length && exact.includes(undefined) ? after.map((_, i) => i) : exact;
  let sources = retained;
  if (inherited) {
    // Two overrides can edit and remove rows independently. Match each back to
    // the same child default, even when neither side still has its original value.
    const previous = new Map(inherited.before.map((origin, index) => [origin, index]));
    sources = inherited.after.map((origin, index) => {
      if (origin !== undefined) return previous.get(origin);
      const i = retained[index];
      return inherited.add && i !== undefined && inherited.before[i] === undefined ? i : undefined;
    });
  }
  if (before.length <= after.length) return sources;

  // The operator stores values, not row IDs. When a duplicate is removed we
  // cannot tell which survived. Retain its grants only if all copies agreed.
  const removed = before.filter((_, i) => !sources.includes(i));
  const grants = rowGrants(rules, path);
  return sources.map((i, j) => {
    if (i === undefined || !removed.some(row => isEqual(row, after[j]))) return i;
    const original = grants(i);
    return before.some((row, k) => isEqual(row, after[j]) && !isEqual(grants(k), original)) ? undefined : i;
  });
}

type ForwardingChange = { child: ParameterPermissions; defaults: unknown };

/** A child editing its own defaults retains grants on existing rows. New defaults start locked. */
export function remapParameterPermissions(
  rules: ParameterPermissions,
  before: unknown,
  after: unknown,
  change?: ForwardingChange
) {
  return relocate(rules, before, after, "author", change);
}

/** A forwarding node sees a child's permissions relative to its own current values. */
export function inheritedParameterPermissions(rules: ParameterPermissions, defaults: unknown, current: unknown) {
  return relocate(rules, defaults, current ?? defaults, "caller");
}

/** A legacy property allows every edit until the author locks a unit. */
export function allPermissions(value: unknown): ParameterPermissions {
  return relocate({ editable: [], add: [], remove: [] }, undefined, value, "all");
}

function relocate(
  rules: ParameterPermissions,
  before: unknown,
  after: unknown,
  mode: "caller" | "author" | "all",
  change?: ForwardingChange
): ParameterPermissions {
  if (mode !== "all" && isEqual(before, after)) return rules;
  const result: ParameterPermissions = { editable: [], add: [], remove: [] };
  const caller = mode === "caller";
  function visit(
    old: unknown,
    value: unknown,
    from: string,
    to: string,
    added = false,
    defaults?: unknown,
    origin = ""
  ): void {
    if (Array.isArray(value) || Array.isArray(old)) {
      const rows = Array.isArray(value) ? value : [];
      if (added || rules.add.includes(from)) result.add.push(to);
      if (added || rules.remove.includes(from)) result.remove.push(to);
      const prior = Array.isArray(old) ? old : [];
      const inherited =
        change && Array.isArray(defaults)
          ? {
              before: parameterRowSources(defaults, prior, change.child, origin),
              after: parameterRowSources(defaults, rows, change.child, origin),
              add: change.child.add.includes(origin),
            }
          : undefined;
      const sources = caller
        ? parameterRowSources(prior, rows, rules, from)
        : authorRowSources(prior, rows, rules, from, inherited);
      rows.forEach((item, j) => {
        const i = sources[j];
        const source = inherited?.after[j];
        if (i !== undefined || added || (caller && rules.add.includes(from))) {
          visit(
            i === undefined ? undefined : prior[i],
            item,
            parameterPath(from, String(i)),
            parameterPath(to, String(j)),
            added || i === undefined,
            source !== undefined && Array.isArray(defaults) ? defaults[source] : undefined,
            parameterPath(origin, String(source))
          );
        }
      });
    } else if (value && typeof value === "object") {
      const present = new Set<string>();
      for (const [key, item] of Object.entries(value)) {
        const path = parameterPath(from, key);
        present.add(path);
        visit(
          (old as Record<string, unknown> | undefined)?.[key],
          item,
          path,
          parameterPath(to, key),
          added,
          (defaults as Record<string, unknown> | undefined)?.[key],
          parameterPath(origin, key)
        );
      }
      // An omitted optional field still has an author-defined lock at its own path.
      if (!added)
        for (const action of ["editable", "add", "remove"] as const)
          for (const path of rules[action])
            if (path.startsWith(from + "/") && !path.includes("/", from.length + 1) && !present.has(path))
              result[action].push(to + path.slice(from.length));
    } else if (added || rules.editable.includes(from)) result.editable.push(to);
  }
  visit(before, after, "", "", mode === "all", change?.defaults);
  return result;
}
