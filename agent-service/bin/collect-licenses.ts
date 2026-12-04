#!/usr/bin/env bun
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Walk node_modules and emit a {name, version, license, notice?}[] manifest
// in the same shape license-webpack-plugin produces for the frontend. The
// generated LICENSE and NOTICE of the agent-service image are built from it
// (project/licensing/README.md).
// Run after `bun install --production --frozen-lockfile`. Output goes
// to stdout so a CI step can redirect it to dist/3rdpartylicenses.json.

import { readdir, readFile, realpath, stat } from "node:fs/promises";
import { join } from "node:path";

type Entry = { name: string; version: string; license: string; notice?: string };

function normalizeLicense(license: unknown): string {
  if (typeof license === "string") return license;
  if (license && typeof license === "object") {
    // legacy { type, url } form, or { license: "X", licenses: [...] }
    const obj = license as Record<string, unknown>;
    if (typeof obj.type === "string") return obj.type;
    if (Array.isArray(obj)) {
      return obj.map((l) => normalizeLicense(l)).filter(Boolean).join(" OR ");
    }
  }
  return "UNKNOWN";
}

// The text of a package's NOTICE file(s); Apache-2.0 packages must have theirs passed on.
async function readNotice(dir: string): Promise<string | undefined> {
  const names = (await readdir(dir)).filter((f) => /^notice(\.(txt|md))?$/i.test(f)).sort();
  const texts: string[] = [];
  for (const f of names) {
    const text = (await readFile(join(dir, f), "utf8")).replace(/\r\n?/g, "\n").trim();
    if (text) texts.push(text);
  }
  return texts.length > 0 ? texts.join("\n\n") : undefined;
}

async function readPackageJson(dir: string): Promise<Entry | null> {
  try {
    const raw = await readFile(join(dir, "package.json"), "utf8");
    const pkg = JSON.parse(raw);
    if (!pkg.name || !pkg.version) return null;
    const license = pkg.license ?? pkg.licenses ?? "UNKNOWN";
    const notice = await readNotice(dir);
    return {
      name: pkg.name,
      version: pkg.version,
      license: normalizeLicense(license),
      ...(notice ? { notice } : {}),
    };
  } catch {
    return null;
  }
}

async function isDirectory(path: string): Promise<boolean> {
  try {
    return (await stat(path)).isDirectory();
  } catch {
    return false;
  }
}

// Every package the image ships is listed, including transitive ones the
// installer could not hoist: when two versions of a package are needed, one
// takes the top-level slot and the other is installed in its dependent's own
// node_modules (e.g. node_modules/pino/node_modules/sonic-boom). Bun's
// isolated linker instead keeps every package in node_modules/.bun/<key>/
// node_modules, so that store is walked too. Directories are visited once by
// real path, so symlinked layouts cannot loop.
class Walker {
  readonly entries: Entry[] = [];
  private readonly visited = new Set<string>();

  private async firstVisit(path: string): Promise<boolean> {
    const real = await realpath(path);
    if (this.visited.has(real)) return false;
    this.visited.add(real);
    return true;
  }

  async nodeModules(nm: string): Promise<void> {
    if (!(await isDirectory(nm)) || !(await this.firstVisit(nm))) return;
    for (const name of await readdir(nm)) {
      const path = join(nm, name);
      if (name === ".bun") {
        for (const key of await readdir(path)) await this.nodeModules(join(path, key, "node_modules"));
      } else if (name.startsWith(".")) {
        continue;
      } else if (name.startsWith("@")) {
        // scoped: packages are one level down
        if (!(await isDirectory(path))) continue;
        for (const sub of await readdir(path)) {
          if (!sub.startsWith(".")) await this.pkg(join(path, sub));
        }
      } else {
        await this.pkg(path);
      }
    }
  }

  private async pkg(dir: string): Promise<void> {
    if (!(await isDirectory(dir)) || !(await this.firstVisit(dir))) return;
    const e = await readPackageJson(dir);
    if (e) this.entries.push(e);
    await this.nodeModules(join(dir, "node_modules"));
  }
}

const walker = new Walker();
await walker.nodeModules(join(import.meta.dir, "..", "node_modules"));
// The same name@version can be installed at more than one place.
const entries = [...new Map(walker.entries.map(e => [`${e.name}@${e.version}`, e])).values()];
entries.sort((a, b) => (a.name === b.name ? a.version.localeCompare(b.version) : a.name.localeCompare(b.name)));
process.stdout.write(JSON.stringify(entries, null, 2) + "\n");
