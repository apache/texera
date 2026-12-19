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

import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DOCS_SITE_BASE, DocsPages, loadDocsPages } from "../docs-pages";
import { DOC_RESULT_CHAR_LIMIT, TOOL_NAME_READ_DOC, createReadDocTool } from "./docs-tools";

const DATASETS_PAGE = `---
title: "Datasets"
description: "Upload and manage datasets"
---

A dataset is a versioned collection of files.

## Uploading files

Click the Upload button in the dataset page to add files.

## Sharing a dataset

Use the share dialog to grant read access to another user.
`;

const LONG_SECTION_LENGTH = "word ".repeat(2000).trim().length;

const LONG_PAGE = `---
title: "Long Reference"
description: "A page with a long section"
---

## Big section

${"word ".repeat(2000).trim()}
`;

const CSV_PAGE = `---
title: "CSVFileScan"
description: "Reads a CSV file into tuples"
---

## Properties

The delimiter property sets the column separator.
`;

const GETTING_STARTED_INDEX = `---
title: "Getting Started"
description: "Install and launch Texera"
---

Follow the [install guide](install/) first.
`;

const LOGIN_PAGE = `---
title: "Access/Login to Texera"
description: "Sign in"
---

## Sign in

Use the login form.
`;

const EXACT_BODY = "e".repeat(DOC_RESULT_CHAR_LIMIT);

const EXACT_PAGE = `---
title: "Exact"
description: "A section exactly at the clip limit"
---

## At limit

${EXACT_BODY}
`;

let docsDir: string;
let docs: DocsPages;

beforeAll(() => {
  docsDir = mkdtempSync(join(tmpdir(), "texera-docs-tools-"));
  mkdirSync(join(docsDir, "getting-started"), { recursive: true });
  mkdirSync(join(docsDir, "getting-started", "advanced"), { recursive: true });
  writeFileSync(join(docsDir, "getting-started", "_index.md"), GETTING_STARTED_INDEX);
  writeFileSync(join(docsDir, "getting-started", "AccessLogin.md"), LOGIN_PAGE);
  writeFileSync(join(docsDir, "getting-started", "advanced", "tuning.md"), CSV_PAGE);
  writeFileSync(join(docsDir, "getting-started", "datasets.md"), DATASETS_PAGE);
  writeFileSync(join(docsDir, "long.md"), LONG_PAGE);
  writeFileSync(join(docsDir, "csv-file-scan.md"), CSV_PAGE);
  writeFileSync(join(docsDir, "exact.md"), EXACT_PAGE);
  docs = loadDocsPages(docsDir)!;
});

afterAll(() => {
  rmSync(docsDir, { recursive: true, force: true });
});

async function run(toolDef: any, args: Record<string, unknown>): Promise<string> {
  return toolDef.execute(args, { toolCallId: "t1", messages: [] });
}

describe("read_doc", () => {
  test("has the name the texera-docs skill calls it by", () => {
    expect(TOOL_NAME_READ_DOC).toBe("read_doc");
  });

  test("names itself read_doc in each message that tells the model to call it again", async () => {
    const tool = createReadDocTool(docs);
    expect((tool as any).inputSchema.shape.section.description).toContain("as listed by read_doc without a section");
    for (const args of [
      { path: "long", section: "Big section" },
      { path: "getting-started/login" },
      { path: "zzzz" },
    ]) {
      expect(await run(tool, args)).toContain("Call read_doc ");
    }
  });

  test("returns a section with its page link", async () => {
    const out = await run(createReadDocTool(docs), { path: "getting-started/datasets", section: "Sharing a dataset" });
    expect(out).toContain("Use the share dialog");
    expect(out).toContain(`${DOCS_SITE_BASE}/getting-started/datasets/`);
    expect(out).not.toContain("truncated");
  });

  test("returns the whole page without a section argument when it fits", async () => {
    const out = await run(createReadDocTool(docs), { path: "getting-started/datasets" });
    expect(out).toBe(
      [
        `getting-started/datasets (${DOCS_SITE_BASE}/getting-started/datasets/)`,
        "",
        "A dataset is a versioned collection of files.",
        "",
        "## Uploading files",
        "",
        "Click the Upload button in the dataset page to add files.",
        "",
        "## Sharing a dataset",
        "",
        "Use the share dialog to grant read access to another user.",
      ].join("\n")
    );
  });

  test("returns the section list and the start of the page when the page is over the limit", async () => {
    const out = await run(createReadDocTool(docs), { path: "long" });
    const heading = `long (${DOCS_SITE_BASE}/long/)\n\n`;
    const list = "Sections:\n- Long Reference\n- Big section\n\n";
    const start = "A page with a long section\n\n## Big section\n\n";
    expect(out).toStartWith(`${heading}${list}${start}word word`);
    // The list takes its room from the page's text: the two are within the limit together.
    const shown = out.slice(heading.length, out.lastIndexOf("\n"));
    expect(shown.length).toBe(DOC_RESULT_CHAR_LIMIT);
    // The offset to read on from counts the page's text only.
    const next = DOC_RESULT_CHAR_LIMIT - list.length;
    const left = start.length + LONG_SECTION_LENGTH - next;
    expect(out).toEndWith(
      `\n[truncated, ${left} more characters. Call read_doc again with the same path and offset ${next} to continue.]`
    );
  });

  test("reads a long page in parts that join into the page, the section list being no part of it", async () => {
    // The shape of an installation guide: an introduction, then steps with commands and a nested section each.
    const step = (n: number) =>
      [
        `## Step ${n}`,
        `Do step ${n}.`,
        "```bash",
        ...Array.from({ length: 12 }, (_, i) => `command-${n}-${i} --flag value`),
        "```",
        `### If step ${n} fails`,
        "Check the log. ".repeat(40).trim(),
      ].join("\n");
    const body = ["This guide installs it.", ...Array.from({ length: 10 }, (_, i) => step(i + 1))].join("\n\n");
    const guide = new DocsPages([{ path: "guide", title: "Guide", description: "", body }]);
    const whole = guide.page("guide")!;
    expect(whole.length).toBeGreaterThan(DOC_RESULT_CHAR_LIMIT * 2);
    const tool = createReadDocTool(guide);
    const heading = `guide (${DOCS_SITE_BASE}/guide/)\n\n`;
    const list = `Sections:\n${guide.sectionList("guide")}\n\n`;
    let offset = 0;
    let calls = 0;
    for (let done = false; !done && calls < 10; calls++) {
      const out = await run(tool, { path: "guide", ...(offset > 0 ? { offset } : {}) });
      // Only the first part has the section list, and the two are within the limit together.
      const lead = heading + (offset === 0 ? list : "");
      expect(out).toStartWith(lead);
      const more = out.match(
        /\n\[truncated, (\d+) more characters\. Call read_doc again with the same path and offset (\d+) to continue\.\]$/
      );
      const shown = out.slice(lead.length, out.length - (more ? more[0].length : 0));
      expect(shown).not.toContain("Sections:");
      expect(lead.length - heading.length + shown.length).toBeLessThanOrEqual(DOC_RESULT_CHAR_LIMIT);
      // A part is the page's own text from its offset on.
      expect(shown).toBe(whole.slice(offset, offset + shown.length));
      if (offset === 0) expect(shown).toStartWith("This guide installs it.\n\n## Step 1\n\nDo step 1.\n```bash\n");
      if (!more) {
        expect(offset + shown.length).toBe(whole.length);
        done = true;
        continue;
      }
      // The next part starts where this one stopped, or after the line break it was cut at.
      const next = Number(more[2]);
      const skipped = whole.slice(offset + shown.length, next);
      expect(["", "\n"]).toContain(skipped);
      expect(Number(more[1])).toBe(whole.length - next);
      offset = next;
    }
    expect(calls).toBeGreaterThan(2);
    expect(calls).toBeLessThan(10);
  });

  test("lists the pages under a directory before its own long page, so the first part has them", async () => {
    const page = (path: string, title: string, body: string) => ({ path, title, description: "", body });
    const area = new DocsPages([
      page("area/_index", "Area", `Intro.\n\n## Table\n${"row\n".repeat(DOC_RESULT_CHAR_LIMIT / 2)}`),
      page("area/one", "One", "x"),
      page("area/two", "Two", "x"),
    ]);
    const out = await run(createReadDocTool(area), { path: "area/" });
    expect(out).toStartWith(
      `area/_index (${DOCS_SITE_BASE}/area/)\n\nSections:\n- Area\n- Table\n\n` +
        "Pages under area/:\n- area/one: One\n- area/two: Two\n\nIntro.\n\n## Table\n\nrow\nrow\n"
    );
    expect(out).toMatch(/Call read_doc again with the same path and offset \d+ to continue\.\]$/);
  });

  test("returns a page of exactly the limit whole and one character more in parts", async () => {
    const page = (path: string, body: string) => ({ path, title: path, description: "", body });
    // "Intro." + blank line + "## S" + blank line + the body is 14 characters around the body.
    const edge = new DocsPages([
      page("fits", `Intro.\n\n## S\n${"y".repeat(DOC_RESULT_CHAR_LIMIT - 14)}`),
      page("over", `Intro.\n\n## S\n${"y".repeat(DOC_RESULT_CHAR_LIMIT - 13)}`),
    ]);
    const fits = await run(createReadDocTool(edge), { path: "fits" });
    expect(fits.split("\n").slice(2).join("\n").length).toBe(DOC_RESULT_CHAR_LIMIT);
    expect(fits).toContain("## S");
    expect(fits).not.toContain("Sections:");
    const over = await run(createReadDocTool(edge), { path: "over" });
    expect(over).toContain("\n\nSections:\n- over\n- S\n\nIntro.\n\n## S\n\nyyy");
    expect(over).toMatch(/Call read_doc again with the same path and offset \d+ to continue\.\]$/);
  });

  test("treats a null section or offset as absent", async () => {
    const whole = await run(createReadDocTool(docs), { path: "getting-started/datasets" });
    expect(await run(createReadDocTool(docs), { path: "getting-started/datasets", section: null, offset: null })).toBe(
      whole
    );
    const section = await run(createReadDocTool(docs), { path: "long", section: "Big section" });
    expect(await run(createReadDocTool(docs), { path: "long", section: "Big section", offset: null })).toBe(section);
  });

  test("treats an empty section name as no section", async () => {
    const whole = await run(createReadDocTool(docs), { path: "getting-started/datasets" });
    expect(await run(createReadDocTool(docs), { path: "getting-started/datasets", section: "" })).toBe(whole);
    expect(await run(createReadDocTool(docs), { path: "getting-started/datasets", section: "  " })).toBe(whole);
  });

  test("returns a section with the sections under it, which the section list shows indented", async () => {
    const body = [
      "Intro.",
      "## User Roles",
      "A user has one role.",
      "### REGULAR",
      "Owns resources.",
      "### ADMIN",
      "Manages users.",
      "## Computing Units",
      "c".repeat(DOC_RESULT_CHAR_LIMIT),
    ].join("\n");
    const tool = createReadDocTool(new DocsPages([{ path: "security", title: "Security", description: "", body }]));
    const heading = `security (${DOCS_SITE_BASE}/security/)\n\n`;
    const list = "- Security\n- User Roles\n  - REGULAR\n  - ADMIN\n- Computing Units";
    expect(await run(tool, { path: "security" })).toStartWith(
      `${heading}Sections:\n${list}\n\nIntro.\n\n## User Roles\n\nA user has one role.\n\n### REGULAR\n\n`
    );
    // One call reads the roles: the section that introduces them, and each role under its heading.
    expect(await run(tool, { path: "security", section: "User Roles" })).toBe(
      `${heading}A user has one role.\n\n### REGULAR\n\nOwns resources.\n\n### ADMIN\n\nManages users.`
    );
    expect(await run(tool, { path: "security", section: "ADMIN" })).toBe(`${heading}Manages users.`);
    expect(await run(tool, { path: "security", section: "Roles" })).toBe(
      `[ERROR] Unknown section "Roles" on page "security". Available sections:\n${list}`
    );
  });

  test("accepts a path with a trailing .md or slash", async () => {
    const a = await run(createReadDocTool(docs), { path: "getting-started/datasets.md" });
    const b = await run(createReadDocTool(docs), { path: "/getting-started/datasets/" });
    expect(a).toContain("A dataset is a versioned collection of files.");
    expect(b).toContain("A dataset is a versioned collection of files.");
  });

  test("matches the page path whatever its case and keeps the canonical case in the link", async () => {
    const out = await run(createReadDocTool(docs), { path: "Getting-Started/accesslogin", section: "sign in" });
    expect(out.startsWith(`getting-started/AccessLogin (${DOCS_SITE_BASE}/getting-started/AccessLogin/)`)).toBe(true);
    expect(out).toContain("Use the login form.");
  });

  test("accepts the published link of a page as its path", async () => {
    const out = await run(createReadDocTool(docs), { path: `${DOCS_SITE_BASE}/getting-started/datasets/#uploading` });
    expect(out).toContain("A dataset is a versioned collection of files.");
  });

  test("accepts the link a browser shows, with a release and in lower case, and returns the link that works", async () => {
    const out = await run(createReadDocTool(docs), {
      path: "https://texera.apache.org/docs/v1.3.0/getting-started/accesslogin/",
    });
    // Under /docs/latest/ and in the path's own case: the site does not find this page in lower case.
    expect(out).toStartWith(
      "getting-started/AccessLogin (https://texera.apache.org/docs/latest/getting-started/AccessLogin/)\n\n"
    );
  });

  test("reads a directory as its _index page followed by the pages under it", async () => {
    for (const path of ["getting-started", "getting-started/", "getting-started/_index"]) {
      const out = await run(createReadDocTool(docs), { path });
      expect(out.startsWith(`getting-started/_index (${DOCS_SITE_BASE}/getting-started/)`)).toBe(true);
      expect(out).toContain(`Follow the [install guide](${DOCS_SITE_BASE}/getting-started/install/) first.`);
      expect(out).toContain(
        [
          "Pages under getting-started/:",
          "- getting-started/AccessLogin: Access/Login to Texera",
          "- getting-started/datasets: Datasets",
          "- getting-started/advanced/ (1 page)",
        ].join("\n")
      );
    }
  });

  test("lists a directory that has no _index page", async () => {
    const out = await run(createReadDocTool(docs), { path: "getting-started/advanced" });
    expect(out.startsWith("[ERROR]")).toBe(false);
    expect(out).toBe("Pages under getting-started/advanced/:\n- getting-started/advanced/tuning: CSVFileScan");
  });

  test("lists the top level for an empty path when there is no root page", async () => {
    const out = await run(createReadDocTool(docs), { path: "" });
    expect(out).toBe(
      [
        "Pages under the documentation root:",
        "- csv-file-scan: CSVFileScan",
        "- exact: Exact",
        "- long: Long Reference",
        "- getting-started/ (4 pages): Getting Started",
      ].join("\n")
    );
  });

  test("lists every entry of a directory, since nothing else names the pages left out", async () => {
    const pages = Array.from({ length: 61 }, (_, i) => ({
      path: `ops/op-${String(i).padStart(2, "0")}`,
      title: `Operator ${i}`,
      description: "",
      body: "x",
    }));
    const out = await run(createReadDocTool(new DocsPages(pages)), { path: "ops" });
    const lines = out.split("\n");
    expect(lines).toHaveLength(62);
    expect(lines[0]).toBe("Pages under ops/:");
    expect(lines[1]).toBe("- ops/op-00: Operator 0");
    expect(lines[61]).toBe("- ops/op-60: Operator 60");
  });

  test("leaves room for the start of the page after a section list that is itself over the limit", async () => {
    const body = Array.from(
      { length: 120 },
      (_, i) => `## Section number ${i} with a long name to list\ntext of section ${i}`
    ).join("\n\n");
    const many = new DocsPages([{ path: "many", title: "Many", description: "", body }]);
    const whole = many.page("many")!;
    const heading = `many (${DOCS_SITE_BASE}/many/)\n\n`;
    const list = `Sections:\n${many.sectionList("many")}\n\n`;
    expect(list.length).toBeGreaterThan(DOC_RESULT_CHAR_LIMIT);
    const tool = createReadDocTool(many);
    const out = await run(tool, { path: "many" });
    expect(out).toStartWith(`${heading}${list}## Section number 0 with a long name to list\n\ntext of section 0\n`);
    const more = out.match(
      /\n\[truncated, (\d+) more characters\. Call read_doc again with the same path and offset (\d+) to continue\.\]$/
    )!;
    // The page's text still gets 500 characters, cut at the last line break in them.
    const shown = out.slice(heading.length + list.length, out.length - more[0].length);
    expect(shown.length).toBeGreaterThan(400);
    expect(shown.length).toBeLessThanOrEqual(500);
    expect(shown).toBe(whole.slice(0, shown.length));
    const next = Number(more[2]);
    expect(whole.slice(shown.length, next)).toBe("\n");
    expect(Number(more[1])).toBe(whole.length - next);
    // The part after it has no section list, so it is a full one.
    const second = await run(tool, { path: "many", offset: next });
    expect(second).not.toContain("Sections:");
    expect(second).toStartWith(`${heading}${whole.slice(next, next + 3000)}`);
  });

  test("does not append a page list when a section of an _index page is read", async () => {
    const out = await run(createReadDocTool(docs), { path: "getting-started", section: "Getting Started" });
    expect(out).toContain("Follow the [install guide]");
    expect(out).not.toContain("Pages under");
  });

  test("puts a directory's page list before its short _index page when the two pass the limit together", async () => {
    const body = "A line of the page that introduces the directory.\n".repeat(60).trim();
    const dir = new DocsPages([
      { path: "dir/_index", title: "Dir", description: "", body },
      ...Array.from({ length: 30 }, (_, i) => ({
        path: `dir/page-number-${i}-with-a-long-name`,
        title: `Page number ${i}`,
        description: "",
        body: "text",
      })),
    ]);
    const whole = dir.page("dir/_index")!;
    expect(whole.length).toBeLessThanOrEqual(DOC_RESULT_CHAR_LIMIT);
    const out = await run(createReadDocTool(dir), { path: "dir/" });
    // The page list is what a directory is read for, so it is whole in the first part and the page is clipped.
    expect(out).toStartWith(
      `dir/_index (${DOCS_SITE_BASE}/dir/)\n\nPages under dir/:\n- dir/page-number-0-with-a-long-name`
    );
    for (let i = 0; i < 30; i++) expect(out).toContain(`- dir/page-number-${i}-with-a-long-name: Page number ${i}\n`);
    // The page itself is short, so it has no section list.
    expect(out).not.toContain("Sections:");
    expect(out).toMatch(
      /\n\[truncated, \d+ more characters\. Call read_doc again with the same path and offset \d+ to continue\.\]$/
    );
  });

  test("clips a long section at the limit and says how to continue", async () => {
    const out = await run(createReadDocTool(docs), { path: "long", section: "Big section" });
    const body = out
      .split("\n")
      .filter(l => l.startsWith("word"))
      .join("\n");
    expect(body.length).toBe(DOC_RESULT_CHAR_LIMIT);
    const left = LONG_SECTION_LENGTH - DOC_RESULT_CHAR_LIMIT;
    expect(
      out.endsWith(
        `[truncated, ${left} more characters. Call read_doc again with the same path and section and offset ${DOC_RESULT_CHAR_LIMIT} to continue.]`
      )
    ).toBe(true);
  });

  test("continues a clipped section from the offset and stops clipping at its end", async () => {
    const tool = createReadDocTool(docs);
    let offset = 0;
    let text = "";
    for (let i = 0; i < 10; i++) {
      const out = await run(tool, { path: "long", section: "Big section", ...(offset > 0 ? { offset } : {}) });
      const [, , ...rest] = out.split("\n");
      const more = rest[rest.length - 1].match(/^\[truncated, \d+ more characters\. .* offset (\d+) to continue\.\]$/);
      text += (more ? rest.slice(0, -1) : rest).join("\n");
      if (!more) break;
      offset = Number(more[1]);
    }
    expect(text).toBe("word ".repeat(2000).trim());
  });

  test.each([
    ["under its _index page", true],
    ["of a directory without an _index page", false],
  ])("cuts a long directory listing %s between two entries and continues with the next one", async (_, hasIndex) => {
    const entry = /^- area\/page-\d\d: Page \d+ t{90}$/;
    const area = new DocsPages([
      ...(hasIndex ? [{ path: "area/_index", title: "Area", description: "", body: "Intro." }] : []),
      ...Array.from({ length: 50 }, (_, i) => ({
        path: `area/page-${String(i).padStart(2, "0")}`,
        title: `Page ${i} ${"t".repeat(90)}`,
        description: "",
        body: "x",
      })),
    ]);
    const tool = createReadDocTool(area);
    const entries: string[] = [];
    let offset = 0;
    let calls = 0;
    for (; calls < 10; calls++) {
      const out = await run(tool, { path: "area", ...(offset > 0 ? { offset } : {}) });
      // Only a page has the line with its path and link, and the blank line under it.
      const lines = out.split("\n").slice(hasIndex ? 2 : 0);
      const more = lines[lines.length - 1].match(
        /^\[truncated, \d+ more characters\. .* offset (\d+) to continue\.\]$/
      );
      const body = more ? lines.slice(0, -1) : lines;
      // A continuation starts with the next entry, not with the line break that was cut at.
      if (offset > 0) expect(body[0]).toMatch(entry);
      for (const line of body.filter(l => l.startsWith("- "))) {
        expect(line).toMatch(entry);
        entries.push(line);
      }
      if (!more) break;
      offset = Number(more[1]);
    }
    expect(calls).toBeGreaterThan(0);
    expect(entries).toHaveLength(50);
    expect(new Set(entries).size).toBe(50);
  });

  test("cuts mid-line when the last line break is far from the limit", async () => {
    const body = `first line\n${"w".repeat(DOC_RESULT_CHAR_LIMIT * 2)}`;
    const wide = new DocsPages([{ path: "w", title: "W", description: "", body: `## S\n${body}` }]);
    const out = await run(createReadDocTool(wide), { path: "w", section: "S" });
    expect(out).toContain(`offset ${DOC_RESULT_CHAR_LIMIT} to continue.]`);
    const rest = await run(createReadDocTool(wide), { path: "w", section: "S", offset: DOC_RESULT_CHAR_LIMIT });
    const shown = (text: string) =>
      text
        .split("\n")
        .slice(2)
        .filter(l => !l.startsWith("[truncated"))
        .join("\n");
    expect((shown(out) + shown(rest)).startsWith(body.slice(0, DOC_RESULT_CHAR_LIMIT * 2))).toBe(true);
  });

  test("says which arguments to repeat when a page read without a section is clipped", async () => {
    const tall = new DocsPages([{ path: "tall", title: "Tall", description: "", body: "intro ".repeat(2000) }]);
    const out = await run(createReadDocTool(tall), { path: "tall" });
    // The first part gives up the room of the section list, and a later part has all of it.
    const first = DOC_RESULT_CHAR_LIMIT - "Sections:\n- Tall\n\n".length;
    expect(out).toEndWith(`Call read_doc again with the same path and offset ${first} to continue.]`);
    const rest = await run(createReadDocTool(tall), { path: "tall", offset: first });
    expect(rest).not.toContain("Sections:");
    expect(rest).toEndWith(
      `Call read_doc again with the same path and offset ${first + DOC_RESULT_CHAR_LIMIT} to continue.]`
    );
  });

  test("rejects an offset at or past the end of the text", async () => {
    const out = await run(createReadDocTool(docs), {
      path: "getting-started/datasets",
      section: "Sharing a dataset",
      offset: 5000,
    });
    expect(out.startsWith("[ERROR]")).toBe(true);
    expect(out).toContain("offset 5000 is past the end");
    const atEnd = await run(createReadDocTool(docs), {
      path: "exact",
      section: "At limit",
      offset: DOC_RESULT_CHAR_LIMIT,
    });
    expect(atEnd.startsWith("[ERROR]")).toBe(true);
  });

  test("reads the tail of a section from an offset inside it", async () => {
    const out = await run(createReadDocTool(docs), {
      path: "exact",
      section: "At limit",
      offset: DOC_RESULT_CHAR_LIMIT - 3,
    });
    expect(out.endsWith("\n\neee")).toBe(true);
    expect(out).not.toContain("truncated");
  });

  test("leaves a section exactly at the limit unclipped", async () => {
    const out = await run(createReadDocTool(docs), { path: "exact", section: "At limit" });
    expect(out).toContain(EXACT_BODY);
    expect(out).not.toContain("truncated");
  });

  test("errors on an unknown page with the closest pages and the top level", async () => {
    const out = await run(createReadDocTool(docs), { path: "getting-started/login" });
    expect(out).toBe(
      [
        '[ERROR] Unknown page "getting-started/login". Closest pages:',
        "- getting-started/AccessLogin: Access/Login to Texera",
        "- getting-started/_index: Getting Started",
        "- getting-started/datasets: Datasets",
        "- getting-started/advanced/tuning: CSVFileScan",
        "Call read_doc with a directory path to list the pages in it.",
        "Pages under the documentation root:",
        "- csv-file-scan: CSVFileScan",
        "- exact: Exact",
        "- long: Long Reference",
        "- getting-started/ (4 pages): Getting Started",
      ].join("\n")
    );
  });

  test("errors on an unknown page with only the top level when no page name is close", async () => {
    const out = await run(createReadDocTool(docs), { path: "../../../../etc/passwd" });
    expect(
      out.startsWith(
        '[ERROR] Unknown page "../../../../etc/passwd". Call read_doc with a directory path to list the pages in it.\n' +
          "Pages under the documentation root:\n"
      )
    ).toBe(true);
    expect(out).not.toContain("Closest pages");
    expect(out).toContain("- getting-started/ (4 pages)");
  });

  test("errors on an unknown section of a directory that has no _index page", async () => {
    // Without a page there is no section to read, and the listing is not what was asked for.
    const out = await run(createReadDocTool(docs), { path: "getting-started/advanced", section: "Properties" });
    expect(out.startsWith('[ERROR] Unknown page "getting-started/advanced".')).toBe(true);
  });

  test("keeps the unknown-page result small for a documentation tree with hundreds of pages", async () => {
    const pages = [];
    for (const area of ["data-input", "data-cleaning", "visualization", "machine-learning", "search"]) {
      pages.push({ path: `reference/operators/${area}/_index`, title: area, description: "", body: "x" });
      for (let i = 0; i < 60; i++) {
        pages.push({
          path: `reference/operators/${area}/op-${i}`,
          title: `Operator ${i}`,
          description: "A long description",
          body: "x",
        });
      }
    }
    const out = await run(createReadDocTool(new DocsPages(pages)), { path: "reference/operators/nope" });
    // Five closest pages and the top level, which is one directory here: no page of the tree is listed.
    expect(out.split("\n")).toHaveLength(9);
    expect(out).toEndWith("Pages under the documentation root:\n- reference/ (305 pages)");
  });

  test("echoes at most 80 characters of an unknown path", async () => {
    const out = await run(createReadDocTool(docs), { path: "q".repeat(3000) });
    expect(out).toContain(`Unknown page "${"q".repeat(80)}…".`);
    expect(out.length).toBeLessThan(600);
  });

  test("errors on an unknown section and lists the page's sections", async () => {
    const out = await run(createReadDocTool(docs), { path: "getting-started/datasets", section: "Nope" });
    expect(out).toBe(
      '[ERROR] Unknown section "Nope" on page "getting-started/datasets". Available sections:\n- Datasets\n- Uploading files\n- Sharing a dataset'
    );
  });

  test("does not split an emoji at the clip limit and continues after it", async () => {
    const body = `${"x".repeat(DOC_RESULT_CHAR_LIMIT - 1)}📚tail`;
    const emoji = new DocsPages([{ path: "e", title: "E", description: "", body: `## S\n${body}` }]);
    const first = await run(createReadDocTool(emoji), { path: "e", section: "S" });
    const [, , chunk, trailer] = first.split("\n");
    expect(chunk).toBe("x".repeat(DOC_RESULT_CHAR_LIMIT - 1));
    expect(trailer).toBe(
      `[truncated, 6 more characters. Call read_doc again with the same path and section and offset ${DOC_RESULT_CHAR_LIMIT - 1} to continue.]`
    );
    const rest = await run(createReadDocTool(emoji), { path: "e", section: "S", offset: DOC_RESULT_CHAR_LIMIT - 1 });
    expect(rest.endsWith("\n\n📚tail")).toBe(true);
    // An offset that points into the middle of the emoji starts at the emoji.
    const inside = await run(createReadDocTool(emoji), { path: "e", section: "S", offset: DOC_RESULT_CHAR_LIMIT });
    expect(inside.endsWith("\n\n📚tail")).toBe(true);
  });

  test("returns an error result instead of throwing when reading the pages fails", async () => {
    const broken = {
      resolve: () => {
        throw new Error("boom");
      },
    } as unknown as DocsPages;
    expect(await run(createReadDocTool(broken), { path: "x" })).toBe("[ERROR] boom");
    const plain = {
      resolve: () => {
        throw "plain failure";
      },
    } as unknown as DocsPages;
    expect(await run(createReadDocTool(plain), { path: "x" })).toBe("[ERROR] plain failure");
  });

  test("says in its description what a call without a section returns", () => {
    const description = (createReadDocTool(docs) as any).description as string;
    expect(description).toContain("returns the whole page when it is short");
    expect(description).toContain("otherwise its section list and the start of the page");
    expect(description).toContain("With a section name it returns that section and the sections under it.");
    expect(description).toContain("offset");
  });
});

describe("read_doc input schema", () => {
  const accepts = (toolDef: any, input: unknown): boolean => toolDef.inputSchema.safeParse(input).success;

  test("takes a whole number of characters, 0 or more, as the offset, and refuses any other", () => {
    const read = createReadDocTool(docs);
    for (const offset of [0, 1, 4000]) expect(accepts(read, { path: "p", offset })).toBe(true);
    for (const offset of [-5, -1, 1.5, Number.NaN]) expect(accepts(read, { path: "p", offset })).toBe(false);
    expect(accepts(read, { path: "p", section: "S" })).toBe(true);
  });

  test("accepts null for an optional argument, which some models send instead of leaving it out", () => {
    expect(accepts(createReadDocTool(docs), { path: "p", section: null, offset: null })).toBe(true);
    expect(accepts(createReadDocTool(docs), { path: null })).toBe(false);
  });

  test("still requires a path string and a numeric offset", () => {
    const read = createReadDocTool(docs);
    expect(accepts(read, {})).toBe(false);
    expect(accepts(read, { path: "p", offset: "4000" })).toBe(false);
    expect(accepts(read, { path: "p", section: 3 })).toBe(false);
  });
});
