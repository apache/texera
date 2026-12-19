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
import {
  chmodSync,
  existsSync,
  mkdtempSync,
  mkdirSync,
  readdirSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ZodError } from "zod";
import { env, EnvSchema } from "../config/env";
import { DOCS_SITE_BASE, DocsPages, cutText, getDocsPages, loadDocsPages, resolveDocLinks } from "./docs-pages";

const ASF_HEADER = `<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.
-->
`;

const ROOT_INDEX = `${ASF_HEADER}
---
title: Texera Documentation
description: Root of the docs
---

Welcome to Texera.
`;

const DATASETS_PAGE = `${ASF_HEADER}
---
title: "Datasets"
description: "Upload and manage datasets"
weight: 20
---

{{% pageinfo %}}
A dataset is a versioned collection of files.
{{% /pageinfo %}}

## Uploading files

Click the Upload button in the dataset page to add files. Files are grouped into a version.

{{< alert color="success" title="Tip" >}}
Drag and drop also works for uploading.
{{< /alert >}}

### Supported formats

CSV, JSON and Parquet files are supported.

## Sharing a dataset

Use the share dialog to grant read access to another user.
`;

const CSV_SCAN_PAGE = `${ASF_HEADER}
---
title: "CSVFileScan"
description: "Reads a CSV file into tuples"
---

## Overview

CSVFileScan reads a comma separated file from a dataset path.

## Properties

The delimiter property sets the column separator.
`;

const LONG_SECTION = "word ".repeat(2000).trim();

const LONG_PAGE = `${ASF_HEADER}
---
title: "Long Reference"
description: "A page with a long section"
---

## Big section

${LONG_SECTION}
`;

const FOLDED_PAGE = `---
title: "Texera UI Overview"
description: >
  Explore the User Dashboard and its components.
categories: [Texera]
---

## User Dashboard

The dashboard lists your workflows.
`;

const FENCED_PAGE = `${ASF_HEADER}
---
title: "Python UDF"
description: "User-defined function operator in Python"
---

## Template

\`\`\`python
# comment line inside the fence
class ProcessTupleOperator(UDFOperatorV2):
    ## not a heading
    def process_tuple(self, tuple_, port):
        yield tuple_
\`\`\`

## Notes

Edit the template in the editor.
`;

const NO_FRONT_MATTER_FENCED_PAGE = `\`\`\`
# fake heading inside a fence
\`\`\`

# Real title

Body text.
`;

const NO_FRONT_MATTER_PAGE = `${ASF_HEADER}
# Plain page

Content without frontmatter.
`;

const COMMENTED_HEADING_PAGE = `Text before.

<!--
# Hidden title
-->

# Shown title

Body text.
`;

const DEV_PAGE = `---
title: "Guide for developers"
description: "How to build Texera from source"
---

## Building

Run sbt compile to build the backend.
`;

let docsDir: string;
let docs: DocsPages;

beforeAll(() => {
  docsDir = mkdtempSync(join(tmpdir(), "texera-docs-docs-"));
  mkdirSync(join(docsDir, "getting-started"), { recursive: true });
  mkdirSync(join(docsDir, "reference", "operators", "data-input"), { recursive: true });
  mkdirSync(join(docsDir, "contribution-guidelines"), { recursive: true });
  mkdirSync(join(docsDir, "operator-reference"), { recursive: true });
  writeFileSync(join(docsDir, "_index.md"), ROOT_INDEX);
  writeFileSync(join(docsDir, "getting-started", "datasets.md"), DATASETS_PAGE);
  writeFileSync(join(docsDir, "reference", "operators", "data-input", "csv-file-scan.md"), CSV_SCAN_PAGE);
  writeFileSync(join(docsDir, "reference", "long.md"), LONG_PAGE);
  writeFileSync(join(docsDir, "reference", "plain.md"), NO_FRONT_MATTER_PAGE);
  writeFileSync(join(docsDir, "getting-started", "ui-overview.md"), FOLDED_PAGE);
  writeFileSync(join(docsDir, "reference", "udf.md"), FENCED_PAGE);
  writeFileSync(join(docsDir, "reference", "fenced-title.md"), NO_FRONT_MATTER_FENCED_PAGE);
  writeFileSync(join(docsDir, "reference", "commented-title.md"), COMMENTED_HEADING_PAGE);
  writeFileSync(join(docsDir, "contribution-guidelines", "guide-for-developers.md"), DEV_PAGE);
  writeFileSync(join(docsDir, "operator-reference", "README.md"), "# How the operator pages are generated");
  writeFileSync(join(docsDir, "reference", "notes.txt"), "not markdown");
  docs = loadDocsPages(docsDir)!;
});

afterAll(() => {
  rmSync(docsDir, { recursive: true, force: true });
});

describe("cutText", () => {
  test("cuts at the limit and leaves shorter text alone", () => {
    expect(cutText("abcdef", 4)).toBe("abcd");
    expect(cutText("abc", 4)).toBe("abc");
    expect(cutText("abcd", 4)).toBe("abcd");
  });

  test("steps back one unit instead of splitting an emoji", () => {
    expect(cutText("abc📚def", 4)).toBe("abc");
    expect(cutText("abc📚def", 5)).toBe("abc📚");
    expect(cutText("📚", 1)).toBe("");
  });
});

/** A logger that keeps what a loader warns with it, as [fields, message]. */
const recordingLog = () => {
  const warned: unknown[][] = [];
  return { warned, warn: (...line: unknown[]) => void warned.push(line) };
};

describe("loadDocsPages", () => {
  test("gives null and one warning with the error for a missing directory", () => {
    const missing = join(docsDir, "does-not-exist");
    const log = recordingLog();
    expect(loadDocsPages(missing, log)).toBeNull();
    expect(log.warned).toEqual([[{ dir: missing, err: expect.any(Error) }, "cannot read the documentation directory"]]);
    expect((log.warned[0][0] as { err: NodeJS.ErrnoException }).err.code).toBe("ENOENT");
  });

  test("answers a path that is a file the same way", () => {
    const file = join(docsDir, "reference", "notes.txt");
    const log = recordingLog();
    expect(loadDocsPages(file, log)).toBeNull();
    expect(log.warned).toEqual([[{ dir: file, err: expect.any(Error) }, "cannot read the documentation directory"]]);
  });

  test("gives null and one warning for a folder without a markdown page", () => {
    const empty = mkdtempSync(join(tmpdir(), "texera-docs-empty-"));
    try {
      const log = recordingLog();
      expect(loadDocsPages(empty, log)).toBeNull();
      writeFileSync(join(empty, "readme.txt"), "not markdown");
      expect(loadDocsPages(empty, log)).toBeNull();
      expect(log.warned).toEqual([
        [{ dir: empty }, "no documentation page found"],
        [{ dir: empty }, "no documentation page found"],
      ]);
    } finally {
      rmSync(empty, { recursive: true, force: true });
    }
  });

  test("loads every markdown page, except non-markdown files and the two directories that are left out", () => {
    // The pages for contributors, and the generator of the operator pages, which the site does not publish.
    const paths = docs
      .pages()
      .map(p => p.path)
      .sort();
    expect(paths).toEqual([
      "_index",
      "getting-started/datasets",
      "getting-started/ui-overview",
      "reference/commented-title",
      "reference/fenced-title",
      "reference/long",
      "reference/operators/data-input/csv-file-scan",
      "reference/plain",
      "reference/udf",
    ]);
  });

  test("does not treat # lines inside code fences as headings and keeps the code block whole", () => {
    expect(docs.sectionList("reference/udf")).toBe("- Python UDF\n- Template\n- Notes");
    const template = docs.read("reference/udf", "Template")!;
    expect(template).toContain("# comment line inside the fence");
    expect(template).toContain("## not a heading");
    expect(template).toContain("yield tuple_");
    expect(template.startsWith("```python")).toBe(true);
    expect(template.endsWith("```")).toBe(true);
  });

  test("takes the title from the first real heading, skipping one in a code fence or in a comment", () => {
    const titleOf = (path: string) => docs.pages().find(p => p.path === path)!.title;
    expect(titleOf("reference/fenced-title")).toBe("Real title");
    expect(titleOf("reference/commented-title")).toBe("Shown title");
  });

  test("leaves out a page that cannot be read, says so, and keeps the others", () => {
    const dir = mkdtempSync(join(tmpdir(), "texera-docs-broken-"));
    try {
      writeFileSync(join(dir, "a.md"), "# A\ntext");
      try {
        symlinkSync(join(dir, "does-not-exist"), join(dir, "dangling.md"));
      } catch (error) {
        // Windows without the privilege to create links: there is nothing to check.
        if ((error as NodeJS.ErrnoException).code === "EPERM") return;
        throw error;
      }
      const log = recordingLog();
      const loaded = loadDocsPages(dir, log)!;
      expect(loaded.pages().map(p => p.path)).toEqual(["a"]);
      expect(log.warned).toEqual([[{ path: "dangling.md", err: expect.any(Error) }, "left out of the documentation"]]);
      expect((log.warned[0][0] as { err: NodeJS.ErrnoException }).err.code).toBe("ENOENT");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("leaves out a page whose frontmatter is not valid, with the error that says why, and keeps the others", () => {
    const dir = mkdtempSync(join(tmpdir(), "texera-docs-frontmatter-"));
    try {
      writeFileSync(join(dir, "good.md"), "---\ntitle: Good\n---\ntext");
      writeFileSync(join(dir, "not-yaml.md"), '---\ntitle: "unclosed\n---\ntext');
      writeFileSync(join(dir, "not-a-mapping.md"), "---\n- one\n- two\n---\ntext");
      writeFileSync(join(dir, "title-list.md"), "---\ntitle: [a, b]\n---\ntext");
      // As for a skill, a value YAML reads as a number or a boolean is not turned into text.
      writeFileSync(join(dir, "title-number.md"), "---\ntitle: 2026\n---\ntext");
      writeFileSync(join(dir, "description-boolean.md"), "---\ntitle: T\ndescription: true\n---\ntext");
      const log = recordingLog();
      expect(
        loadDocsPages(dir, log)!
          .pages()
          .map(p => p.path)
      ).toEqual(["good"]);
      // In the order of their paths. Why a page is left out is the cause of its error, which the log
      // carries whole: the YAML parser's error, or the schema's, which names the field.
      const leftOut = log.warned.map(([fields, message]) => {
        expect(message).toBe("left out of the documentation");
        const { path, err } = fields as { path: string; err: Error };
        const field = err.cause instanceof ZodError ? err.cause.issues[0].path : "yaml";
        expect(err.cause).toBeInstanceOf(Error);
        return [path, field];
      });
      expect(leftOut).toEqual([
        ["description-boolean.md", ["description"]],
        ["not-a-mapping.md", []],
        ["not-yaml.md", "yaml"],
        ["title-list.md", ["title"]],
        ["title-number.md", ["title"]],
      ]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("reads the frontmatter as YAML: any way to write text, and an empty value or none as absent", () => {
    const dir = mkdtempSync(join(tmpdir(), "texera-docs-yaml-"));
    try {
      writeFileSync(join(dir, "a.md"), "---\ntitle: 'It''s here'\ndescription: |\n  line one\n  line two\n---\ntext");
      writeFileSync(
        join(dir, "b.md"),
        '---\ntitle: "2026"\ndescription: plain # a comment\nweight: 10\ntags: [x]\n---\ntext'
      );
      writeFileSync(join(dir, "c.md"), "---\ntitle:\ndescription:\n---\n# From the heading\ntext");
      writeFileSync(join(dir, "d.md"), '---\ntitle: ""\ndescription: " "\n---\n# Also from the heading\ntext');
      // Frontmatter of comments only, and fences with spaces after them.
      writeFileSync(join(dir, "e.md"), "---\n# nothing yet\n---\n# Third heading\ntext");
      writeFileSync(join(dir, "f.md"), "---  \ntitle: Spaced\n--- \ntext");
      const loaded = loadDocsPages(dir, recordingLog())!;
      expect(loaded.pages()).toEqual([
        { path: "a", title: "It's here", description: "line one line two" },
        { path: "b", title: "2026", description: "plain" },
        { path: "c", title: "From the heading", description: "" },
        { path: "d", title: "Also from the heading", description: "" },
        { path: "e", title: "Third heading", description: "" },
        { path: "f", title: "Spaced", description: "" },
      ]);
      expect(loaded.page("f")).toBe("text");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("reads a page with Windows line endings and a byte order mark as the same page without them", () => {
    const source = [
      ASF_HEADER,
      "---",
      'title: "Sort"',
      "description: >",
      "  Sorts the rows.",
      "---",
      "",
      "Intro with [a link](../other/).",
      "<!-- a comment",
      "on two lines -->",
      "",
      "## Properties",
      "",
      "```python",
      "# a comment",
      "```",
      "",
      "### Order",
      "",
      "Ascending or descending.",
      "",
    ].join("\n");
    const dir = mkdtempSync(join(tmpdir(), "texera-docs-crlf-"));
    try {
      writeFileSync(join(dir, "unix.md"), source);
      writeFileSync(join(dir, "windows.md"), `\uFEFF${source.replace(/\n/g, "\r\n")}`);
      const loaded = loadDocsPages(dir)!;
      const windows = loaded.pages().find(p => p.path === "windows")!;
      expect(windows.title).toBe("Sort");
      expect(windows.description).toBe("Sorts the rows.");
      expect(loaded.sectionList("windows")).toBe("- Sort\n- Properties\n  - Order");
      expect(loaded.page("windows")).toBe(
        `Intro with [a link](${DOCS_SITE_BASE}/other/).\n\n## Properties\n\n` +
          "```python\n# a comment\n```\n\n### Order\n\nAscending or descending."
      );
      expect(loaded.page("windows")).toBe(loaded.page("unix")!);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("reads title and description from frontmatter and strips the ASF header", () => {
    const page = docs.pages().find(p => p.path === "getting-started/datasets")!;
    expect(page.title).toBe("Datasets");
    expect(page.description).toBe("Upload and manage datasets");
    expect(docs.read(page.path, "Uploading files")).not.toContain("Licensed to the Apache");
    expect(docs.read(page.path, "Uploading files")).not.toContain("---");
  });

  test("joins a folded multi-line description into one line", () => {
    const page = docs.pages().find(p => p.path === "getting-started/ui-overview")!;
    expect(page.description).toBe("Explore the User Dashboard and its components.");
  });

  test("falls back to the first heading or path as the title without frontmatter", () => {
    const page = docs.pages().find(p => p.path === "reference/plain")!;
    expect(page.title).toBe("Plain page");
    expect(page.description).toBe("");
  });

  test("keeps shortcode inner text and drops the shortcode wrappers", () => {
    const intro = docs.read("getting-started/datasets", "Datasets");
    expect(intro).toContain("A dataset is a versioned collection of files.");
    expect(intro).not.toContain("pageinfo");
    const upload = docs.read("getting-started/datasets", "Uploading files");
    expect(upload).toContain("Drag and drop also works for uploading.");
    expect(upload).not.toContain("alert");
  });

  test("splits a page into sections by headings with the pre-heading text titled by the page", () => {
    expect(docs.sectionList("getting-started/datasets")).toBe(
      "- Datasets\n- Uploading files\n  - Supported formats\n- Sharing a dataset"
    );
  });
});

describe("DocsPages.url", () => {
  test("maps _index.md to its directory and a page to its own directory", () => {
    expect(docs.url("_index")).toBe(`${DOCS_SITE_BASE}/`);
    expect(docs.url("getting-started/datasets")).toBe(`${DOCS_SITE_BASE}/getting-started/datasets/`);
    expect(docs.url("tutorials/_index")).toBe(`${DOCS_SITE_BASE}/tutorials/`);
    expect(docs.url("reference/operators/data-input/csv-file-scan")).toBe(
      `${DOCS_SITE_BASE}/reference/operators/data-input/csv-file-scan/`
    );
  });
});

describe("DocsPages.read", () => {
  test("returns the named section's text", () => {
    expect(docs.read("getting-started/datasets", "Sharing a dataset")).toBe(
      "Use the share dialog to grant read access to another user."
    );
  });

  test("matches the section name case-insensitively", () => {
    expect(docs.read("getting-started/datasets", "sharing a dataset")).toContain("share dialog");
  });

  test("returns undefined for an unknown page or section", () => {
    expect(docs.read("nope/missing", "Nope")).toBeUndefined();
    expect(docs.read("getting-started/datasets", "Nope")).toBeUndefined();
  });

  test("returns a section with the sections under it, each under its heading", () => {
    const nested = new DocsPages([
      {
        path: "p",
        title: "P",
        description: "",
        body: "Intro.\n\n## A\na\n### A1\na1\n### A2\na2\n## B\nb",
      },
    ]);
    expect(nested.read("p", "A")).toBe("a\n\n### A1\n\na1\n\n### A2\n\na2");
    expect(nested.read("p", "A1")).toBe("a1");
    expect(nested.read("p", "B")).toBe("b");
    // The introduction is read alone, though every heading of the page is under its title.
    expect(nested.read("p", "P")).toBe("Intro.");
    // The list shows which section holds which.
    expect(nested.sectionList("p")).toBe("- P\n- A\n  - A1\n  - A2\n- B");
  });

  test("returns a long section in full so the caller decides how to clip it", () => {
    expect(docs.read("reference/long", "Big section")!.length).toBe(LONG_SECTION.length);
  });
});

describe("DocsPages — headings", () => {
  const page = (path: string, title: string, body: string, description = "") => ({ path, title, description, body });

  test("gives sibling headings of the same level the same parent", () => {
    const docs = new DocsPages([
      page(
        "ops/cast",
        "Type Casting",
        "### Input Properties\nmarker one\n\n### Output Ports\nmarker two\n\n### Notes\nmarker three"
      ),
    ]);
    // The whole page writes a heading with one # more than it has headings above it.
    expect(docs.page("ops/cast")).toBe(
      "## Input Properties\n\nmarker one\n\n## Output Ports\n\nmarker two\n\n## Notes\n\nmarker three"
    );
    for (const [name, text] of [
      ["Input Properties", "marker one"],
      ["Output Ports", "marker two"],
      ["Notes", "marker three"],
    ]) {
      expect(docs.read("ops/cast", name)).toBe(text);
    }
  });

  test("nests a deeper heading under the nearest shallower one and pops back out", () => {
    const body = [
      "## Install",
      "marker a",
      "### On Linux",
      "marker b",
      "### On macOS",
      "marker c",
      "## Run",
      "marker d",
      "# Appendix",
      "marker e",
      "### Deep under appendix",
      "marker f",
    ].join("\n");
    const docs = new DocsPages([page("guide", "Guide", body)]);
    expect(docs.page("guide")).toBe(
      [
        "## Install\n\nmarker a",
        "### On Linux\n\nmarker b",
        "### On macOS\n\nmarker c",
        "## Run\n\nmarker d",
        "## Appendix\n\nmarker e",
        "### Deep under appendix\n\nmarker f",
      ].join("\n\n")
    );
  });

  test("splits at heading levels one to three only", () => {
    const docs = new DocsPages([page("p", "P", "## Two\nalpha\n#### Four\nbeta\n##### Five\ngamma")]);
    expect(docs.sectionList("p")).toBe("- Two");
    expect(docs.read("p", "Two")).toBe("alpha\n#### Four\nbeta\n##### Five\ngamma");
  });

  test("names a heading by its link text and without backslash escapes", () => {
    const docs = new DocsPages([
      page(
        "_index",
        "Texera Documentation",
        "Welcome.\n\n## 📚 [Getting Started](/docs/getting-started/)\nNew here.\n\n## 4\\. Accessing the Texera UI\nOpen the browser.\n\n## The `read_doc` tool\nReads."
      ),
    ]);
    expect(docs.sectionList("_index")).toBe(
      "- Texera Documentation\n- 📚 Getting Started\n- 4. Accessing the Texera UI\n- The `read_doc` tool"
    );
  });

  test("finds a section by its name whatever the case, punctuation or emoji", () => {
    const docs = new DocsPages([
      page(
        "_index",
        "Docs",
        "Welcome.\n\n## 📚 [Getting Started](/docs/getting-started/)\nNew here.\n\n## 4\\. Accessing the Texera UI\nOpen the browser."
      ),
    ]);
    for (const name of ["📚 Getting Started", "Getting Started", "getting started", " GETTING-STARTED "]) {
      expect(docs.read("_index", name)).toBe("New here.");
    }
    for (const name of ["4. Accessing the Texera UI", "4\\. Accessing the Texera UI", "4 accessing the texera ui"]) {
      expect(docs.read("_index", name)).toBe("Open the browser.");
    }
    expect(docs.read("_index", "Getting")).toBeUndefined();
    expect(docs.read("_index", "xxGetting Started")).toBeUndefined();
  });

  test("numbers later sections that share a name so each can be read", () => {
    const docs = new DocsPages([
      page(
        "ops/join",
        "Hash Join",
        "Joins two inputs.\n\n## Hash Join\nThe operator.\n\n## Example\nFirst.\n\n## Example\nSecond.\n\n## example\nThird."
      ),
    ]);
    expect(docs.sectionList("ops/join")).toBe("- Hash Join\n- Hash Join (2)\n- Example\n- Example (2)\n- example (3)");
    expect(docs.read("ops/join", "Hash Join")).toBe("Joins two inputs.");
    expect(docs.read("ops/join", "Hash Join (2)")).toBe("The operator.");
    expect(docs.read("ops/join", "Example")).toBe("First.");
    expect(docs.read("ops/join", "Example (2)")).toBe("Second.");
    expect(docs.read("ops/join", "example (3)")).toBe("Third.");
  });
});

describe("DocsPages — text shown to the reader", () => {
  const page = (path: string, title: string, body: string, description = "") => ({ path, title, description, body });

  test("removes HTML comments and images outside code fences", () => {
    const body = [
      "<!-- Generated: 2026-04-25 -->",
      "Intro <!-- inline --> text.",
      "<!--",
      "multi-line",
      "-->",
      '<img width="1600" src="/images/a.png" />',
      'Before <img src="/images/b.png"> after.',
      "![Texera Login](/images/login.png)",
      "See ![the icon](/images/icon.png) and [the guide](https://example.com/guide).",
      "```html",
      "<!-- kept -->",
      '<img src="kept.png">',
      "![kept](kept.png)",
      "```",
    ].join("\n");
    const text = new DocsPages([page("p", "P", body)]).read("p", "P")!;
    expect(text).toBe(
      [
        "Intro  text.",
        "Before  after.",
        "See  and [the guide](https://example.com/guide).",
        "```html",
        "<!-- kept -->",
        '<img src="kept.png">',
        "![kept](kept.png)",
        "```",
      ].join("\n")
    );
  });

  test("drops a comment before the page is split, so a heading inside one starts no section", () => {
    const docs = new DocsPages([
      page(
        "p",
        "P",
        "intro\n\n<!--\n## Hidden\nsecret text\n-->\n\n## Real\nreal text\n<!--\n### Also hidden\n-->\nmore"
      ),
    ]);
    expect(docs.sectionList("p")).toBe("- P\n- Real");
    expect(docs.page("p")).toBe("intro\n\n## Real\n\nreal text\nmore");
    expect(docs.read("p", "Hidden")).toBeUndefined();
  });

  test("introduces a page whose introduction is only generator comments by its description", () => {
    const docs = new DocsPages([
      page(
        "ops/_index",
        "Operators",
        "<!-- Generated: 2026 -->\n<!-- Total Operators: 162 -->\n\n## Quick Links\nLinks.",
        "All operators"
      ),
    ]);
    expect(docs.read("ops/_index", "Operators")).toBe("All operators");
  });

  test("returns a whole page as its introduction followed by each section under its heading", () => {
    const docs = new DocsPages([
      page("p", "Page", "Intro.\n\n## First\nOne.\n\n### Nested\nTwo.\n\n## Second\nThree."),
    ]);
    expect(docs.page("p")).toBe("Intro.\n\n## First\n\nOne.\n\n### Nested\n\nTwo.\n\n## Second\n\nThree.");
    expect(docs.page("nope")).toBeUndefined();
  });

  test("starts a whole page with a heading when the page has no introduction", () => {
    const docs = new DocsPages([page("p", "Page", "## Only\nBody.")]);
    expect(docs.page("p")).toBe("## Only\n\nBody.");
  });
});

describe("DocsPages — path lookup details", () => {
  const page = (path: string, title: string) => ({ path, title, description: "", body: "x" });
  const docs = new DocsPages([
    page("overview", "Overview"),
    page("getting-started/install", "Install"),
    page("Guide", "Upper"),
    page("guide", "Lower"),
  ]);

  test("ignores a query string, a ./ prefix and doubled slashes", () => {
    expect(docs.resolve("overview?x=1")).toBe("overview");
    expect(docs.resolve("./overview")).toBe("overview");
    expect(docs.resolve("getting-started//install")).toBe("getting-started/install");
    expect(docs.resolve("./getting-started/./install/")).toBe("getting-started/install");
  });

  test("accepts the published link whatever the case of the site prefix", () => {
    expect(docs.resolve("HTTPS://TEXERA.APACHE.ORG/docs/latest/overview/")).toBe("overview");
  });

  test("prefers the page whose case matches when two paths differ only by case", () => {
    expect(docs.resolve("Guide")).toBe("Guide");
    expect(docs.resolve("guide")).toBe("guide");
    expect(docs.resolve("GUIDE")).toBe("Guide");
  });
});

describe("DocsPages — inline code", () => {
  const page = (path: string, title: string, body: string, description = "") => ({ path, title, description, body });

  test("keeps tag-like text inside an inline code span", () => {
    const docs = new DocsPages([
      page("p", "P", 'Write `<img src="zebra.png">` or `<!-- quagga -->` in markdown.\n<!-- real comment -->'),
    ]);
    expect(docs.read("p", "P")).toBe('Write `<img src="zebra.png">` or `<!-- quagga -->` in markdown.');
  });
});

describe("DocsPages — finding a section", () => {
  const page = (path: string, title: string, body: string, description = "") => ({ path, title, description, body });

  test("tells two sections of the same name apart by the number the later one gets", () => {
    const docs = new DocsPages([
      page("p", "P", "## Install\ni\n### Linux\ninstall on linux\n## Uninstall\nu\n### Linux\nremove on linux"),
    ]);
    expect(docs.sectionList("p")).toBe("- Install\n  - Linux\n- Uninstall\n  - Linux (2)");
    expect(docs.read("p", "Linux")).toBe("install on linux");
    expect(docs.read("p", "Linux (2)")).toBe("remove on linux");
    expect(docs.read("p", "Uninstall")).toBe("u\n\n### Linux (2)\n\nremove on linux");
  });

  test("reads a heading that has ' > ' in its name by that name, and takes no path of headings", () => {
    const docs = new DocsPages([page("p", "Page", "## Export\nplain export\n\n## File > Export\nfile menu export")]);
    expect(docs.read("p", "File > Export")).toBe("file menu export");
    expect(docs.read("p", "Export")).toBe("plain export");
    // The section list gives names, so a name is all a section is asked by.
    expect(docs.read("p", "Page > Export")).toBeUndefined();
  });

  test("does not take one name for another that differs only in + or #", () => {
    const sharp = new DocsPages([page("p", "P", "## C#\nsharp")]);
    expect(sharp.read("p", "C++")).toBeUndefined();
    expect(sharp.read("p", "c#")).toBe("sharp");
    const both = new DocsPages([page("p", "P", "## C#\nsharp\n\n## C++\nplus")]);
    expect(both.sectionList("p")).toBe("- C#\n- C++");
    expect(both.read("p", "C++")).toBe("plus");
    expect(both.read("p", "C#")).toBe("sharp");
  });

  test("matches a name of only symbols exactly or not at all", () => {
    const docs = new DocsPages([page("p", "P", "## 📚\nbooks\n\n## ***\nstars")]);
    expect(docs.sectionList("p")).toBe("- 📚\n- ***");
    expect(docs.read("p", "📚")).toBe("books");
    expect(docs.read("p", "!!!")).toBeUndefined();
    expect(docs.read("p", "🎓")).toBeUndefined();
  });

  test("prefers an exact name over one that only matches without punctuation", () => {
    const docs = new DocsPages([page("p", "P", "## Set-up\nwith a hyphen\n\n## Set up\nwith a space")]);
    expect(docs.read("p", "Set up")).toBe("with a space");
    expect(docs.read("p", "set-up")).toBe("with a hyphen");
    expect(docs.read("p", "SET_UP")).toBe("with a hyphen");
  });

  test("drops a closing run of # from a heading only when a space comes before it", () => {
    const docs = new DocsPages([page("p", "P", "## Closed ##\none\n\n## F#\ntwo")]);
    expect(docs.sectionList("p")).toBe("- Closed\n- F#");
  });

  test("accepts a name written with its markdown heading marks", () => {
    const docs = new DocsPages([page("p", "P", "## Getting Started\nbegin")]);
    expect(docs.read("p", "## Getting Started")).toBe("begin");
  });

  test("reads a heading whose own name starts with a hash mark", () => {
    const docs = new DocsPages([page("p", "P", "## # of workers\ncount\n\n## Getting Started\nbegin")]);
    expect(docs.read("p", "# of workers")).toBe("count");
    expect(docs.read("p", "## # of workers")).toBe("count");
    expect(docs.read("p", "## Getting Started")).toBe("begin");
  });
});

describe("DocsPages — a heading with no text of its own", () => {
  const page = (path: string, title: string, body: string, description = "") => ({ path, title, description, body });
  const body = [
    "Intro.",
    "## 5. Troubleshooting",
    "### File Upload Error",
    "forward the port",
    "### Port in use",
    "stop the other process",
    "## Next steps",
    "read more",
  ].join("\n");
  const docs = new DocsPages([page("k8s", "Run on Kubernetes", body)]);

  test("is listed among the sections", () => {
    expect(docs.sectionList("k8s")).toBe(
      "- Run on Kubernetes\n- 5. Troubleshooting\n  - File Upload Error\n  - Port in use\n- Next steps"
    );
  });

  test("reads as the sections under it", () => {
    expect(docs.read("k8s", "5. Troubleshooting")).toBe(
      "### File Upload Error\n\nforward the port\n\n### Port in use\n\nstop the other process"
    );
  });

  test("is shown as a heading line in the whole page", () => {
    expect(docs.page("k8s")).toBe(
      [
        "Intro.",
        "## 5. Troubleshooting",
        "### File Upload Error\n\nforward the port",
        "### Port in use\n\nstop the other process",
        "## Next steps\n\nread more",
      ].join("\n\n")
    );
  });

  test("reads without a heading under it that has no text below it either", () => {
    const nested = new DocsPages([
      page("n", "N", ["## Outer", "### Middle", "#### not a split", "### Empty middle", "## After", "text"].join("\n")),
    ]);
    expect(nested.sectionList("n")).toBe("- Outer\n  - Middle\n- After");
    expect(nested.read("n", "Outer")).toBe("### Middle\n\n#### not a split");
    expect(nested.read("n", "Middle")).toBe("#### not a split");
  });

  test("is dropped when nothing under it has text either", () => {
    const empty = new DocsPages([page("e", "E", ["## Hollow", "### Also hollow", "## Real", "text"].join("\n"))]);
    expect(empty.sectionList("e")).toBe("- Real");
    expect(empty.read("e", "Hollow")).toBeUndefined();
    expect(empty.page("e")).toBe("## Real\n\ntext");
  });

  test("keeps a chain of headings without text down to the one that has some", () => {
    const deep = new DocsPages([page("d", "D", ["# Top", "## Mid", "### Leaf", "leaf text"].join("\n"))]);
    expect(deep.sectionList("d")).toBe("- Top\n  - Mid\n    - Leaf");
    expect(deep.read("d", "Top")).toBe("### Mid\n\n#### Leaf\n\nleaf text");
    expect(deep.read("d", "Mid")).toBe("#### Leaf\n\nleaf text");
    expect(deep.page("d")).toBe("## Top\n\n### Mid\n\n#### Leaf\n\nleaf text");
  });
});

describe("DocsPages — fenced code blocks", () => {
  const read = (...lines: string[]) =>
    new DocsPages([{ path: "p", title: "P", description: "", body: lines.join("\n") }]);

  test("keeps a block opened with ~~~ whole, with a ``` line, a # line and an image inside it", () => {
    const docs = read("Intro.", "~~~markdown", "```", "# not a heading", "![kept](kept.png)", "~~~", "## Real", "text");
    expect(docs.sectionList("p")).toBe("- P\n- Real");
    expect(docs.read("p", "P")).toBe("Intro.\n~~~markdown\n```\n# not a heading\n![kept](kept.png)\n~~~");
  });

  test("does not end a block at a shorter fence, so a block can show a fenced block", () => {
    const block = ["````markdown", "```python", "# a comment", "```", "## still code", "[a](../b/)", "````"];
    const docs = read("Intro.", ...block, "## Real", "text");
    expect(docs.sectionList("p")).toBe("- P\n- Real");
    expect(docs.read("p", "P")).toBe(["Intro.", ...block].join("\n"));
    expect(docs.read("p", "Real")).toBe("text");
  });

  test("ends a block at a longer fence of the same character", () => {
    const docs = read("Intro.", "```bash", "kubectl get pods", "````", "## Real", "[a link](../other/)");
    expect(docs.sectionList("p")).toBe("- P\n- Real");
    expect(docs.read("p", "Real")).toBe(`[a link](${DOCS_SITE_BASE}/other/)`);
  });

  test("does not end a block at a fence that has text after it", () => {
    const docs = read("Intro.", "```", "```python", "## still code", "```", "## Real", "text");
    expect(docs.sectionList("p")).toBe("- P\n- Real");
    expect(docs.read("p", "P")).toBe("Intro.\n```\n```python\n## still code\n```");
  });

  test("takes a line of inline code written with three backticks as text, not as the start of a block", () => {
    const docs = read("Intro.", "```pip install texera``` installs it.", "## Real", "[a link](../other/)");
    expect(docs.sectionList("p")).toBe("- P\n- Real");
    expect(docs.read("p", "P")).toBe("Intro.\n```pip install texera``` installs it.");
    expect(docs.read("p", "Real")).toBe(`[a link](${DOCS_SITE_BASE}/other/)`);
  });

  test("treats the rest of a page as code when a block is never closed", () => {
    const docs = read("Intro.", "```bash", "echo hi", "## not a heading");
    expect(docs.sectionList("p")).toBe("- P");
    expect(docs.page("p")).toBe("Intro.\n```bash\necho hi\n## not a heading");
  });
});

describe("resolveDocLinks", () => {
  const OPERATOR_PAGE = "reference/operators/visualization/nested-table";

  test("maps a site-relative /docs link onto the published base", () => {
    expect(resolveDocLinks("[Guide](/docs/getting-started/run-on-kubernetes/)", "security/_index")).toBe(
      `[Guide](${DOCS_SITE_BASE}/getting-started/run-on-kubernetes/)`
    );
  });

  test("keeps a /docs/latest link and other site-absolute paths on the site origin", () => {
    expect(resolveDocLinks("[a](/docs/latest/tutorials/)", "overview")).toBe(
      "[a](https://texera.apache.org/docs/latest/tutorials/)"
    );
    expect(resolveDocLinks("![shot](/images/github-assets/a.png)", "overview")).toBe(
      "![shot](https://texera.apache.org/images/github-assets/a.png)"
    );
  });

  test("resolves a page-relative link against the page's published URL", () => {
    expect(resolveDocLinks("[Home](../)", "reference/operators/output-modes")).toBe(
      `[Home](${DOCS_SITE_BASE}/reference/operators/)`
    );
    expect(resolveDocLinks("[modes](../../output-modes/#single-snapshot)", OPERATOR_PAGE)).toBe(
      `[modes](${DOCS_SITE_BASE}/reference/operators/output-modes/#single-snapshot)`
    );
  });

  test("resolves a bare relative link on an _index page against its directory", () => {
    expect(resolveDocLinks("[Data Input](data-input/)", "reference/operators/_index")).toBe(
      `[Data Input](${DOCS_SITE_BASE}/reference/operators/data-input/)`
    );
    expect(resolveDocLinks("[Start](getting-started/)", "_index")).toBe(`[Start](${DOCS_SITE_BASE}/getting-started/)`);
  });

  test("resolves an anchor-only link against the page itself", () => {
    expect(resolveDocLinks("[roles](#user-roles)", "security/_index")).toBe(
      `[roles](${DOCS_SITE_BASE}/security/#user-roles)`
    );
  });

  test("resolves a link to a markdown source file relative to the file's directory", () => {
    expect(resolveDocLinks("[udf](guide-to-use-python-udf.md)", "tutorials/first-workflow")).toBe(
      `[udf](${DOCS_SITE_BASE}/tutorials/guide-to-use-python-udf/)`
    );
    expect(resolveDocLinks("[sec](../security/_index.md#roles)", "tutorials/first-workflow")).toBe(
      `[sec](${DOCS_SITE_BASE}/security/#roles)`
    );
  });

  test("leaves external links and other schemes alone", () => {
    const text =
      "[a](https://example.com/x) [b](http://localhost:8080) [c](mailto:dev@texera.apache.org) [d](//cdn.example.com/lib.js)";
    expect(resolveDocLinks(text, OPERATOR_PAGE)).toBe(text);
  });

  test("maps /docs/latest without a trailing slash onto the site origin", () => {
    expect(resolveDocLinks("[root](/docs/latest)", "overview")).toBe("[root](https://texera.apache.org/docs/latest)");
  });

  test("resolves a target written in angle brackets", () => {
    expect(resolveDocLinks("[up](<../>)", "tutorials/first-workflow")).toBe(`[up](<${DOCS_SITE_BASE}/tutorials/>)`);
  });

  test("keeps a link title and resolves every link on a line", () => {
    expect(resolveDocLinks('[a](../ "Up") and [b](#x)', "tutorials/first-workflow")).toBe(
      `[a](${DOCS_SITE_BASE}/tutorials/ "Up") and [b](${DOCS_SITE_BASE}/tutorials/first-workflow/#x)`
    );
  });

  test("does not touch links inside a fenced code block", () => {
    const text = ["before [a](../)", "```md", "[b](../)", "```", "~~~", "[c](../)", "~~~", "after [d](../)"].join("\n");
    const out = resolveDocLinks(text, "tutorials/first-workflow").split("\n");
    expect(out[0]).toBe(`before [a](${DOCS_SITE_BASE}/tutorials/)`);
    expect(out[2]).toBe("[b](../)");
    expect(out[5]).toBe("[c](../)");
    expect(out[7]).toBe(`after [d](${DOCS_SITE_BASE}/tutorials/)`);
  });

  test("returns text without links unchanged", () => {
    expect(resolveDocLinks("plain text (with parens) and [brackets]", "overview")).toBe(
      "plain text (with parens) and [brackets]"
    );
  });
});

describe("DocsPages — links and paths", () => {
  const page = (path: string, title: string, body: string, description = "") => ({ path, title, description, body });
  const filler = (dir: string, count: number) =>
    Array.from({ length: count }, (_, i) => page(`${dir}/page-${i + 1}`, `Page ${i + 1}`, "Text."));

  const tree = new DocsPages([
    page("_index", "Texera Documentation", "Start with [Getting Started](/docs/getting-started/)."),
    page("overview", "Overview", "What Texera is."),
    page("getting-started/_index", "Getting Started", "Install and launch Texera."),
    page("getting-started/AccessLogin", "Access/Login to Texera", "## Sign in\nUse the login form."),
    page("getting-started/install", "Install Texera", "Run the installer."),
    page("reference/operators/_index", "Operators", "All operators, see [Data Input](data-input/)."),
    page(
      "reference/operators/output-modes",
      "Output Port Modes",
      "[← Home](../)\n\nPorts advertise a mode. See [files](files/data.csv).\n\n## Set Snapshot\nRe-emits."
    ),
    page("reference/operators/data-input/_index", "Data Input", "Operators that read data."),
    page(
      "reference/operators/data-input/csv-file-scan",
      "CSV File Scan",
      [
        "[Home](../../) > [Data Input](../)",
        "",
        "Reads a CSV file. See [output modes](../../output-modes/#set-snapshot) and the [zebra guide](../zebra-crossing/).",
        "",
        "```python",
        "[Home](../../) > [Data Input](../)",
        "```",
      ].join("\n")
    ),
    ...filler("reference/operators/visualization", 3),
    page("tutorials/guide", "Guide", "A [link](other.md)."),
    page(
      "tutorials/download",
      "Download",
      "[Home](../) > [Tutorials](../) > Download\n\n[Sample data](files/data.csv)"
    ),
  ]);

  test("stores section text with links resolved to published URLs", () => {
    expect(tree.read("_index", "Texera Documentation")).toBe(
      `Start with [Getting Started](${DOCS_SITE_BASE}/getting-started/).`
    );
    expect(tree.read("reference/operators/_index", "Operators")).toContain(
      `[Data Input](${DOCS_SITE_BASE}/reference/operators/data-input/)`
    );
    expect(tree.read("tutorials/guide", "Guide")).toBe(`A [link](${DOCS_SITE_BASE}/tutorials/other/).`);
  });

  test("drops a breadcrumb line but keeps the same text inside a code fence", () => {
    const text = tree.read("reference/operators/data-input/csv-file-scan", "CSV File Scan")!;
    expect(text.startsWith("Reads a CSV file.")).toBe(true);
    expect(text.match(/\[Home\]/g)).toHaveLength(1);
    expect(text).toContain("```python\n[Home](../../) > [Data Input](../)\n```");
  });

  test("drops a lone up link and a breadcrumb that ends in the page name", () => {
    expect(tree.read("reference/operators/output-modes", "Output Port Modes")).toBe(
      `Ports advertise a mode. See [files](${DOCS_SITE_BASE}/reference/operators/output-modes/files/data.csv).`
    );
    expect(tree.read("tutorials/download", "Download")).toBe(
      `[Sample data](${DOCS_SITE_BASE}/tutorials/download/files/data.csv)`
    );
  });

  test("keeps a line whose only link does not point up the tree", () => {
    expect(tree.read("tutorials/download", "Download")).toContain("[Sample data](");
    expect(tree.read("_index", "Texera Documentation")).toContain("[Getting Started](");
  });

  describe("a page whose introduction is empty once the breadcrumb is gone", () => {
    const operators = new DocsPages([
      page(
        "ops/distinct",
        "Distinct",
        "[Home](../../) > [Data Cleaning](../)\n\n### Input Properties\nNo properties.",
        "Remove duplicate rows"
      ),
      page("ops/limit", "Limit", "### Input Properties\nlimit: how many rows to keep.", "Keep the first N rows"),
      page("ops/bare", "Bare", "### Input Properties\nNothing here."),
      page("ops/empty", "Empty", "", "Only a description"),
    ]);

    test("uses the description as the introduction", () => {
      expect(operators.sectionList("ops/distinct")).toBe("- Distinct\n- Input Properties");
      expect(operators.read("ops/distinct", "Distinct")).toBe("Remove duplicate rows");
      expect(operators.sectionList("ops/empty")).toBe("- Empty");
      expect(operators.read("ops/empty", "Empty")).toBe("Only a description");
    });

    test("adds no introduction to a page that has neither text nor description before its first heading", () => {
      expect(operators.sectionList("ops/bare")).toBe("- Input Properties");
    });
  });

  describe("resolve", () => {
    test("returns the canonical path for an exact, slashed, .md or differently cased path", () => {
      expect(tree.resolve("getting-started/install")).toBe("getting-started/install");
      expect(tree.resolve("/getting-started/install/")).toBe("getting-started/install");
      expect(tree.resolve("getting-started/install.md")).toBe("getting-started/install");
      expect(tree.resolve("getting-started/accesslogin")).toBe("getting-started/AccessLogin");
      expect(tree.resolve("GETTING-STARTED/ACCESSLOGIN.MD")).toBe("getting-started/AccessLogin");
    });

    test("resolves a directory to its _index page and the empty path to the root page", () => {
      expect(tree.resolve("getting-started")).toBe("getting-started/_index");
      expect(tree.resolve("getting-started/")).toBe("getting-started/_index");
      expect(tree.resolve("Reference/Operators")).toBe("reference/operators/_index");
      expect(tree.resolve("")).toBe("_index");
      expect(tree.resolve("/")).toBe("_index");
    });

    test("accepts a published URL or a /docs path, with or without an anchor", () => {
      expect(tree.resolve(`${DOCS_SITE_BASE}/getting-started/AccessLogin/`)).toBe("getting-started/AccessLogin");
      expect(tree.resolve(`${DOCS_SITE_BASE}/reference/operators/output-modes/#set-snapshot`)).toBe(
        "reference/operators/output-modes"
      );
      expect(tree.resolve("/docs/getting-started/")).toBe("getting-started/_index");
      expect(tree.resolve("/docs/latest/overview/")).toBe("overview");
      expect(tree.resolve(`${DOCS_SITE_BASE}/`)).toBe("_index");
    });

    test("accepts a link with a release in it, in lower case, as the browser shows a published page", () => {
      // The site forwards /docs/latest/ to the current release and writes the path in lower case.
      const origin = new URL(DOCS_SITE_BASE).origin;
      expect(tree.resolve(`${origin}/docs/v1.3.0/getting-started/accesslogin/`)).toBe("getting-started/AccessLogin");
      expect(tree.resolve("/docs/v1.3.0/overview/")).toBe("overview");
      expect(tree.resolve("docs/v2.0.0-rc1/reference/operators/#quick-links")).toBe("reference/operators/_index");
      expect(tree.resolve(`${origin}/docs/v1.3.0/`)).toBe("_index");
      // A directory without an _index page is named the same ways.
      expect(tree.directory(`${origin}/docs/v1.3.0/tutorials/`)).toBe("tutorials");
      expect(tree.directory("/docs/latest/reference")).toBe("reference");
      expect(tree.directory(`${DOCS_SITE_BASE}/reference/`)).toBe("reference");
      // Only "latest" or a release stands between /docs/ and the page.
      expect(tree.resolve("/docs/other/overview/")).toBeUndefined();
      expect(tree.resolve("/docs/vnext/overview/")).toBeUndefined();
    });

    test("returns undefined for a page that does not exist", () => {
      expect(tree.resolve("getting-started/quickstart")).toBeUndefined();
      expect(tree.resolve("../../etc/passwd")).toBeUndefined();
      expect(tree.resolve("reference")).toBeUndefined();
      expect(tree.resolve("https://example.com/getting-started/install")).toBeUndefined();
    });

    test("gives the page's link under /docs/latest/ and in the path's own case, however the page was asked for", () => {
      // The lower-case link of this page is not found on the site.
      const link = `${DOCS_SITE_BASE}/getting-started/AccessLogin/`;
      expect(link).toBe("https://texera.apache.org/docs/latest/getting-started/AccessLogin/");
      expect(tree.url(tree.resolve("getting-started/accesslogin")!)).toBe(link);
      expect(tree.url(tree.resolve("https://texera.apache.org/docs/v1.3.0/getting-started/accesslogin/")!)).toBe(link);
    });
  });

  describe("directory and children", () => {
    test("names a directory without an _index page, whatever the case or slashes", () => {
      expect(tree.directory("reference")).toBe("reference");
      expect(tree.directory("/Reference/")).toBe("reference");
      expect(tree.directory("tutorials")).toBe("tutorials");
      expect(tree.directory("")).toBe("");
      expect(tree.directory("getting-started/install")).toBeUndefined();
      expect(tree.directory("nope")).toBeUndefined();
    });

    test("lists the pages directly under a directory without its _index page", () => {
      const { pages, dirs } = tree.children("getting-started");
      expect(pages.map(p => p.path)).toEqual(["getting-started/AccessLogin", "getting-started/install"]);
      expect(dirs).toEqual([]);
    });

    test("lists sub-directories with their page count and _index title", () => {
      const { pages, dirs } = tree.children("reference/operators");
      expect(pages.map(p => p.path)).toEqual(["reference/operators/output-modes"]);
      expect(dirs).toEqual([
        { path: "reference/operators/data-input", pageCount: 2, title: "Data Input" },
        { path: "reference/operators/visualization", pageCount: 3, title: undefined },
      ]);
    });

    test("lists the top level for the root", () => {
      const { pages, dirs } = tree.children("");
      expect(pages.map(p => p.path)).toEqual(["overview"]);
      expect(dirs.map(d => `${d.path}:${d.pageCount}`)).toEqual(["getting-started:3", "reference:7", "tutorials:2"]);
    });

    test("returns nothing for a directory that does not exist", () => {
      expect(tree.children("nope")).toEqual({ pages: [], dirs: [] });
    });
  });

  describe("closest", () => {
    test("ranks pages sharing words with the requested path, best first", () => {
      expect(tree.closest("getting-started/login").map(p => p.path)[0]).toBe("getting-started/AccessLogin");
      expect(tree.closest("operators/csv-scan").map(p => p.path)[0]).toBe(
        "reference/operators/data-input/csv-file-scan"
      );
    });

    test("compares words in any case, and splits a camelCase name into its words", () => {
      // The page's own name is one camelCase word, and so may the requested one be.
      expect(tree.closest("LOGIN").map(p => p.path)).toEqual(["getting-started/AccessLogin"]);
      expect(tree.closest("CSVFileScan").map(p => p.path)[0]).toBe("reference/operators/data-input/csv-file-scan");
    });

    test("honours the limit and returns nothing when no word is shared", () => {
      expect(tree.closest("reference/operators/visualization/page", 2)).toHaveLength(2);
      expect(tree.closest("zzzz/qqqq")).toEqual([]);
      expect(tree.closest("")).toEqual([]);
      // A word of one character is not compared.
      expect(tree.closest("a/b/c")).toEqual([]);
    });

    test("compares a link of the published site without the site and the version in it", () => {
      const pages = new DocsPages([
        { path: "install/docker", title: "Installing Apache Texera using Docker", description: "", body: "text" },
        { path: "examples/_index", title: "Examples", description: "", body: "text" },
      ]);
      // "texera" and "apache" are in the link of every page, so they do not say which page is meant.
      const link = "https://texera.apache.org/docs/latest/examples/text-analytics/";
      expect(pages.closest(link).map(p => p.path)).toEqual(["examples/_index"]);
      expect(pages.closest("/docs/v1.3.0/examples/text-analytics/").map(p => p.path)).toEqual(["examples/_index"]);
    });
  });
});

describe("loadDocsPages — a folder that cannot be read", () => {
  test("gives null, warns once with the error and does not throw", () => {
    const dir = mkdtempSync(join(tmpdir(), "texera-docs-locked-"));
    writeFileSync(join(dir, "a.md"), "# A\ntext");
    chmodSync(dir, 0o000);
    try {
      try {
        // Windows, and a run as root, read the folder all the same: there is nothing to check.
        readdirSync(dir);
        return;
      } catch {
        // Not readable, as the test needs it.
      }
      const log = recordingLog();
      expect(loadDocsPages(dir, log)).toBeNull();
      expect(log.warned).toEqual([[{ dir, err: expect.any(Error) }, "cannot read the documentation directory"]]);
    } finally {
      chmodSync(dir, 0o700);
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("getDocsPages", () => {
  test("reads the repository's docs folder when TEXERA_DOCS_DIR is not set", () => {
    const dir = EnvSchema.parse({}).TEXERA_DOCS_DIR;
    // The folder next to agent-service, wherever the service is started from.
    expect(existsSync(join(dir, "overview.md"))).toBe(true);
    expect(existsSync(join(dir, "..", "agent-service", "package.json"))).toBe(true);
    expect(EnvSchema.parse({ TEXERA_DOCS_DIR: "/somewhere/else" }).TEXERA_DOCS_DIR).toBe("/somewhere/else");
    // An empty value, as `TEXERA_DOCS_DIR=` in a .env file gives, counts as unset.
    expect(EnvSchema.parse({ TEXERA_DOCS_DIR: "" }).TEXERA_DOCS_DIR).toBe(dir);
  });

  test("gives the pages of TEXERA_DOCS_DIR, or null when that folder has none", () => {
    const expected = loadDocsPages(env.TEXERA_DOCS_DIR, recordingLog());
    expect(getDocsPages()?.pages() ?? null).toEqual(expected?.pages() ?? null);
  });

  test("reads the folder once, so every agent in the process gets the same pages", () => {
    expect(getDocsPages()).toBe(getDocsPages());
  });
});
