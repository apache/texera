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

// The Texera documentation as the agent reads it: the markdown pages of the repository's docs
// folder, each split into sections at its headings, with links rewritten to the published site.
// The `read_doc` tool reads a page from here by its path, and the texera-docs skill lists the paths.

import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative, sep } from "node:path";
import type { Logger } from "pino";
import { z } from "zod";
import { env } from "../config/env";
import { createLogger } from "../logger";

/**
 * Base of the page links handed to the model. Each page under it is a stub on the published
 * site that forwards to the same page of the current release. A page added since that release
 * has no stub, so its link gives a 404 until a release that has the page is the current one.
 */
export const DOCS_SITE_BASE = "https://texera.apache.org/docs/latest";

const SITE_ORIGIN = new URL(DOCS_SITE_BASE).origin;

/**
 * Directories whose pages are left out: the pages for people who change Texera's code, which a user
 * of Texera does not ask the agent about, and the sources of the operator page generator, which the
 * published site does not have.
 */
const EXCLUDED_DIRS = new Set(["contribution-guidelines", "operator-reference"]);

interface DocsPage {
  path: string;
  title: string;
  description: string;
}

interface DocsDirectory {
  path: string;
  pageCount: number;
  title?: string;
}

/** The first `limit` UTF-16 units of text, one fewer when that would split a surrogate pair. */
export function cutText(text: string, limit: number): string {
  if (text.length <= limit) return text;
  const last = text.charCodeAt(limit - 1);
  return text.slice(0, last >= 0xd800 && last <= 0xdbff ? limit - 1 : limit);
}

/** The words of a path or a title, in lower case and with camelCase split: what `closest` compares. */
function words(text: string): string[] {
  return text
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2")
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter(word => word.length > 1);
}

function stripAsfHeader(markdown: string): string {
  const trimmed = markdown.trimStart();
  if (!trimmed.startsWith("<!--")) return markdown;
  const end = trimmed.indexOf("-->");
  return end === -1 ? markdown : trimmed.slice(end + 3);
}

/**
 * A value of the frontmatter as one line of text, absent when it is empty. As for a skill, a value
 * that YAML reads as something other than text, such as `2026` or `true`, is refused and not turned
 * into text.
 */
const OneLine = z.string().transform(text => text.replace(/\s+/g, " ").trim() || undefined);

/** The two fields a page is listed with. A page may have neither, and has other keys that are not read. */
const Frontmatter = z.object({ title: OneLine.nullish(), description: OneLine.nullish() });

/**
 * A page's title and description from its frontmatter, and the text after it. Throws when the
 * frontmatter is not valid YAML, is not a mapping, or gives one of the two fields as something
 * other than text; the parser's or the schema's error is the cause.
 */
function parseFrontmatter(markdown: string): { title?: string; description?: string; body: string } {
  const trimmed = markdown.trimStart();
  // A line of three hyphens opens and closes it; spaces after them do not count.
  const match = trimmed.match(/^---[ \t]*\r?\n([\s\S]*?)\r?\n---[ \t]*(?:\r?\n|$)/);
  if (!match) return { body: trimmed };
  let yaml: unknown;
  try {
    yaml = Bun.YAML.parse(match[1]);
  } catch (cause) {
    throw new Error("the frontmatter is not valid YAML", { cause });
  }
  // Frontmatter that holds only comments is read as null, and gives neither field.
  const fields = Frontmatter.safeParse(yaml ?? {});
  if (!fields.success) {
    const { path, message } = fields.error.issues[0];
    throw new Error(`the frontmatter is not valid: ${[...path, message].join(": ")}`, { cause: fields.error });
  }
  const { title, description } = fields.data;
  return { title: title ?? undefined, description: description ?? undefined, body: trimmed.slice(match[0].length) };
}

/** Published URL of a page. An _index page is published at its directory. */
function docsPageUrl(path: string): string {
  if (path === "_index") return `${DOCS_SITE_BASE}/`;
  const dir = path.endsWith("/_index") ? path.slice(0, -"/_index".length) : path;
  return `${DOCS_SITE_BASE}/${dir}/`;
}

function resolveLinkTarget(target: string, pagePath: string): string {
  if (/^[a-z][a-z0-9+.-]*:/i.test(target) || target.startsWith("//")) return target;
  if (target.startsWith("#")) return `${docsPageUrl(pagePath)}${target}`;
  if (target === "/docs/latest" || target.startsWith("/docs/latest/")) return `${SITE_ORIGIN}${target}`;
  if (target.startsWith("/docs/")) return `${DOCS_SITE_BASE}${target.slice("/docs".length)}`;
  if (target.startsWith("/")) return `${SITE_ORIGIN}${target}`;
  try {
    const source = target.match(/^([^#?]*)\.md([#?].*)?$/);
    if (source) {
      // A link to a markdown file is relative to the directory of the file it is written in.
      const sourceDir = pagePath.includes("/") ? pagePath.slice(0, pagePath.lastIndexOf("/") + 1) : "";
      const file = new URL(source[1], `${DOCS_SITE_BASE}/${sourceDir}`).href;
      const page = file.endsWith("/_index") ? file.slice(0, -"_index".length) : `${file}/`;
      return `${page}${source[2] ?? ""}`;
    }
    return new URL(target, docsPageUrl(pagePath)).href;
  } catch {
    return target;
  }
}

/**
 * Tells of each line of a page, given in order, whether it is part of a fenced code block, the
 * fence lines included. A block ends at a fence of the character that opened it, at least as long
 * and with nothing after it, so a block can show a shorter fence or one of the other character.
 */
function codeBlockLines(): (line: string) => boolean {
  let open: { mark: string; length: number } | undefined;
  return line => {
    const fence = line.match(/^\s*(`{3,}|~{3,})(.*)$/);
    if (!fence) return open !== undefined;
    const [, run, rest] = fence;
    if (open === undefined) {
      // Backticks after an opening run of backticks make the line inline code, not a fence.
      if (run[0] === "`" && rest.includes("`")) return false;
      open = { mark: run[0], length: run.length };
    } else if (run[0] === open.mark && run.length >= open.length && rest.trim() === "") {
      open = undefined;
    }
    return true;
  };
}
const LINK_TARGET = /(\]\(\s*<?)([^)\s>]+)(>?(?:\s+"[^"]*")?\s*\))/g;
/** One or more links that only point up the tree, joined by ">", optionally ending in the page name. */
const BREADCRUMB = /^\[[^\]]+\]\((?:\.\.\/)+\)(?:\s*>\s*\[[^\]]+\]\((?:\.\.\/)+\))*(?:\s*>\s*[^[\]]+)?$/;

/** Applies a rewrite to each run of lines outside fenced code blocks. */
function mapProse(markdown: string, rewrite: (prose: string) => string): string {
  const out: string[] = [];
  let prose: string[] = [];
  const inCodeBlock = codeBlockLines();
  const flush = () => {
    if (prose.length > 0) out.push(rewrite(prose.join("\n")));
    prose = [];
  };
  for (const line of markdown.split(/\r?\n/)) {
    if (inCodeBlock(line)) {
      flush();
      out.push(line);
    } else {
      prose.push(line);
    }
  }
  flush();
  return out.join("\n");
}

/** Rewrites relative and site-relative link targets to the published URL they lead to. */
export function resolveDocLinks(markdown: string, pagePath: string): string {
  return mapProse(markdown, prose =>
    prose.replace(LINK_TARGET, (_, open, target, close) => `${open}${resolveLinkTarget(target, pagePath)}${close}`)
  );
}

const REMOVED = "\u0000";

/** Drops HTML comments and images, which only a browser can use. Inline code is left as it is. */
function dropHtmlNoise(markdown: string): string {
  return mapProse(markdown, prose =>
    prose
      .replace(/(`+)[^`\n]*\1|<!--[\s\S]*?-->|<img\b[^>]*>|!\[[^\]\n]*\]\([^)\n]*\)/gi, match =>
        match.startsWith("`") ? match : REMOVED
      )
      .split("\n")
      // A line that held nothing else goes with what was removed from it.
      .filter(line => !line.includes(REMOVED) || line.split(REMOVED).join("").trim() !== "")
      .join("\n")
      .split(REMOVED)
      .join("")
  );
}

function dropBreadcrumbs(markdown: string): string {
  return mapProse(markdown, prose =>
    prose
      .split("\n")
      .filter(line => !BREADCRUMB.test(line.trim()))
      .join("\n")
  );
}

/** A heading as it is shown and matched: link text instead of links, no backslash escapes. */
function cleanHeading(raw: string): string {
  return raw
    .replace(/!?\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/\\([\\`*_{}[\]()#+\-.!>~|])/g, "$1")
    .replace(/\s+/g, " ")
    .trim();
}

/** Form in which section names are compared loosely: case, punctuation and symbols other than + and # do not count. */
function sectionKey(name: string): string {
  return name
    .toLowerCase()
    .replace(/[^\p{L}\p{N}+#]+/gu, " ")
    .trim();
}

/** What makes two section names on a page the same name. */
function nameIdentity(name: string): string {
  return sectionKey(name) || name.toLowerCase();
}

interface Section {
  /** Page title, then the headings above the section, then its own name, unique on the page. */
  headingChain: string[];
  /** The section's own text, without the sections under it. Empty for a heading that has only those. */
  text: string;
  /** The section's name before numbering. */
  ownName: string;
}

function stripShortcodes(markdown: string): string {
  return markdown.replace(/\{\{%\s*\/?\s*pageinfo[^%]*%\}\}/g, "").replace(/\{\{<\s*\/?\s*alert[^>]*>\}\}/g, "");
}

/** Every section of a page in order, the introduction first, including those without text. */
function splitSections(pageTitle: string, body: string): { headingChain: string[]; text: string }[] {
  const all: { headingChain: string[]; text: string }[] = [];
  const chain: string[] = [pageTitle];
  // Level of each chain entry, so a heading closes every open heading of its own level or deeper.
  const levels: number[] = [0];
  let current = { headingChain: [...chain], text: "" };
  let buffer: string[] = [];
  const flush = () => {
    current.text = buffer.join("\n").trim();
    all.push(current);
    buffer = [];
  };
  const inCodeBlock = codeBlockLines();
  for (const line of body.split(/\r?\n/)) {
    const heading = inCodeBlock(line) ? null : line.match(/^(#{1,3})\s+(.+?)(?:\s+#+)?\s*$/);
    if (!heading) {
      buffer.push(line);
      continue;
    }
    flush();
    const level = heading[1].length;
    while (levels.length > 1 && levels[levels.length - 1] >= level) {
      levels.pop();
      chain.pop();
    }
    levels.push(level);
    chain.push(cleanHeading(heading[2]));
    current = { headingChain: [...chain], text: "" };
  }
  flush();
  return all;
}

/** Title of the first heading section on a page without frontmatter, if the page has one. */
function firstHeading(body: string): string | undefined {
  return splitSections("", body).find(s => s.headingChain.length > 1)?.headingChain[1];
}

/**
 * The markdown files under root, each with its path from there, in the order of their paths. A file
 * or a directory below root that cannot be read is left out with a warning.
 */
function readMarkdownFiles(root: string, log: Pick<Logger, "warn">): { rel: string; raw: string }[] {
  const files: { rel: string; raw: string }[] = [];
  const walk = (dir: string) => {
    for (const entry of readdirSync(dir)) {
      const full = join(dir, entry);
      const rel = relative(root, full).split(sep).join("/");
      try {
        if (statSync(full).isDirectory()) {
          if (!EXCLUDED_DIRS.has(rel)) walk(full);
        } else if (entry.endsWith(".md")) {
          files.push({ rel, raw: readFileSync(full, "utf8") });
        }
      } catch (err) {
        log.warn({ path: rel, err }, "left out of the documentation");
      }
    }
  };
  walk(root);
  return files.sort((a, b) => (a.rel < b.rel ? -1 : 1));
}

/** The pages of a docs directory, held in memory: each is looked up by its path and read by section. */
export class DocsPages {
  private readonly pageList: DocsPage[] = [];
  private readonly pageByPath = new Map<string, DocsPage>();
  private readonly pathByKey = new Map<string, string>();
  private readonly directoryByKey = new Map<string, string>([["", ""]]);
  private readonly sectionsByPath = new Map<string, Section[]>();

  /**
   * A page comes with the text after its frontmatter, as its file has it. Without a title it is
   * titled by its first heading, or by its path.
   */
  constructor(pages: { path: string; title?: string; description: string; body: string }[]) {
    for (const page of pages) {
      // Cleaned once, here. Comments go before the page is split, so a heading inside one starts no
      // section and is no title.
      const body = dropHtmlNoise(stripShortcodes(page.body));
      const title = page.title ?? firstHeading(body) ?? page.path;
      const entry = { path: page.path, title, description: page.description };
      this.pageList.push(entry);
      this.pageByPath.set(page.path, entry);
      if (!this.pathByKey.has(page.path.toLowerCase())) this.pathByKey.set(page.path.toLowerCase(), page.path);
      const segments = page.path.split("/");
      for (let depth = 1; depth < segments.length; depth++) {
        const dir = segments.slice(0, depth).join("/");
        this.directoryByKey.set(dir.toLowerCase(), dir);
      }
      const prepared = splitSections(title, body).map(({ headingChain, text: source }) => {
        const isIntroduction = headingChain.length === 1;
        let text = resolveDocLinks(dropBreadcrumbs(source), page.path).trim();
        if (text.length === 0 && isIntroduction) text = page.description;
        return { headingChain, isIntroduction, text };
      });
      // A heading without text of its own stays when a section under it stays.
      const kept = prepared.map(entry => entry.text.length > 0);
      for (let i = prepared.length - 1; i >= 0; i--) {
        if (kept[i] || prepared[i].isIntroduction) continue;
        const depth = prepared[i].headingChain.length;
        for (let j = i + 1; j < prepared.length && prepared[j].headingChain.length > depth; j++) {
          if (kept[j]) kept[i] = true;
        }
      }
      const sections: Section[] = prepared
        .filter((_, i) => kept[i])
        .map(({ headingChain, text }) => ({ headingChain, text, ownName: headingChain[headingChain.length - 1] }));
      // A page with nothing before its first heading is introduced by its description.
      if (sections[0]?.headingChain.length !== 1 && (page.description || sections.length === 0)) {
        sections.unshift({ headingChain: [title], text: page.description, ownName: title });
      }
      // A later section with a name already used on the page gets a number, so each can be read.
      const used = new Set<string>();
      for (const section of sections) {
        let name = section.ownName;
        for (let n = 2; used.has(nameIdentity(name)); n++) name = `${section.ownName} (${n})`;
        used.add(nameIdentity(name));
        section.headingChain = [...section.headingChain.slice(0, -1), name];
      }
      this.sectionsByPath.set(page.path, sections);
    }
  }

  pages(): DocsPage[] {
    return [...this.pageList];
  }

  private static nameOf(section: Section): string {
    return section.headingChain[section.headingChain.length - 1];
  }

  /** The names of a page's sections, one on a line, each indented under the section it is part of. */
  sectionList(path: string): string {
    return (this.sectionsByPath.get(path) ?? [])
      .map(section => `${"  ".repeat(Math.max(0, section.headingChain.length - 2))}- ${DocsPages.nameOf(section)}`)
      .join("\n");
  }

  url(path: string): string {
    return docsPageUrl(path);
  }

  /**
   * What a path may name, in the case it was given: itself, or what follows /docs/ or
   * /docs/<version>/ in a path or a link of the published site. The site forwards /docs/latest/
   * to the current release, so the link in a browser has that release in it, e.g. /docs/v1.3.0/.
   */
  private static candidates(input: string): string[] {
    let path = input.trim();
    if (path.toLowerCase().startsWith(SITE_ORIGIN.toLowerCase())) path = path.slice(SITE_ORIGIN.length);
    // Without anchor, query, empty or "." segments and .md.
    path = path
      .replace(/[#?].*$/, "")
      .split("/")
      .filter(segment => segment !== "" && segment !== ".")
      .join("/")
      .replace(/\.md$/i, "");
    return [path, path.replace(/^docs(\/|$)/i, ""), path.replace(/^docs\/(latest|v\d[^/]*)(\/|$)/i, "")];
  }

  /** Canonical path of the page a path, directory, /docs path or published URL names, whatever its case. */
  resolve(input: string): string | undefined {
    const withIndex = DocsPages.candidates(input).flatMap(c => [c, c === "" ? "_index" : `${c}/_index`]);
    // A page spelled exactly as asked wins over one that differs only by case.
    return (
      withIndex.find(c => this.pageByPath.has(c)) ??
      withIndex.map(c => this.pathByKey.get(c.toLowerCase())).find(found => found !== undefined)
    );
  }

  /** Canonical name of a directory that holds pages, "" for the root. */
  directory(input: string): string | undefined {
    return DocsPages.candidates(input)
      .map(c => this.directoryByKey.get(c.toLowerCase()))
      .find(found => found !== undefined);
  }

  /** Pages directly inside a directory, without its _index page, and its sub-directories. */
  children(dir: string): { pages: DocsPage[]; dirs: DocsDirectory[] } {
    const prefix = dir === "" ? "" : `${dir}/`;
    const pages: DocsPage[] = [];
    const counts = new Map<string, number>();
    for (const page of this.pageList) {
      if (!page.path.startsWith(prefix)) continue;
      const rest = page.path.slice(prefix.length);
      const slash = rest.indexOf("/");
      if (slash === -1) {
        if (rest !== "_index") pages.push(page);
      } else {
        const sub = `${prefix}${rest.slice(0, slash)}`;
        counts.set(sub, (counts.get(sub) ?? 0) + 1);
      }
    }
    const dirs = [...counts.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([path, pageCount]) => ({ path, pageCount, title: this.pageByPath.get(`${path}/_index`)?.title }));
    return { pages, dirs };
  }

  /** Pages whose path or title shares the most words with a path that names no page. */
  closest(input: string, limit = 5): DocsPage[] {
    // Without the site and /docs/<version>/ of a link: their words are in the paths and titles of pages too.
    const asked = DocsPages.candidates(input).reduce((least, c) => (c.length < least.length ? c : least));
    const wanted = new Set(words(asked));
    if (wanted.size === 0) return [];
    const scored: { page: DocsPage; score: number }[] = [];
    for (const page of this.pageList) {
      const have = new Set(words(`${page.path} ${page.title}`));
      let score = 0;
      for (const word of wanted) if (have.has(word)) score++;
      if (score > 0) scored.push({ page, score });
    }
    scored.sort(
      (a, b) => b.score - a.score || a.page.path.length - b.page.path.length || a.page.path.localeCompare(b.page.path)
    );
    return scored.slice(0, limit).map(entry => entry.page);
  }

  /** A section of a page and the sections under it, each under its heading. */
  read(path: string, section: string): string | undefined {
    const sections = this.sectionsByPath.get(path);
    if (!sections) return undefined;
    const found = DocsPages.find(sections, section.trim());
    if (!found) return undefined;
    const start = sections.indexOf(found);
    const depth = found.headingChain.length;
    let end = start + 1;
    // Every heading is under the page's title, so the introduction is read without what follows it.
    if (depth > 1) while (end < sections.length && sections[end].headingChain.length > depth) end++;
    return [found.text, DocsPages.write(sections.slice(start + 1, end))].filter(part => part !== "").join("\n\n");
  }

  /** The first section of a name, one named exactly so before one that is only by loose comparison. */
  private static named(sections: Section[], name: string): Section | undefined {
    // A name as numbered on this page comes before the same name as another section had it written.
    const byName = (same: (candidate: string) => boolean) =>
      sections.find(s => same(DocsPages.nameOf(s))) ?? sections.find(s => same(s.ownName));
    const exact = byName(candidate => candidate.toLowerCase() === name.toLowerCase());
    if (exact) return exact;
    const key = sectionKey(name);
    return key === "" ? undefined : byName(candidate => sectionKey(candidate) === key);
  }

  /** The section of a name: as given first, so a heading that itself starts with "#" is found, then without heading marks. */
  private static find(sections: Section[], name: string): Section | undefined {
    return DocsPages.named(sections, name) ?? DocsPages.named(sections, name.replace(/^#+\s*/, ""));
  }

  /** Sections one after the other, each under its heading and the introduction under none. */
  private static write(sections: Section[]): string {
    return sections
      .map(s => {
        const depth = s.headingChain.length;
        if (depth === 1) return s.text;
        const heading = `${"#".repeat(Math.min(6, depth))} ${DocsPages.nameOf(s)}`;
        return s.text === "" ? heading : `${heading}\n\n${s.text}`;
      })
      .join("\n\n");
  }

  /** The whole page: its introduction, then each section under its heading. */
  page(path: string): string | undefined {
    const sections = this.sectionsByPath.get(path);
    return sections && DocsPages.write(sections);
  }
}

const serviceLog = createLogger("DocsPages");

/**
 * Reads every markdown page under dir. A page that cannot be read, or whose frontmatter is not
 * valid, is left out with a warning that names it, and the others still load. A directory that is
 * missing, cannot be read or holds no page gives null and one warning: the service runs without the
 * documentation rather than not at all.
 */
export function loadDocsPages(dir: string, log: Pick<Logger, "warn"> = serviceLog): DocsPages | null {
  try {
    const pages: { path: string; title?: string; description: string; body: string }[] = [];
    for (const { rel, raw } of readMarkdownFiles(dir, log)) {
      try {
        const { title, description, body } = parseFrontmatter(stripAsfHeader(raw));
        pages.push({ path: rel.slice(0, -".md".length), title, description: description ?? "", body });
      } catch (err) {
        log.warn({ path: rel, err }, "left out of the documentation");
      }
    }
    if (pages.length > 0) return new DocsPages(pages);
    log.warn({ dir }, "no documentation page found");
  } catch (err) {
    log.warn({ dir, err }, "cannot read the documentation directory");
  }
  return null;
}

let sharedPages: DocsPages | null | undefined;

/**
 * The pages under TEXERA_DOCS_DIR, read once per process. The service reads them when it starts, so
 * a page that is left out, or documentation that is missing, is in the startup log. The pages do
 * not change while the service runs, so every agent gets the same ones. Null when there are none:
 * an agent then has no `read_doc` tool and does not list the texera-docs skill.
 */
export function getDocsPages(): DocsPages | null {
  if (sharedPages === undefined) {
    sharedPages = loadDocsPages(env.TEXERA_DOCS_DIR);
    if (sharedPages) {
      serviceLog.info({ dir: env.TEXERA_DOCS_DIR, pages: sharedPages.pages().length }, "documentation loaded");
    }
  }
  return sharedPages;
}
