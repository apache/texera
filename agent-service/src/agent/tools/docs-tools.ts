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

// How the agent reads the Texera documentation. The texera-docs skill lists the pages, and
// `read_doc` returns one of them, a section of it, or the list of the pages in a directory.

import { tool } from "ai";
import { z } from "zod";
import { cutText, type DocsPages } from "../docs-pages";
import { createErrorResult, createToolResult } from "./tools-utility";

export const TOOL_NAME_READ_DOC = "read_doc";

/** The skill that lists the pages and says how to answer from them. It is a guide to `read_doc`. */
export const DOCS_SKILL_NAME = "texera-docs";

/**
 * Largest text one `read_doc` call returns. The rest is read by calling again with the offset the
 * last line gives. A result stays in the conversation and is sent again with every later model call.
 */
export const DOC_RESULT_CHAR_LIMIT = 4000;
/** Most characters of a path repeated back in an "unknown page" message. */
const ECHO_CHAR_LIMIT = 80;
/** A clip ends at the last line break when one lies this close to the limit, so no line is cut in two. */
const LINE_CUT_WINDOW = 500;

function echo(text: string): string {
  const trimmed = text.trim();
  return trimmed.length <= ECHO_CHAR_LIMIT ? trimmed : `${cutText(trimmed, ECHO_CHAR_LIMIT)}…`;
}

/** The part of text from offset on, clipped at the limit with a line that says how to read on. */
function clip(text: string, offset: number, hasSection: boolean, limit: number): string {
  // An offset inside a surrogate pair starts at the pair.
  const code = text.charCodeAt(offset);
  const start = offset > 0 && code >= 0xdc00 && code <= 0xdfff ? offset - 1 : offset;
  const rest = text.slice(start);
  if (rest.length <= limit) return rest;
  let shown = cutText(rest, limit);
  let next = start + shown.length;
  const lineEnd = shown.lastIndexOf("\n");
  if (lineEnd >= limit - LINE_CUT_WINDOW) {
    shown = shown.slice(0, lineEnd);
    next = start + lineEnd + 1;
  }
  const same = hasSection ? "the same path and section" : "the same path";
  return `${shown}\n[truncated, ${text.length - next} more characters. Call ${TOOL_NAME_READ_DOC} again with ${same} and offset ${next} to continue.]`;
}

/** The pages and sub-directories directly under a directory, or undefined when it holds none. */
function directoryListing(pages: DocsPages, dir: string): string | undefined {
  const children = pages.children(dir);
  const entries = [
    ...children.pages.map(page => `- ${page.path}: ${page.title}`),
    ...children.dirs.map(sub => {
      const count = sub.pageCount === 1 ? "1 page" : `${sub.pageCount} pages`;
      return `- ${sub.path}/ (${count})${sub.title ? `: ${sub.title}` : ""}`;
    }),
  ];
  if (entries.length === 0) return undefined;
  const name = dir === "" ? "the documentation root" : `${dir}/`;
  return `Pages under ${name}:\n${entries.join("\n")}`;
}

function unknownPageResult(pages: DocsPages, path: string): string {
  const close = pages.closest(path).map(page => `- ${page.path}: ${page.title}`);
  const closest = close.length > 0 ? ` Closest pages:\n${close.join("\n")}\n` : " ";
  const topLevel = directoryListing(pages, "");
  return createErrorResult(
    `Unknown page "${echo(path)}".${closest}` +
      `Call ${TOOL_NAME_READ_DOC} with a directory path to list the pages in it.${topLevel ? `\n${topLevel}` : ""}`
  );
}

export function createReadDocTool(pages: DocsPages) {
  return tool({
    description:
      "Read a page of the Texera documentation. Without a section name it returns the whole page when it is " +
      "short, otherwise its section list and the start of the page, and for a directory also the pages under it. With " +
      "a section name it returns that section and the sections under it. A result starts with the page's path " +
      "and its link on the published site. Output is clipped; its last line then gives the offset to continue from.",
    inputSchema: z.object({
      path: z
        .string()
        .describe(
          "Page or directory path, e.g. 'tutorials/guide-to-use-python-udf' or 'reference/operators/visualization/'. " +
            "'/' is the top level."
        ),
      section: z
        .string()
        .nullish()
        .describe(`Section name to read, as listed by ${TOOL_NAME_READ_DOC} without a section`),
      // Any number is accepted and checked in the tool, so a bad one comes back as tool output. Null counts as absent.
      offset: z
        .number()
        .nullish()
        .describe("Character offset to continue a clipped result from, as given in its last line"),
    }),
    execute: async (args: { path: string; section?: string | null; offset?: number | null }) => {
      try {
        const offset = args.offset ?? 0;
        if (!Number.isInteger(offset) || offset < 0) {
          return createErrorResult("offset must be a whole number of characters, 0 or more.");
        }
        const section = typeof args.section === "string" && args.section.trim() !== "" ? args.section : undefined;
        const path = pages.resolve(args.path);
        // What comes before the text: the page's path and link. A directory without a page has none.
        let heading = "";
        // The section list of a long page, which its first part starts with. Offsets do not count it.
        let sectionList = "";
        let text: string | undefined;
        if (path === undefined) {
          // A directory without an _index page still lists what is under it.
          const dir = section === undefined ? pages.directory(args.path) : undefined;
          text = dir === undefined ? undefined : directoryListing(pages, dir);
          if (text === undefined) return unknownPageResult(pages, args.path);
        } else {
          heading = `${path} (${pages.url(path)})\n\n`;
          if (section === undefined) {
            const whole = pages.page(path) ?? "";
            const isIndex = path === "_index" || path.endsWith("/_index");
            const listing = isIndex
              ? directoryListing(pages, path === "_index" ? "" : path.slice(0, -"/_index".length))
              : undefined;
            const together = listing === undefined ? whole : `${whole}\n\n${listing}`;
            if (together.length <= DOC_RESULT_CHAR_LIMIT) {
              text = together;
            } else {
              // What does not fit is read in parts from its start. The pages under a directory come
              // before its own page, so the first part has them.
              text = listing === undefined ? whole : `${listing}\n\n${whole}`;
              if (whole.length > DOC_RESULT_CHAR_LIMIT && offset === 0) {
                sectionList = `Sections:\n${pages.sectionList(path)}\n\n`;
              }
            }
          } else {
            text = pages.read(path, section);
          }
          if (text === undefined) {
            return createErrorResult(
              `Unknown section "${echo(section ?? "")}" on page "${path}". Available sections:\n${pages.sectionList(path)}`
            );
          }
        }
        if (offset > 0 && offset >= text.length) {
          return createErrorResult(`offset ${offset} is past the end of this text (${text.length} characters).`);
        }
        // The section list takes its room from the part that follows it, which is never left without any.
        const limit = Math.max(LINE_CUT_WINDOW, DOC_RESULT_CHAR_LIMIT - sectionList.length);
        return createToolResult(`${heading}${sectionList}${clip(text, offset, section !== undefined, limit)}`);
      } catch (error) {
        return createErrorResult(error instanceof Error ? error.message : String(error));
      }
    },
  });
}
