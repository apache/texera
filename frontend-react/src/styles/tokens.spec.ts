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

import { describe, expect, it } from "vitest";
import globals from "./globals.css?raw";
import tokens from "./tokens.css?raw";

/** Returns the custom properties that the block of a selector declares, by name. */
function declarations(css: string, selector: string): Map<string, string> {
  const block = new RegExp(`^${selector.replace(".", "\\.")} \\{\n(.*?)\n\\}`, "ms").exec(css)?.[1] ?? "";
  return new Map(Array.from(block.matchAll(/^\s*(--[\w*-]+):\s*([^;]+);/gm), match => [match[1], match[2].trim()]));
}

/** Returns the token that a value refers to, such as "--foreground" for "var(--foreground)". */
const referenceOf = (value: string) => /^var\((--[\w-]+)\)$/.exec(value)?.[1];

const isColorLiteral = (value: string) => value.startsWith("oklch(");

/** Returns the color tokens of a theme: those written as oklch(), and those that refer to one. */
function colorsOf(theme: Map<string, string>): string[] {
  const isColor = (value: string, steps: number): boolean => {
    const target = theme.get(referenceOf(value) ?? "");
    return isColorLiteral(value) || (target !== undefined && steps > 0 && isColor(target, steps - 1));
  };
  return Array.from(theme).flatMap(([name, value]) => (isColor(value, theme.size) ? [name] : []));
}

/** Returns each color that a theme writes out more than once, with the tokens that write it. */
function repeatedColors(theme: Map<string, string>): string[] {
  const tokensByColor = new Map<string, string[]>();
  for (const [name, value] of theme) {
    if (isColorLiteral(value)) tokensByColor.set(value, [...(tokensByColor.get(value) ?? []), name]);
  }
  return Array.from(tokensByColor).flatMap(([color, names]) =>
    names.length > 1 ? [`${color} in ${names.join(", ")}`] : []
  );
}

/** Returns each token that a theme refers to but does not declare. */
function missingReferences(theme: Map<string, string>): string[] {
  return Array.from(theme.values()).flatMap(value =>
    Array.from(value.matchAll(/var\((--[\w-]+)\)/g), match => match[1]).filter(name => !theme.has(name))
  );
}

/** Returns what opens each block of a stylesheet, in order, such as ":root" or "@layer base". */
function blocksOf(css: string): string[] {
  const code = css.replace(/\/\*.*?\*\//gs, "");
  return Array.from(code.matchAll(/([^{};]+)\{/g), match => match[1].trim());
}

/** Returns each class that the selectors of a stylesheet name, except "dark", which selects the theme. */
function classesDefinedIn(css: string): string[] {
  return blocksOf(css)
    .filter(block => !block.startsWith("@"))
    .flatMap(selector => Array.from(selector.matchAll(/\.(-?[_a-zA-Z][\w-]*)/g), match => match[1]))
    .filter(name => name !== "dark");
}

/** The blocks of at-rules that globals.css may have: the theme, and the defaults of plain elements. */
const allowedAtRules = ["@theme", "@theme inline", "@layer base"];

/** Matches a color written out: a hex code, or a color function such as rgb(...) or oklch(...). */
const colorLiteral = /#[0-9a-f]{3,8}\b|\b(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color)\(/i;

describe("tokens.css", () => {
  const light = declarations(tokens, ":root");
  const dark = declarations(tokens, ".dark");

  it("holds only the light and the dark theme", () => {
    expect(blocksOf(tokens)).toEqual([":root", ".dark"]);
  });

  it("overrides only colors in the dark theme", () => {
    const colors = colorsOf(dark);

    expect(Array.from(dark.keys()).filter(name => !colors.includes(name))).toEqual([]);
  });

  it("declares every color of the light theme in the dark theme too", () => {
    const colors = colorsOf(light);

    expect(colors).not.toHaveLength(0);
    expect(colors.filter(name => !dark.has(name))).toEqual([]);
  });

  it("has no token in the dark theme that the light theme lacks", () => {
    expect(Array.from(dark.keys()).filter(name => !light.has(name))).toEqual([]);
  });

  it("writes every color as oklch()", () => {
    const values = [...light.values(), ...dark.values()];

    expect(values.filter(value => colorLiteral.test(value) && !isColorLiteral(value))).toEqual([]);
  });

  it("writes each color once in a theme", () => {
    expect(repeatedColors(light)).toEqual([]);
    expect(repeatedColors(dark)).toEqual([]);
  });

  it("refers only to tokens that the same theme declares", () => {
    expect(missingReferences(light)).toEqual([]);
    expect(missingReferences(dark)).toEqual([]);
  });
});

describe("globals.css", () => {
  const theme = declarations(globals, "@theme inline");

  it("derives every theme value from a token", () => {
    const light = declarations(tokens, ":root");
    const used = Array.from(theme.values()).flatMap(value =>
      Array.from(value.matchAll(/var\((--[\w-]+)\)/g), match => match[1])
    );

    expect(used).not.toHaveLength(0);
    expect(used.filter(name => !light.has(name))).toEqual([]);
    expect(Array.from(theme.values()).filter(value => !value.includes("var(--"))).toEqual([]);
  });

  it("turns every color token into a class", () => {
    const colors = colorsOf(declarations(tokens, ":root"));

    expect(colors.filter(name => theme.get(`--color-${name.slice(2)}`) !== `var(${name})`)).toEqual([]);
  });

  it("removes Tailwind's built-in colors", () => {
    expect(declarations(globals, "@theme").get("--color-*")).toBe("initial");
  });

  it("writes out no color of its own", () => {
    expect(globals).not.toMatch(colorLiteral);
  });

  it("defines no class of its own", () => {
    expect(classesDefinedIn(globals)).toEqual([]);
  });

  it("has no at-rule block but the theme and the defaults of plain elements", () => {
    expect(blocksOf(globals).filter(block => block.startsWith("@") && !allowedAtRules.includes(block))).toEqual([]);
  });
});

// The checks above pass on the real files, so these examples show that each one fails when it should.
describe("the checks of the stylesheets", () => {
  it("find a color that a theme writes twice", () => {
    const theme = declarations(":root {\n  --a: oklch(1 0 0);\n  --b: oklch(1 0 0);\n  --c: var(--a);\n}", ":root");

    expect(repeatedColors(theme)).toEqual(["oklch(1 0 0) in --a, --b"]);
  });

  it("find a reference to a token that the theme lacks", () => {
    const theme = declarations(":root {\n  --a: var(--b);\n  --c: var(--a);\n}", ":root");

    expect(missingReferences(theme)).toEqual(["--b"]);
  });

  it("count a token that refers to a color as a color", () => {
    const theme = declarations(
      ":root {\n  --a: oklch(1 0 0);\n  --b: var(--a);\n  --c: var(--b);\n  --d: 1rem;\n}",
      ":root"
    );

    expect(colorsOf(theme)).toEqual(["--a", "--b", "--c"]);
  });

  it("find a class that a stylesheet defines", () => {
    const css = ".panel-header { display: flex; }\n@layer base {\n  .dark, a.link:hover { color: inherit; }\n}";

    expect(classesDefinedIn(css)).toEqual(["panel-header", "link"]);
  });

  it("find every block of a stylesheet, at-rules included", () => {
    const css = "/* a { */\n@utility panel { display: flex; }\n@layer components {\n  html { margin: 0; }\n}";

    expect(blocksOf(css)).toEqual(["@utility panel", "@layer components", "html"]);
  });
});
