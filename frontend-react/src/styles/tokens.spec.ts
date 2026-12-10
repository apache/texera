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

const isColor = (value: string) => value.startsWith("oklch(");

/** Matches a color written out: a hex code, or a color function such as rgb(...) or oklch(...). */
const colorLiteral = /#[0-9a-f]{3,8}\b|\b(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color)\(/i;

describe("tokens.css", () => {
  const light = declarations(tokens, ":root");
  const dark = declarations(tokens, ".dark");

  it("overrides only colors in the dark theme", () => {
    expect(Array.from(dark).flatMap(([name, value]) => (isColor(value) ? [] : [name]))).toEqual([]);
  });

  it("gives every color of the light theme a value in the dark theme", () => {
    const colors = Array.from(light).flatMap(([name, value]) => (isColor(value) ? [name] : []));

    expect(colors).not.toHaveLength(0);
    expect(colors.filter(name => !dark.has(name))).toEqual([]);
  });

  it("has no token in the dark theme that the light theme lacks", () => {
    expect(Array.from(dark.keys()).filter(name => !light.has(name))).toEqual([]);
  });

  it("writes every color as oklch()", () => {
    const values = [...light.values(), ...dark.values()];

    expect(values.filter(value => colorLiteral.test(value) && !isColor(value))).toEqual([]);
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
    const colors = Array.from(declarations(tokens, ":root")).flatMap(([name, value]) => (isColor(value) ? [name] : []));

    expect(colors.filter(name => theme.get(`--color-${name.slice(2)}`) !== `var(${name})`)).toEqual([]);
  });

  it("removes Tailwind's built-in colors", () => {
    expect(declarations(globals, "@theme").get("--color-*")).toBe("initial");
  });

  it("writes out no color of its own", () => {
    expect(globals).not.toMatch(colorLiteral);
  });
});
