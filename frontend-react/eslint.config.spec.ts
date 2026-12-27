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

import { ESLint } from "eslint";
import tseslint from "typescript-eslint";
import { describe, expect, it } from "vitest";

const eslint = new ESLint({
  cwd: import.meta.dirname,
  // The examples below are not files on disk, so TypeScript cannot give their types. Leave out the rules that need them.
  overrideConfig: tseslint.configs.disableTypeChecked,
});

/** Lints the text as if it were the file at the path, and returns the rule of each error, in order. */
async function errorsIn(path: string, text: string): Promise<(string | null)[]> {
  const [result] = await eslint.lintText(text, { filePath: path });
  return result.messages.filter(message => message.severity === 2).map(message => message.ruleId);
}

/** A component that puts the classes on an element. */
const withClasses = (classes: string) => `export const Example = () => <div className="${classes}" />;\n`;

/** A component that puts the style on an element. */
const withStyle = (style: string) => `export const Example = () => <div style={${style}} />;\n`;

const restricted = "better-tailwindcss/no-restricted-classes";
const unknown = "better-tailwindcss/no-unknown-classes";

describe("eslint.config", () => {
  describe("in a page", () => {
    const page = "src/routes/example.tsx";

    it.each([
      "bg-primary text-primary-foreground",
      "rounded-lg border bg-card text-card-foreground",
      "text-muted-foreground hover:bg-accent/80 dark:bg-input/30",
      "flex items-center gap-2 p-4",
      // Square brackets in a variant select an element. They set no value.
      "data-[size=sm]:flex has-data-[slot=icon]:pr-2 [&_svg]:size-4",
      "",
    ])("accepts the theme's classes %j", async classes => {
      expect(await errorsIn(page, withClasses(classes))).toEqual([]);
    });

    it.each([
      "bg-[#1890ff]",
      "bg-[#FFF]",
      "text-[rgb(24_144_255)]",
      "border-[oklch(0.5_0.1_220)]",
      "rounded-[7px]",
      "w-[137px]",
      "text-[13px]",
      "grid-cols-[1fr_auto]",
      "[color:red]",
      "bg-primary/[0.35]",
      "bg-[#1890ff]/50",
      "p-[3px]!",
      "hover:bg-[#1890ff]",
      "dark:data-[size=sm]:bg-[#1890ff]",
    ])("rejects the value in square brackets of %j", async classes => {
      expect(await errorsIn(page, withClasses(classes))).toEqual([restricted]);
    });

    it.each(["bg-blue-500", "text-white", "border-black/10", "bg-primry", "panel-header"])(
      "rejects %j, which the theme does not have",
      async classes => {
        expect(await errorsIn(page, withClasses(classes))).toEqual([unknown]);
      }
    );

    it.each([
      "bg-(--made-up)",
      "bg-(--primary)",
      "rounded-(--radius)",
      "hover:text-(--foreground)",
      "bg-primary/(--alpha)",
    ])("rejects the CSS variable in parentheses of %j", async classes => {
      expect(await errorsIn(page, withClasses(classes))).toEqual([restricted]);
    });

    it.each([
      '{ color: "#1890ff" }',
      '{ backgroundColor: "white" }',
      '{ fill: "currentColor" }',
      "{ borderRadius: 7 }",
      '{ borderTopLeftRadius: "4px" }',
      '{ border: "1px solid #d9d9d9" }',
      '{ boxShadow: "0 0 0 1px rgb(0 0 0 / 10%)" }',
      '{ "--primary": "oklch(0.5 0.1 220)" }',
    ])("rejects the color or radius in the style %s", async style => {
      expect(await errorsIn(page, withStyle(style))).toEqual(["no-restricted-syntax"]);
    });

    it.each(['{ transform: "translate(12px, 40px)" }', "{ left: window.scrollX }", '{ "--sidebar-width": "16rem" }'])(
      "accepts the style %s, which sets no color or radius",
      async style => {
        expect(await errorsIn(page, withStyle(style))).toEqual([]);
      }
    );

    it("rejects each bad class among good ones", async () => {
      expect(await errorsIn(page, withClasses("flex bg-[#1890ff] p-4 bg-blue-500 rounded-[7px]"))).toEqual([
        restricted,
        unknown,
        restricted,
      ]);
    });

    it("checks the classes passed to cn() and cva()", async () => {
      const text = `
        import { cva } from "class-variance-authority";
        import { cn } from "cn";
        export const variants = cva("flex", { variants: { tone: { brand: "bg-[#1890ff]" } } });
        export const classes = (wide: boolean) => cn("p-4", wide && "w-[137px]");
      `;

      expect(await errorsIn("src/lib/example.ts", text)).toEqual([restricted, restricted]);
    });

    it.each<[string, string[]]>([
      ['const buttonClass = "bg-[#1890ff]";', [restricted]],
      ['const rowClasses = { on: "bg-blue-500", off: "rounded-[7px]" };', [unknown, restricted]],
      ['const className = "w-[137px]";', [restricted]],
      ['const styles = "bg-[#1890ff]";', [restricted]],
    ])("checks the classes held in %s", async (line, errors) => {
      expect(await errorsIn("src/lib/example.ts", `export ${line}\n`)).toEqual(errors);
    });

    it("does not check a variable with another name", async () => {
      expect(await errorsIn("src/lib/example.ts", 'export const tone = "bg-[#1890ff]";\n')).toEqual([]);
    });

    it.each([
      'import "./example.css";',
      'import "../styles/example.scss";',
      'export { default } from "./example.module.css";',
      'import "@/styles/tokens.css";',
      'import "some-package/dist/style.css";',
      'export { default } from "./example.css?inline";',
    ])("rejects the stylesheet in %j", async line => {
      expect(await errorsIn(page, line + "\n")).toEqual(["no-restricted-imports"]);
    });

    it("accepts the import of a stylesheet's text, which styles nothing", async () => {
      expect(await errorsIn(page, 'export { default } from "@/styles/tokens.css?raw";\n')).toEqual([]);
    });

    it("accepts the import of the app's one stylesheet", async () => {
      expect(await errorsIn("src/main.tsx", 'import "@/styles/globals.css";\n')).toEqual([]);
    });
  });

  describe("in a generated component", () => {
    const component = "src/components/ui/example.tsx";

    it.each([
      "grid-cols-[1fr_auto]",
      "[--card-spacing:--spacing(4)]",
      "hover:bg-[color-mix(in_oklch,var(--secondary),var(--foreground)_5%)]",
      "bg-(--card)",
    ])("accepts the layout or token value in square brackets of %j", async classes => {
      expect(await errorsIn(component, withClasses(classes))).toEqual([]);
    });

    it.each([
      "bg-[#1890ff]",
      "bg-[#1890FF80]",
      "text-[rgba(0,0,0,0.5)]",
      "border-[hsl(210_100%_50%)]",
      "ring-[oklch(0.5_0.1_220)]",
      "[color:#fff]",
      "shadow-[0_0_0_1px_#1890ff]",
      "rounded-[4px]",
      "rounded-t-[4px]",
      "data-[size=sm]:rounded-[min(var(--radius-md),10px)]",
    ])("rejects the color or radius in %j", async classes => {
      expect(await errorsIn(component, withClasses(classes))).toEqual([restricted]);
    });

    it("rejects a color the theme does not have", async () => {
      expect(await errorsIn(component, withClasses("bg-blue-500"))).toEqual([unknown]);
    });
  });

  describe("for a stylesheet", () => {
    it.each([
      "src/routes/example.css",
      "src/components/example.module.scss",
      "src/lib/example.less",
      "src/styles/example.css",
      "example.css",
    ])("rejects %s", async path => {
      expect(await errorsIn(path, ".example { color: red; }\n")).toEqual(["texera/no-component-stylesheet"]);
    });

    it.each(["src/styles/globals.css", "src/styles/tokens.css"])("accepts %s", async path => {
      expect(await errorsIn(path, ":root { --radius: 1rem; }\n")).toEqual([]);
    });
  });
});
