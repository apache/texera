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

import js from "@eslint/js";
import { defineConfig, globalIgnores } from "eslint/config";
import tailwind from "eslint-plugin-better-tailwindcss";
import reactHooks from "eslint-plugin-react-hooks";
import { reactRefresh } from "eslint-plugin-react-refresh";
import tseslint from "typescript-eslint";

// The rules below keep every design value in src/styles/tokens.css. README.md explains them under "Styling".
// Each pattern matches a whole class, so "$0" in a message is that class.

// A class that sets its own value in square brackets, such as bg-[#1890ff] or w-[137px]. The pattern matches
// brackets at the end of a class, so it leaves variants alone, such as the one in data-[size=sm]:flex.
const arbitraryValue = {
  pattern: "^\\S*\\](\\/[^:\\s]*)?!?$",
  message: '"$0" sets a value in square brackets. Use a class of the theme, such as bg-primary or w-36.',
};

// A class that reads a CSS variable, such as bg-(--my-color). It is short for bg-[var(--my-color)], so it
// sets a value of its own just as a class with square brackets does.
const variableValue = {
  pattern: "^\\S*\\)(\\/[^:\\s]*)?!?$",
  message: '"$0" reads a CSS variable. Use a class of the theme, such as bg-primary.',
};

// A color written out inside a class, such as #1890ff, rgb(...) or oklch(...).
const colorLiteral = {
  pattern:
    "^\\S*\\[\\S*(#([0-9a-fA-F]{3,4}|[0-9a-fA-F]{6}|[0-9a-fA-F]{8})(?![\\w-])|\\b(rgba?|hsla?|hwb|lab|lch|oklab|oklch|color)\\()\\S*$",
  message: '"$0" writes out a color. Use a color token of src/styles/tokens.css, such as bg-primary.',
};

// A corner radius set in square brackets, such as rounded-[4px].
const arbitraryRadius = {
  pattern: "^\\S*rounded(-[a-z]+)*-\\[\\S*$",
  message: '"$0" sets a radius in square brackets. Use a radius of the theme, such as rounded-md.',
};

// A color or a corner radius in a style prop, such as style={{ color: "#1890ff" }}. It matches a property
// that sets a color or a radius, and a color written out in any property, as in border: "1px solid #ccc".
// A style prop that sets neither, such as the position of a dragged panel, is allowed.
const styleColorOrRadius = {
  selector:
    'JSXAttribute[name.name="style"] Property:matches(' +
    "[key.name=/^(background|fill|stroke)$|[cC]olor$|[rR]adius$/], " +
    "[value.value=/#[0-9a-fA-F][0-9a-fA-F][0-9a-fA-F]|\\b(rgba?|hsla?|hwb|lab|lch|oklab|oklch|color)\\(/])",
  message:
    "Do not set a color or a corner radius in style. Use the class of a token, such as text-primary or rounded-lg.",
};

// Reports every file it is given. Used below on stylesheets, which ESLint cannot parse and need not.
const rejectStylesheet = {
  meta: { name: "texera/reject-stylesheet" },
  // Lint nothing inside the file.
  preprocess: () => [],
  // Report the file itself.
  postprocess: () => [
    {
      ruleId: "texera/no-component-stylesheet",
      severity: 2,
      message: "Do not add a stylesheet. Style the component with Tailwind classes.",
      line: 1,
      column: 1,
    },
  ],
};

export default defineConfig([
  // Build output, coverage output and the generated route tree.
  globalIgnores(["dist", "coverage", "src/routeTree.gen.ts"]),
  {
    files: ["**/*.{ts,tsx}"],
    // ESLint's recommended rules, plus typescript-eslint's recommended rules that use type information.
    extends: [js.configs.recommended, tseslint.configs.recommendedTypeChecked],
    languageOptions: {
      // Type information comes from the tsconfig that includes each file, found from this directory.
      parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname },
    },
  },
  {
    files: ["src/**/*.{ts,tsx}"],
    extends: [
      // The Rules of Hooks.
      reactHooks.configs.flat.recommended,
      // Fast Refresh needs a file to export only components. Route files also export Route.
      reactRefresh.configs.vite({ extraHOCs: ["createFileRoute", "createRootRouteWithContext"] }),
    ],
    plugins: { "better-tailwindcss": tailwind },
    settings: {
      "better-tailwindcss": {
        // The stylesheet that defines the theme, so the plugin knows which classes exist.
        entryPoint: "src/styles/globals.css",
        // Where the plugin looks for classes. By default: the className attribute, calls such as cn() and cva(),
        // and variables such as className, classes and styles. This adds a variable whose name ends in Class or
        // Classes, such as buttonClass, and the values of an object in it. A variable with another name is not
        // checked.
        selectors: {
          extends: [
            {
              kind: "variable",
              name: "^.*[cC]lass(?:es|Names?)?$",
              match: [{ type: "strings" }, { type: "objectValues" }],
            },
          ],
        },
      },
    },
    rules: {
      // A class must exist in the theme. This rejects a misspelled class and, because globals.css removes
      // Tailwind's built-in colors, a color that is not a token, such as bg-blue-500.
      "better-tailwindcss/no-unknown-classes": "error",
      // A class takes its value from the theme. It does not set one of its own, as bg-[#1890ff] and
      // bg-(--my-color) do.
      "better-tailwindcss/no-restricted-classes": ["error", { restrict: [arbitraryValue, variableValue] }],
      // A style prop does not set a color or a radius either.
      "no-restricted-syntax": ["error", styleColorOrRadius],
      // The app has one stylesheet, src/styles/globals.css. A component imports no stylesheet of its own.
      // An import that ends in "?raw" is allowed: it gives the text of the file and styles nothing.
      "no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              regex: "^(?!@/styles/globals\\.css$).*\\.(css|scss|sass|less)(\\?(?!raw$).*)?$",
              message: "Do not import a stylesheet. Style the component with Tailwind classes.",
            },
          ],
        },
      ],
    },
  },
  {
    // The components that the shadcn CLI generates. They set layout values in square brackets, such as
    // grid-cols-[1fr_auto], and read layout variables, such as p-(--card-spacing). So only a color or a
    // radius in square brackets is an error here.
    files: ["src/components/ui/**/*.{ts,tsx}"],
    rules: {
      "better-tailwindcss/no-restricted-classes": ["error", { restrict: [colorLiteral, arbitraryRadius] }],
      // A generated file exports its variants next to its component, such as buttonVariants next to Button.
      "react-refresh/only-export-components": "off",
    },
  },
  {
    // The app has two stylesheets, the tokens and the one that loads them. Any other stylesheet is an error.
    files: ["**/*.{css,scss,sass,less}"],
    ignores: ["src/styles/globals.css", "src/styles/tokens.css"],
    processor: rejectStylesheet,
  },
]);
