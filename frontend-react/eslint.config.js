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
import reactHooks from "eslint-plugin-react-hooks";
import { reactRefresh } from "eslint-plugin-react-refresh";
import tseslint from "typescript-eslint";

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
  },
  {
    // The components that the shadcn CLI generates.
    files: ["src/components/ui/**/*.{ts,tsx}"],
    rules: {
      // A generated file exports its variants next to its component, such as buttonVariants next to Button.
      "react-refresh/only-export-components": "off",
    },
  },
]);
