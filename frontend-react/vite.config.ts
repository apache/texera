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

import tailwindcss from "@tailwindcss/vite";
import { tanstackRouter } from "@tanstack/router-plugin/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// Base path the app is served under. Within this folder it is written only here: the app reads it as
// import.meta.env.BASE_URL, and the dev proxy and the tests below derive from it. The Dashboard Service
// has its own copy, ExperimentalPath in SpaFallbackFilter.scala, which must match.
const base = "/experimental/";

// Upstream Texera server (defaults to the Angular dev server, which proxies API calls via frontend/proxy.config.json).
const texera = process.env.TEXERA_URL ?? "http://localhost:4200";

export default defineConfig({
  base,
  plugins: [
    // Generates src/routeTree.gen.ts from the route files in src/routes. Must come before the React plugin.
    tanstackRouter({
      // The framework to generate routes for.
      target: "react",
      // Exclude co-located spec files from route generation.
      routeFileIgnorePattern: "\\.spec\\.tsx?$",
      // Split each route's component into its own chunk, loaded when the route is opened.
      autoCodeSplitting: true,
      // Disable HMR wrapper in Vitest so it does not skew coverage.
      codeSplittingOptions: { addHmr: !process.env.VITEST },
    }),
    // Enables React Fast Refresh on the dev server.
    react(),
    // Compiles Tailwind CSS: adds a utility class to src/styles/globals.css for each class name the source files use.
    tailwindcss(),
  ],
  // Resolve "@/..." imports using the paths in tsconfig.app.json.
  resolve: { tsconfigPaths: true },
  server: {
    proxy: {
      // Proxy every path outside the base path so both UIs share one origin and auth session.
      // Vite treats a key starting with "^" as a regular expression.
      [`^(?!${base.slice(0, -1)}(/|$))`]: {
        target: texera,
        // Send the upstream's host in the Host header, which a deployment behind a gateway routes by.
        changeOrigin: true,
        // Proxy WebSocket connections too; the Angular UI opens them.
        ws: true,
      },
    },
  },
  build: {
    // List the bundled packages in dist/3rdpartylicenses.json, read by the license check in CI.
    license: { fileName: "3rdpartylicenses.json" },
  },
  test: {
    // Run specs in a simulated browser DOM.
    environment: "jsdom",
    // Runs before each spec file.
    setupFiles: ["src/testing/setup.ts"],
    // Run specs under the app's base path instead of Vitest's default "/".
    env: { BASE_URL: base },
    // Give a spec the text of a stylesheet that it imports with "?raw". Vitest empties every other stylesheet import.
    css: { include: /\.css\?raw$/ },
    // junit.xml is uploaded to Codecov as test results.
    reporters: ["default", ["junit", { outputFile: "junit.xml" }]],
    coverage: {
      // Collect coverage with V8's built-in instrumentation.
      provider: "v8",
      // lcov is uploaded to Codecov as coverage.
      reporter: ["text", "lcovonly"],
      // Count every source file, including files no spec imports.
      include: ["src/**"],
      // Generated code, the components generated from shadcn/ui and test helpers are not app code.
      exclude: ["src/routeTree.gen.ts", "src/components/ui/**", "src/testing/**"],
    },
  },
});
