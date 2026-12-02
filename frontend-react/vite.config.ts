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

import { tanstackRouter } from "@tanstack/router-plugin/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// Served under /experimental/ alongside the root UI at /.
const base = "/experimental/";

// Upstream Texera server (defaults to the Angular dev server, which proxies API calls via frontend/proxy.config.json).
const texera = process.env.TEXERA_URL ?? "http://localhost:4200";

export default defineConfig({
  base,
  plugins: [
    // Must come before the React plugin.
    tanstackRouter({
      target: "react",
      autoCodeSplitting: true,
      // Exclude co-located test files from route generation.
      routeFileIgnorePattern: "\\.test\\.tsx$",
      // Disable HMR wrapper in Vitest so it does not skew coverage.
      codeSplittingOptions: { addHmr: !process.env.VITEST },
    }),
    react(),
  ],
  resolve: { tsconfigPaths: true },
  server: {
    // Proxy non-/experimental/ paths so both UIs share one origin and auth session.
    proxy: {
      "^/(?!experimental(/|$))": { target: texera, changeOrigin: true, ws: true },
    },
  },
  build: {
    // Read by the license check in CI.
    license: { fileName: "3rdpartylicenses.json" },
    rolldownOptions: {
      output: {
        // Match Angular's content-hashed asset names so StaticAssetCacheFilter caches them immutably.
        hashCharacters: "hex",
        entryFileNames: "assets/[name].[hash:16].js",
        chunkFileNames: "assets/[name].[hash:16].js",
        assetFileNames: "assets/[name].[hash:16][extname]",
      },
    },
  },
  test: {
    environment: "jsdom",
    include: ["src/**/*.test.{ts,tsx}"],
    setupFiles: ["src/testing/setup.ts"],
    // Override Vitest's default "/" so import.meta.env.BASE_URL matches Vite's base.
    env: { BASE_URL: base },
    reporters: ["default", ["junit", { outputFile: "junit.xml" }]],
    coverage: {
      provider: "v8",
      reporter: ["text", "lcovonly"],
      include: ["src/**"],
      exclude: ["src/routeTree.gen.ts", "src/testing/**"],
    },
  },
});
