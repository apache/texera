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

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { createRouter, type RouterHistory } from "@tanstack/react-router";
import { routeTree } from "@/routeTree.gen";

/** Context passed to route loaders. */
export interface RouterContext {
  /** Shared TanStack Query cache used by route loaders and components. */
  queryClient: QueryClient;
}

/** Creates the app router (uses browser history by default, or an injected history in tests). */
export function createAppRouter(history?: RouterHistory) {
  const queryClient = new QueryClient({
    // By default, TanStack Query repeats a failed request, and loads the data again when the user comes back to the
    // browser tab. Angular does neither, so both are off.
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
  });
  return createRouter({
    routeTree,
    history,
    // Mount all routes under the base path set in vite.config.ts.
    basepath: import.meta.env.BASE_URL,
    context: { queryClient },
    Wrap: ({ children }) => <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>,
  });
}

declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof createAppRouter>;
  }
}
