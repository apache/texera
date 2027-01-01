/*
 * Copyright (c) 2023 shadcn
 * Licensed under the MIT License. See licenses-3rd-party-code/shadcn-ui.txt at the repository root.
 *
 * This file is derived from shadcn/ui: the output of `shadcn add use-mobile` in the style "base-nova".
 * Source: https://github.com/shadcn-ui/ui
 * Changes: formatted with Prettier; reads the media query with useSyncExternalStore instead of setting state in an
 * effect, which the lint rule react-hooks/set-state-in-effect rejects.
 */

import * as React from "react";

const MOBILE_BREAKPOINT = 768;
const mobileQuery = `(max-width: ${MOBILE_BREAKPOINT - 1}px)`;

function subscribe(onChange: () => void) {
  const mql = window.matchMedia(mobileQuery);
  mql.addEventListener("change", onChange);
  return () => mql.removeEventListener("change", onChange);
}

export function useIsMobile() {
  return React.useSyncExternalStore(subscribe, () => window.matchMedia(mobileQuery).matches);
}
