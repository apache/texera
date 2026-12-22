/*
 * Copyright (c) 2023 shadcn
 * Licensed under the MIT License. See licenses-3rd-party-code/shadcn-ui.txt at the repository root.
 *
 * This file is derived from shadcn/ui: the output of `shadcn add skeleton` in the style "base-nova".
 * Source: https://github.com/shadcn-ui/ui
 * Changes: formatted with Prettier.
 */

import { cn } from "cn";

function Skeleton({ className, ...props }: React.ComponentProps<"div">) {
  return (
    <div
      data-slot="skeleton"
      className={cn("animate-pulse rounded-md bg-muted", className)}
      {...props}
    />
  );
}

export { Skeleton };
