/*
 * Copyright (c) 2023 shadcn
 * Licensed under the MIT License. See licenses-3rd-party-code/shadcn-ui.txt at the repository root.
 *
 * This file is derived from shadcn/ui: the output of `shadcn add separator` in the style "base-nova".
 * Source: https://github.com/shadcn-ui/ui
 * Changes: formatted with Prettier.
 */

import { Separator as SeparatorPrimitive } from "@base-ui/react/separator";
import { cn } from "cn";

function Separator({ className, orientation = "horizontal", ...props }: SeparatorPrimitive.Props) {
  return (
    <SeparatorPrimitive
      data-slot="separator"
      orientation={orientation}
      className={cn(
        "shrink-0 bg-border data-horizontal:h-px data-horizontal:w-full data-vertical:w-px data-vertical:self-stretch",
        className
      )}
      {...props}
    />
  );
}

export { Separator };
