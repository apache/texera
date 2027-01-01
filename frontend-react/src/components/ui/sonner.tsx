/*
 * Copyright (c) 2023 shadcn
 * Licensed under the MIT License. See licenses-3rd-party-code/shadcn-ui.txt at the repository root.
 *
 * This file is derived from shadcn/ui: the output of `shadcn add sonner` in the style "base-nova".
 * Source: https://github.com/shadcn-ui/ui
 * Changes: formatted with Prettier; uses Sonner's light theme, as the app has one theme, instead of next-themes;
 * drops the classes toaster and cn-toast, which no stylesheet defines.
 */

import { Toaster as Sonner, type ToasterProps } from "sonner";
import { CircleCheckIcon, InfoIcon, TriangleAlertIcon, OctagonXIcon, Loader2Icon } from "lucide-react";

const Toaster = ({ ...props }: ToasterProps) => {
  return (
    <Sonner
      icons={{
        success: <CircleCheckIcon className="size-4" />,
        info: <InfoIcon className="size-4" />,
        warning: <TriangleAlertIcon className="size-4" />,
        error: <OctagonXIcon className="size-4" />,
        loading: <Loader2Icon className="size-4 animate-spin" />,
      }}
      style={
        {
          "--normal-bg": "var(--popover)",
          "--normal-text": "var(--popover-foreground)",
          "--normal-border": "var(--border)",
          "--border-radius": "var(--radius)",
        } as React.CSSProperties
      }
      {...props}
    />
  );
};

export { Toaster };
