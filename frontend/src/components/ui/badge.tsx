import * as React from "react";
import { cn } from "@/lib/utils";

type Variant = "default" | "success" | "warning" | "danger" | "outline";

const styles: Record<Variant, string> = {
  default: "bg-zinc-800 text-zinc-200 border-zinc-700",
  success: "bg-emerald-950/70 text-emerald-300 border-emerald-800",
  warning: "bg-amber-950/70 text-amber-300 border-amber-800",
  danger: "bg-rose-950/70 text-rose-300 border-rose-800",
  outline: "bg-transparent text-zinc-300 border-zinc-700",
};

export function Badge({
  className,
  variant = "default",
  ...props
}: React.HTMLAttributes<HTMLSpanElement> & { variant?: Variant }) {
  return (
    <span
      className={cn(
        "inline-flex items-center rounded-md border px-2 py-0.5 text-xs font-medium",
        styles[variant],
        className
      )}
      {...props}
    />
  );
}
