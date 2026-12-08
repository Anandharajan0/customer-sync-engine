import * as React from "react";
import { cn } from "@/lib/utils";

type ButtonVariant = "default" | "secondary" | "destructive" | "outline";

const variantClasses: Record<ButtonVariant, string> = {
  default: "bg-indigo-600 text-white hover:bg-indigo-500 border-indigo-500",
  secondary: "bg-zinc-800 text-zinc-100 hover:bg-zinc-700 border-zinc-700",
  destructive: "bg-rose-700 text-white hover:bg-rose-600 border-rose-600",
  outline: "bg-transparent text-zinc-200 hover:bg-zinc-800 border-zinc-700",
};

export function Button({
  className,
  variant = "default",
  ...props
}: React.ButtonHTMLAttributes<HTMLButtonElement> & { variant?: ButtonVariant }) {
  return (
    <button
      className={cn(
        "inline-flex items-center justify-center gap-2 rounded-lg border px-3 py-1.5 text-xs font-medium transition-colors disabled:opacity-50 disabled:pointer-events-none cursor-pointer",
        variantClasses[variant],
        className
      )}
      {...props}
    />
  );
}
