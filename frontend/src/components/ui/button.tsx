import * as React from "react";
import { cn } from "@/lib/utils";

type ButtonVariant = "default" | "secondary" | "destructive" | "outline";

const variantClasses: Record<ButtonVariant, string> = {
  default:
    "bg-[var(--btn-primary-bg)] text-[var(--btn-primary-fg)] hover:bg-[var(--btn-primary-hover)] border-transparent",
  secondary:
    "bg-[var(--bg-subtle)] text-[var(--text-primary)] hover:bg-[var(--border-subtle)] border-[var(--border-subtle)]",
  destructive:
    "bg-rose-600 text-white hover:bg-rose-700 border-rose-700 dark:bg-rose-700 dark:hover:bg-rose-600",
  outline:
    "bg-[var(--bg-surface)] text-[var(--text-primary)] hover:bg-[var(--bg-hover)] border-[var(--border-subtle)]",
};

export function Button({
  className,
  variant = "default",
  ...props
}: React.ButtonHTMLAttributes<HTMLButtonElement> & { variant?: ButtonVariant }) {
  return (
    <button
      className={cn(
        "inline-flex items-center justify-center gap-1.5 rounded-md border px-3 py-1.5 text-xs font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--accent)] disabled:opacity-45 disabled:pointer-events-none cursor-pointer",
        variantClasses[variant],
        className
      )}
      {...props}
    />
  );
}
