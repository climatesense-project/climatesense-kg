"use client";

import { cn } from "@/lib/utils";

interface MetricProgressProps {
  value: number;
  max?: number;
  className?: string;
}

export function MetricProgress({
  value,
  max = 100,
  className
}: MetricProgressProps) {
  const ratio = max === 0 ? 0 : Math.min(100, (value / max) * 100);
  return (
    <div
      className={cn(
        "h-2 w-full overflow-hidden rounded-full bg-muted",
        className
      )}
    >
      <div className="h-full bg-blue-600" style={{ width: `${ratio}%` }} />
    </div>
  );
}
