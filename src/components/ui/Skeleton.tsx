import React from "react";

export const SkeletonBlock: React.FC<{ className?: string }> = ({ className = "" }) => (
  <div className={`animate-pulse rounded bg-muted/70 ${className}`} aria-hidden="true" />
);

export const TableSkeletonRows: React.FC<{ columns: number; rows?: number }> = ({
  columns,
  rows = 6,
}) => (
  <>
    {Array.from({ length: rows }, (_, rowIdx) => (
      <tr key={rowIdx} aria-hidden="true">
        {Array.from({ length: columns }, (_, colIdx) => (
          <td key={colIdx} className="py-2.5 pr-4">
            <SkeletonBlock
              className={`h-3.5 ${
                colIdx === 0 ? "w-5" : colIdx === 1 ? "w-44" : "w-16"
              }`}
            />
          </td>
        ))}
      </tr>
    ))}
  </>
);

export const CardSkeletonGrid: React.FC<{ count?: number }> = ({ count = 4 }) => (
  <div className="grid grid-cols-2 gap-4 lg:grid-cols-4" aria-hidden="true">
    {Array.from({ length: count }, (_, idx) => (
      <div
        key={idx}
        className="rounded-lg border border-border bg-card p-4 space-y-3"
      >
        <div className="flex items-center justify-between">
          <SkeletonBlock className="h-3 w-24" />
          <SkeletonBlock className="h-4 w-4 rounded-full" />
        </div>
        <SkeletonBlock className="h-6 w-20" />
        <SkeletonBlock className="h-3 w-32" />
      </div>
    ))}
  </div>
);
