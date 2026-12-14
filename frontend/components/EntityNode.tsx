"use client";

import React from "react";
import { Handle, Position, type NodeProps } from "@xyflow/react";

export interface EntityNodeData extends Record<string, unknown> {
  label: string;
  entityType: string;
  degree?: number;
  sourceCount?: number;
  highlighted?: boolean;
  selected?: boolean;
}

const TYPE_STYLES: Record<
  string,
  { border: string; badge: string; accent: string; bg: string }
> = {
  Person: {
    border: "border-sky-400/50",
    badge: "bg-sky-500/20 text-sky-300 border-sky-400/30",
    accent: "bg-sky-400",
    bg: "bg-[#0c1a33]",
  },
  Team: {
    border: "border-indigo-400/50",
    badge: "bg-indigo-500/20 text-indigo-300 border-indigo-400/30",
    accent: "bg-indigo-400",
    bg: "bg-[#111938]",
  },
  Technology: {
    border: "border-cyan-400/50",
    badge: "bg-cyan-500/20 text-cyan-300 border-cyan-400/30",
    accent: "bg-cyan-400",
    bg: "bg-[#0b1f33]",
  },
  Project: {
    border: "border-violet-400/50",
    badge: "bg-violet-500/20 text-violet-300 border-violet-400/30",
    accent: "bg-violet-400",
    bg: "bg-[#161838]",
  },
  Decision: {
    border: "border-amber-400/60",
    badge: "bg-amber-500/20 text-amber-300 border-amber-400/30",
    accent: "bg-amber-400",
    bg: "bg-[#1f1c2e]",
  },
  Event: {
    border: "border-rose-400/50",
    badge: "bg-rose-500/20 text-rose-300 border-rose-400/30",
    accent: "bg-rose-400",
    bg: "bg-[#211730]",
  },
  Problem: {
    border: "border-orange-400/60",
    badge: "bg-orange-500/20 text-orange-300 border-orange-400/30",
    accent: "bg-orange-400",
    bg: "bg-[#24161e]",
  },
  Organization: {
    border: "border-teal-400/50",
    badge: "bg-teal-500/20 text-teal-300 border-teal-400/30",
    accent: "bg-teal-400",
    bg: "bg-[#0c202a]",
  },
  Date: {
    border: "border-slate-500/50",
    badge: "bg-slate-600/30 text-slate-300 border-slate-500/30",
    accent: "bg-slate-400",
    bg: "bg-navy-900",
  },
};

export function EntityNode({ data }: NodeProps) {
  const nodeData = data as EntityNodeData;
  const style = TYPE_STYLES[nodeData.entityType] || TYPE_STYLES.Technology;

  return (
    <div
      className={`relative min-w-[148px] max-w-[210px] rounded-xl border px-3 py-2.5 shadow-lg transition-all ${style.bg} ${
        nodeData.selected
          ? "border-blue-400 ring-2 ring-blue-400/60 shadow-blue-500/20"
          : nodeData.highlighted
          ? `${style.border} ring-1 ring-cyan-400/40`
          : style.border
      }`}
    >
      <Handle
        type="target"
        position={Position.Left}
        className="!h-2 !w-2 !border-navy-900 !bg-blue-400"
      />
      <div className={`absolute left-0 top-2.5 bottom-2.5 w-1 rounded-r ${style.accent}`} />
      <div className="pl-1.5">
        <div className="flex items-center justify-between gap-2">
          <span
            className={`inline-block rounded-full border px-1.5 py-0.5 text-[9px] font-semibold uppercase tracking-wider ${style.badge}`}
          >
            {nodeData.entityType}
          </span>
          {typeof nodeData.degree === "number" && nodeData.degree > 0 && (
            <span className="text-[10px] font-mono text-slate-400">
              {nodeData.degree} links
            </span>
          )}
        </div>
        <div className="mt-1.5 truncate text-xs font-semibold text-slate-100" title={nodeData.label}>
          {nodeData.label}
        </div>
      </div>
      <Handle
        type="source"
        position={Position.Right}
        className="!h-2 !w-2 !border-navy-900 !bg-blue-400"
      />
    </div>
  );
}
