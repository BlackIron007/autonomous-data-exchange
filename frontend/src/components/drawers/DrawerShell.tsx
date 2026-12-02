"use client";

import { ReactNode } from "react";
import { X } from "lucide-react";

interface DrawerShellProps {
  title: string;
  subtitle: string;
  stageNum: string;
  onClose: () => void;
  children: ReactNode;
  wide?: boolean;
}

export function DrawerShell({
  title,
  subtitle,
  stageNum,
  onClose,
  children,
  wide = false,
}: DrawerShellProps) {
  return (
    <aside
      data-testid={`drawer-${stageNum}`}
      className={`fixed top-14 right-0 bottom-0 z-40 bg-white border-l border-gt-border flex flex-col ${
        wide ? "w-full sm:w-[660px]" : "w-full sm:w-[540px]"
      }`}
    >
      <div className="px-5 py-3.5 border-b border-gt-border flex items-start justify-between gap-3 bg-gt-canvas/60">
        <div>
          <div className="text-[10px] font-mono uppercase tracking-wider text-gt-purple font-semibold">
            Workbench Stage {stageNum}
          </div>
          <h2 className="text-sm font-semibold text-gt-ink mt-0.5">{title}</h2>
          <p className="text-xs text-gt-slate mt-0.5">{subtitle}</p>
        </div>
        <button
          type="button"
          onClick={onClose}
          data-testid="drawer-close-btn"
          aria-label="Close drawer"
          className="p-1.5 rounded-md border border-gt-border bg-white hover:bg-gt-canvas text-gt-slate"
        >
          <X className="w-4 h-4" strokeWidth={1.5} />
        </button>
      </div>
      <div className="flex-1 overflow-y-auto p-5 space-y-5">{children}</div>
    </aside>
  );
}
