"use client";

import { Dialog } from "@base-ui/react/dialog";
import { useEffect, useState } from "react";
import { usePathname } from "next/navigation";
import { DocsSidebar } from "@/components/DocsSidebar";
import type { ClientDocTree } from "@/lib/docs";

// Matches `--breakpoint-lg` in globals.css: the width at which the layout
// shows the sidebar inline and this drawer is hidden.
const LG_QUERY = "(min-width: 1024px)";

// Mobile + tablet docs nav. Renders a sticky toggle bar below the main
// NavBar and a slide-in drawer panel. Hidden at `lg` and above (the
// layout shows the sidebar inline at that breakpoint).
//
// The drawer is a Base UI Dialog, which owns Escape-to-close, outside-press
// dismissal, focus trapping and return, and body scroll locking.
export function DocsDrawer({
  tree,
  version,
}: {
  tree: ClientDocTree;
  version?: string;
}) {
  const [open, setOpen] = useState(false);
  const pathname = usePathname() ?? "/docs";

  // Close on route change so navigating from inside the drawer dismisses it.
  useEffect(() => {
    setOpen(false);
  }, [pathname]);

  // Close when the viewport grows to `lg`. The panel is `lg:hidden`, but a
  // modal dialog that is merely hidden would keep the page scroll-locked and
  // outside pointer events blocked.
  useEffect(() => {
    if (!open) return;
    const mq = window.matchMedia(LG_QUERY);
    if (mq.matches) {
      setOpen(false);
      return;
    }
    const onChange = (e: MediaQueryListEvent): void => {
      if (e.matches) setOpen(false);
    };
    mq.addEventListener("change", onChange);
    return () => mq.removeEventListener("change", onChange);
  }, [open]);

  // The "current section" hint in the toggle bar.
  const crumb = pathname
    .replace(/^\/docs\/?/, "")
    .split("/")
    .filter(Boolean);
  const here =
    crumb.length === 0
      ? "index"
      : crumb[crumb.length - 1]!.replace(/-/g, " ");

  return (
    <Dialog.Root open={open} onOpenChange={setOpen}>
      {/* Toggle bar — sticky just below the global NavBar, hidden at lg+. */}
      <div className="lg:hidden sticky top-20 z-40 bg-bg/95 backdrop-blur border-b border-line">
        <Dialog.Trigger
          aria-label="Open docs navigation"
          className="flex items-center gap-3 w-full px-6 py-3 font-mono text-[11px] tracking-[0.18em] uppercase text-ink-dim hover:text-ink transition-colors"
        >
          <span className="text-accent">§</span>
          <span>docs</span>
          <span className="text-ink-faint normal-case tracking-normal truncate">
            / {here}
          </span>
          <span className="ml-auto flex items-center gap-1 text-[10px] tracking-[0.14em] text-accent">
            <span aria-hidden>≡</span> nav
          </span>
        </Dialog.Trigger>

        {/* The language selection has moved to the floating dock, which is
            fixed at every breakpoint and therefore persistent in the way this
            bar was trying to be. Three controls for one piece of state is worse
            than one: at 375px this bar, the drawer panel and the dock were all
            `role="radiogroup"` with the same accessible name, so a screen
            reader met "Documentation language" three times on one page.

            The version slot stays — D6 leaves it empty of behaviour, not of
            presence. */}
        {version ? (
          <div className="flex items-center border-t border-line px-6 py-1.5">
            <span className="ml-auto font-mono text-[9px] tracking-[0.14em] uppercase text-ink-faint shrink-0">
              {version}
            </span>
          </div>
        ) : null}
      </div>

      {/* Backdrop + panel. Base UI keeps them mounted through the exit
          transition; `data-starting-style` / `data-ending-style` mark the
          off-screen states the slide and fade animate from and to. */}
      <Dialog.Portal>
        <Dialog.Backdrop className="lg:hidden fixed inset-0 z-[100] bg-bg/80 backdrop-blur-sm transition-opacity duration-200 data-[starting-style]:opacity-0 data-[ending-style]:opacity-0" />
        <Dialog.Popup
          aria-label="Docs navigation"
          className="lg:hidden fixed top-0 left-0 bottom-0 z-[100] w-[320px] max-w-[88vw] bg-bg border-r border-line shadow-2xl flex flex-col outline-none transition-transform duration-200 ease-out data-[starting-style]:-translate-x-full data-[ending-style]:-translate-x-full"
        >
          <div className="flex items-center justify-between border-b border-line px-5 py-3 shrink-0">
            <span className="font-mono text-[10px] tracking-[0.22em] uppercase text-accent flex items-center gap-2">
              <span className="inline-flex gap-1">
                <span className="frame-dot-r w-[6px] h-[6px] rounded-full" />
                <span className="frame-dot-y w-[6px] h-[6px] rounded-full" />
                <span className="frame-dot-g w-[6px] h-[6px] rounded-full" />
              </span>
              docs.nav
            </span>
            <Dialog.Close
              aria-label="Close"
              className="font-mono text-ink-dim hover:text-accent transition-colors text-[18px] leading-none px-2 -mr-2"
            >
              ×
            </Dialog.Close>
          </div>
          <div className="overflow-y-auto px-5 py-5 grow">
            <DocsSidebar tree={tree} chrome={false} />
          </div>
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
