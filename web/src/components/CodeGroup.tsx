"use client";

import { useLayoutEffect, useRef, type ReactNode } from "react";
import { Tabs } from "@base-ui/react/tabs";
import { CopyButton } from "@/components/CopyButton";
import { LANGUAGE_LABEL, type Language } from "@/lib/docs-language";
import { useLanguageStore } from "@/store/useLanguageStore";
import { usePickLanguage } from "@/store/usePickLanguage";

export type CodeGroupPanel = {
  lang: Language;
  /** Raw source, for the copy button. */
  text: string;
  /** The highlighted `<pre>`, rendered on the server. */
  node: ReactNode;
};

/** One snippet in several languages; the reader's language picks which shows.
 *
 * Built by `rehypeCodeGroups` from adjacent fences — see that file for the
 * authoring convention and for why this exists beside per-language renditions.
 *
 * THE SELECTION IS THE DOCS' LANGUAGE, NOT THIS BLOCK'S. A tab here is the same
 * choice as a pill on the dock: it changes reader context, so every other group
 * on the page, the sidebar and the next page all follow. A reader who picks
 * Python on the first snippet of a guide should not have to pick it again on
 * the second.
 *
 * WHEN THE READER'S LANGUAGE IS NOT IN THE GROUP, the group says so. It shows
 * the first language it has, and a line above the code names both what the
 * reader asked for and what they are looking at. Showing another language's
 * code unannounced is the one thing the docs doctrine forbids outright: a Go
 * reader handed Rust under a neutral header will try to translate it, and the
 * usual reason a language is missing is that the API is not there to translate
 * to.
 *
 * ON A PAGE WHOSE URL NAMES A LANGUAGE, THAT LANGUAGE WINS — `pageLanguage`,
 * passed down from the server. The store cannot stand in for it there: it starts
 * on the default so the server HTML matches first paint, resolves the stored
 * preference after mount, and only then does `RenditionLinks` adopt the URL's
 * lens. Reading the store alone, `/…/python` painted the Rust panel, then
 * possibly the stored preference, and only then Python. The URL is known at
 * render time, so the right panel is in the server HTML. A tab click there still
 * goes through `usePickLanguage`, which navigates, so the URL stays the truth.
 */
export function CodeGroup({
  panels,
  pageLanguage,
}: {
  panels: CodeGroupPanel[];
  /** The language this page's URL is — a rendition lens or the C boundary.
   *  Absent on pages with one reading for everyone. */
  pageLanguage?: Language;
}) {
  const stored = useLanguageStore((s) => s.language);
  const language = pageLanguage ?? stored;
  const pick = usePickLanguage();
  const root = useRef<HTMLDivElement>(null);
  // Where this group sat in the viewport when the reader clicked one of its
  // tabs. Switching language resizes every group on the page at once, so the
  // groups above this one push it up or down; without compensation the block
  // the reader just clicked jumps out from under the pointer.
  const anchorTop = useRef<number | null>(null);

  const own = panels.find((p) => p.lang === language);
  const active = own ?? panels[0];

  // biome-ignore lint/correctness/useExhaustiveDependencies: `language` is the trigger, not an input — the effect has to run after the commit that resizes the groups, and that commit is the language changing.
  useLayoutEffect(() => {
    const before = anchorTop.current;
    anchorTop.current = null;
    if (before === null || !root.current) return;
    const delta = root.current.getBoundingClientRect().top - before;
    // `instant` because the page sets `scroll-behavior: smooth`: an animated
    // correction would let the block jump first and slide back afterwards.
    if (delta !== 0) window.scrollBy({ top: delta, behavior: "instant" });
  }, [language]);

  if (!active) return null;

  return (
    <Tabs.Root
      ref={root}
      value={active.lang}
      onValueChange={(value) => {
        anchorTop.current = root.current?.getBoundingClientRect().top ?? null;
        pick(value as Language);
      }}
      className="my-6 border border-line overflow-hidden bg-[#050706]"
    >
      <div className="flex items-center justify-between gap-3 border-b border-line pr-3 bg-bg-2/60">
        <Tabs.List
          aria-label="Code language"
          className="flex min-w-0 overflow-x-auto"
        >
          {panels.map((p) => (
            <Tabs.Tab
              key={p.lang}
              value={p.lang}
              className="cursor-pointer shrink-0 font-mono text-[10px] tracking-[0.14em] uppercase px-3 py-1.5 border-r border-line text-ink-dim transition-colors hover:text-ink data-[active]:text-accent data-[active]:bg-accent/[0.08] focus-visible:outline focus-visible:outline-1 focus-visible:-outline-offset-1 focus-visible:outline-accent"
            >
              {LANGUAGE_LABEL[p.lang]}
            </Tabs.Tab>
          ))}
        </Tabs.List>
        <CopyButton text={active.text} />
      </div>
      {own ? null : (
        <p
          role="note"
          className="m-0 border-b border-line px-3 py-1.5 font-mono text-[10.5px] leading-[1.6] text-ink-dim"
        >
          <span className="text-warn">!</span> No{" "}
          {LANGUAGE_LABEL[language]} version of this snippet — showing{" "}
          {LANGUAGE_LABEL[active.lang]}.
        </p>
      )}
      {panels.map((p) => (
        <Tabs.Panel key={p.lang} value={p.lang} tabIndex={-1}>
          {p.node}
        </Tabs.Panel>
      ))}
    </Tabs.Root>
  );
}
