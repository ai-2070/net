"use client";

import { useCallback } from "react";
import { useRouter } from "next/navigation";
import type { Language } from "@/lib/docs-language";
import { useLanguageStore } from "@/store/useLanguageStore";

/** What choosing a language does, for every control that offers the choice.
 *
 * Two controls do: the floating dock and the tab strip on a code group. They
 * have to agree, because the failure when they do not is specific — on a page
 * with per-language readings the URL *is* the language, and `RenditionLinks`
 * re-adopts it as reader context on every render. A control that only wrote the
 * store there would be overruled a tick later and visibly snap back.
 *
 * So: where the current page has a reading for that language, go to it, and
 * record the choice as `pending` — the store applies it when this page's links
 * are withdrawn, i.e. once the page that could overrule it is gone. Everywhere
 * else, set reader context directly.
 *
 * NOT "let the destination adopt it". That was the earlier rule, and it holds
 * only when the destination is itself a rendition page. The C pill on a
 * projected spine page (`sdk/python/announce` → `sdk/c/…`) goes to a regular
 * annex page that adopts nothing, so the reader arrived on C with the dock still
 * on Python. Writing the store immediately instead is no better: the page being
 * left writes its own lens back before the navigation lands.
 */
export function usePickLanguage(): (l: Language) => void {
  const router = useRouter();
  const setLanguage = useLanguageStore((s) => s.setLanguage);
  const setPending = useLanguageStore((s) => s.setPending);
  const renditions = useLanguageStore((s) => s.renditions);
  const language = useLanguageStore((s) => s.language);
  return useCallback(
    (l: Language) => {
      const href = renditions?.[l];
      if (href) {
        // Already the reader's language (the bare router page of an adaptive
        // folder, say): nothing to apply, and a pending value left behind by a
        // navigation that changes no links would fire on some later page.
        setPending(l === language ? null : l);
        router.push(href);
        return;
      }
      setLanguage(l);
    },
    [router, setLanguage, setPending, renditions, language],
  );
}
