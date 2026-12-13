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
 * So: where the current page has a reading for that language, go to it and let
 * the page that arrives adopt the language; everywhere else, set reader
 * context. Doing both on a rendition page wrote the new language, had
 * `RenditionLinks` write the old one back, then wrote the new one again on
 * arrival: three storage writes, each broadcast to other tabs.
 */
export function usePickLanguage(): (l: Language) => void {
  const router = useRouter();
  const setLanguage = useLanguageStore((s) => s.setLanguage);
  const renditions = useLanguageStore((s) => s.renditions);
  return useCallback(
    (l: Language) => {
      const href = renditions?.[l];
      if (href) {
        router.push(href);
        return;
      }
      setLanguage(l);
    },
    [router, setLanguage, renditions],
  );
}
