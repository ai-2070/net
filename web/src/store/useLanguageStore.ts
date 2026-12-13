"use client";

import { create } from "zustand";
import { persist } from "zustand/middleware";
import { superjsonStorage } from "@/store/superjson";
import {
  DEFAULT_LANGUAGE,
  isLanguage,
  type Language,
} from "@/lib/docs-language";

const STORAGE_KEY = "net-docs-lang";

/** Where each language's reading of the CURRENT page lives, when the current
 *  page has per-language readings at all.
 *
 *  Published by the page rather than derived from the URL, because two URL
 *  shapes are in play (D1's `<page>/<lens>` suffix and D8's `sdk/<lens>/<page>`
 *  prefix) and one of them has holes: there is no `/docs/sdk/c/announce`. A dock
 *  that rewrote the path by pattern would hand a C reader a 404 on five of seven
 *  spine pages. The page already computes these hrefs for its own chooser, so it
 *  publishes them and nothing has to guess. */
export type RenditionLinks = Partial<Record<Language, string>>;

export interface LanguageState {
  language: Language;
  /** Null on a page with one reading for everyone. */
  renditions: RenditionLinks | null;
  /** Publish (or, with null, withdraw) the current page's links. Also the
   *  moment a `pending` language takes effect — see below. */
  setRenditions: (r: RenditionLinks | null) => void;
  /** A language the reader chose by navigating away from a rendition page,
   *  applied when that page's links are withdrawn or replaced.
   *
   *  Why it waits. Written immediately, the page being left would overrule it:
   *  `RenditionLinks` re-adopts the URL's lens whenever the store disagrees, so
   *  the new language would snap back before the navigation landed. Left to the
   *  destination instead, it is lost whenever the destination does not adopt a
   *  language — and the C pill on a projected spine page goes to a REGULAR page
   *  in the `sdk/c` annex, which mounts no `RenditionLinks`. The reader then sat
   *  on a C page with the dock still saying Python.
   *
   *  Applying it when the source page's links go away covers both: the old page
   *  can no longer overrule it, and it no longer depends on the destination
   *  doing anything. Not persisted — it means nothing outside one navigation. */
  pending: Language | null;
  setPending: (l: Language | null) => void;
  /** True once the client has resolved the real preference from URL /
   * localStorage. Gate first-paint-sensitive render on this so the server
   * and the client's first paint agree on DEFAULT_LANGUAGE. */
  hydrated: boolean;
  setLanguage: (l: Language) => void;
  /** Resolve the persisted preference (via the persist middleware) and let
   * the URL (`?lang=`) override it. Idempotent — safe to call repeatedly
   * (e.g. StrictMode's double-mount). Runs post-mount so SSR first paint
   * stays on the default. */
  hydrate: () => Promise<void>;
}

export const useLanguageStore = create<LanguageState>()(
  persist(
    (set, get) => ({
      // Always start on the default so the server-rendered HTML matches the
      // client's first paint. `hydrate()` loads the real preference post-mount
      // (persist runs with skipHydration, so nothing loads before then).
      language: DEFAULT_LANGUAGE,
      renditions: null,
      pending: null,
      hydrated: false,
      setRenditions: (r: RenditionLinks | null) =>
        set((s) =>
          s.pending === null
            ? { renditions: r }
            : { renditions: r, language: s.pending, pending: null },
        ),
      setPending: (l: Language | null) => set({ pending: l }),
      // persist auto-writes the new language to superjson storage on change.
      setLanguage: (l: Language) => set({ language: l }),
      hydrate: async () => {
        if (get().hydrated) return;
        // Pull the persisted value in now (skipHydration deferred it).
        await useLanguageStore.persist.rehydrate();
        // URL param wins over storage so shared links land users in the
        // intended language. Setting it here also persists it for next time.
        const fromUrl = new URLSearchParams(window.location.search).get("lang");
        if (isLanguage(fromUrl)) set({ language: fromUrl });
        set({ hydrated: true });
      },
    }),
    {
      name: STORAGE_KEY,
      storage: superjsonStorage,
      // Only the preference is persisted — `hydrated` is per-session client
      // state, not something to restore from disk.
      partialize: (s) => ({ language: s.language }),
      // Keep SSR first paint on the default; `hydrate()` rehydrates on mount.
      skipHydration: true,
    },
  ),
);

// Cross-tab sync — picking a language in one tab updates the others by
// re-reading the persisted (superjson-encoded) value. Attached once at module
// load; the store is a session-lifetime singleton, so there's nothing to tear
// down.
if (typeof window !== "undefined") {
  window.addEventListener("storage", (e: StorageEvent) => {
    if (e.key !== STORAGE_KEY) return;
    void useLanguageStore.persist.rehydrate();
  });
}
