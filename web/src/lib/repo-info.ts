import "server-only";

import { marked } from "marked";

marked.setOptions({ async: false, gfm: true, breaks: false });

export function renderMarkdown(text: string): string {
  if (!text) return "";
  try {
    const html = marked.parse(text);
    return typeof html === "string" ? html : "";
  } catch {
    return "";
  }
}

export interface Release {
  tag: string;
  title: string;
  codename: string | null;
  bodyHtml: string;
  publishedAt: string;
  htmlUrl: string;
  prerelease: boolean;
}

/** The build's version stamp, shared with every page through the root layout.
 *
 * It holds no release notes on purpose. The layout hands this to a client
 * context, so Next.js serializes it into every page it renders: when it carried
 * all release bodies, every docs page shipped ~1.5 MB of hidden release HTML
 * and passed 2 MB. The landing page reads its releases with `getHomeReleases`.
 */
export interface RepoInfo {
  version: string;
  codename: string;
  buildDate: string;
  sha: string;
}

export const REPO = "ai-2070/net";

export const FALLBACK: RepoInfo = {
  version: "v0.0.0",
  codename: "—",
  buildDate: "—",
  sha: "0000000",
};

export interface GhCommit {
  sha?: string;
  commit?: { committer?: { date?: string } };
}

export interface GhRelease {
  tag_name?: string;
  name?: string | null;
  body?: string | null;
  published_at?: string | null;
  html_url?: string;
  prerelease?: boolean;
}

export function extractCodename(
  title: string | undefined | null,
): string | null {
  if (!title) return null;
  const m = title.match(/["“”]([^"“”]+)["“”]/);
  return m && m[1] ? m[1] : null;
}

// Matches an alpha/beta prerelease identifier in a semver tag, e.g.
// `v1.2.0-alpha`, `v1.2.0-beta.3`, `1.2.0alpha1`. Bounded so a stable
// tag that merely contains the substring elsewhere isn't excluded.
const ALPHA_BETA_RE = /[-._]?(alpha|beta)(\b|\d|[-._])/i;

// A release is "stable" when GitHub hasn't flagged it as a prerelease
// and its tag carries no alpha/beta identifier.
export function isStableRelease(r: GhRelease): boolean {
  if (r.prerelease) return false;
  return !ALPHA_BETA_RE.test(r.tag_name ?? "");
}

export function ghHeaders(): HeadersInit {
  const headers: Record<string, string> = {
    Accept: "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
  };
  if (process.env.GITHUB_TOKEN) {
    headers.Authorization = `Bearer ${process.env.GITHUB_TOKEN}`;
  }
  return headers;
}

export function formatDate(iso: string): string {
  return iso.slice(0, 10).replace(/-/g, ".");
}

export async function fetchLatestRelease(): Promise<{
  tag: string;
  codename: string | null;
} | null> {
  try {
    const res = await fetch(
      `https://api.github.com/repos/${REPO}/releases/latest`,
      { headers: ghHeaders(), cache: "force-cache" },
    );
    if (!res.ok) return null;
    const data = (await res.json()) as GhRelease;
    if (!data.tag_name) return null;
    return {
      tag: data.tag_name,
      codename: extractCodename(data.name),
    };
  } catch {
    return null;
  }
}

export async function fetchHeadCommit(): Promise<{
  sha: string;
  date: string;
} | null> {
  try {
    const res = await fetch(
      `https://api.github.com/repos/${REPO}/commits/HEAD`,
      { headers: ghHeaders(), cache: "force-cache" },
    );
    if (!res.ok) return null;
    const data = (await res.json()) as GhCommit;
    const sha = (data.sha ?? "").slice(0, 7);
    const date = data.commit?.committer?.date ?? "";
    if (!sha || !date) return null;
    return { sha, date };
  } catch {
    return null;
  }
}

export async function fetchAllReleases(): Promise<ReadonlyArray<Release>> {
  try {
    const res = await fetch(
      `https://api.github.com/repos/${REPO}/releases?per_page=100`,
      { headers: ghHeaders(), cache: "force-cache" },
    );
    if (!res.ok) return [];
    const data = (await res.json()) as ReadonlyArray<GhRelease>;
    return data.flatMap<Release>((r) => {
      if (!r.tag_name || !isStableRelease(r)) return [];
      const md = (r.body ?? "").replace(/\r\n/g, "\n").trim();
      return [
        {
          tag: r.tag_name,
          title: r.name ?? r.tag_name,
          codename: extractCodename(r.name),
          bodyHtml: renderMarkdown(md),
          publishedAt: r.published_at ?? "",
          htmlUrl:
            r.html_url ??
            `https://github.com/${REPO}/releases/tag/${r.tag_name}`,
          prerelease: r.prerelease ?? false,
        },
      ];
    });
  } catch {
    return [];
  }
}

export async function getRepoInfo(): Promise<RepoInfo> {
  const [release, head] = await Promise.all([
    fetchLatestRelease(),
    fetchHeadCommit(),
  ]);
  return {
    version: release?.tag ?? FALLBACK.version,
    codename: release?.codename ?? FALLBACK.codename,
    buildDate: head ? formatDate(head.date) : FALLBACK.buildDate,
    sha: head ? head.sha : FALLBACK.sha,
  };
}

/** A release as the landing page lists it, with its page in the docs if one exists. */
export interface HomeRelease extends Release {
  docsHref: string | null;
}

/** How many releases the landing page shows in full; the rest live in the docs. */
export const HOME_RELEASES = 3;

// `v0.48.0` → `0.48`, `v0.45.1` → `0.45.1`: the form the docs' release
// file names use (`RELEASE_v0.48_COMIN_UNDER_FIRE.md`).
function docsVersion(tag: string): string {
  return tag.replace(/^v/i, "").replace(/^(\d+\.\d+)\.0$/, "$1");
}

/** The newest releases for the landing page, each linked to its docs page.
 *
 * `releaseSlugs` are the docs' release page slugs (`release-v0.48-comin-under-fire`),
 * passed in so this module stays free of the docs tree. */
export async function getHomeReleases(
  releaseSlugs: ReadonlyArray<string>,
): Promise<ReadonlyArray<HomeRelease>> {
  const all = await fetchAllReleases();
  return all.slice(0, HOME_RELEASES).map((r) => {
    const prefix = `release-v${docsVersion(r.tag)}-`;
    const slug = releaseSlugs.find((s) => s.startsWith(prefix));
    return { ...r, docsHref: slug ? `/docs/releases/${slug}` : null };
  });
}
