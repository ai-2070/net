This is a [Next.js](https://nextjs.org) project bootstrapped with [`create-next-app`](https://nextjs.org/docs/app/api-reference/cli/create-next-app).

## Getting Started

First, run the development server:

```bash
bun install
bun dev
```

Open [http://localhost:3000](http://localhost:3000) with your browser to see the result.

You can start editing the page by modifying `app/page.tsx`. The page auto-updates as you edit the file.

This project uses [`next/font`](https://nextjs.org/docs/app/building-your-application/optimizing/fonts) to automatically optimize and load [Geist](https://vercel.com/font), a new font family for Vercel.

## Keyword links in docs

Curated keywords render as links in docs prose automatically. Nothing in the
markdown changes — the pass runs at render time, so the source stays plain
markdown for the readers that consume it raw (agents, the skill corpus) and for
GitHub.

Add a term to `src/lib/keyword-links.ts`:

```ts
{ term: "RedEX", slug: "guides/durable-logs" },
```

- Only the **first occurrence per page** is linked; later mentions stay plain.
- Matching is **case-insensitive** and **exact otherwise** — `RedEX`, `Redex`,
  and `redex` all link, but one map entry per term (a second casing is a build
  error). The link text keeps the spelling as written in the prose.
- Word boundaries are enforced, so `RedEX` does not match inside `RedEXFile` and
  `MCP` does not match inside `MCPs`. When one term contains another
  (`MCP bridge` / `MCP`) the longer one wins.
- Links inside code, inline code, headings, and existing links are never
  rewritten; a page never links to itself.
- `slug` must resolve. `assertKeywordLinksResolve` runs from
  `generateStaticParams`, so a renamed page fails the build instead of leaving a
  dead keyword — the map is data, not markdown, so `bun run check:docs` cannot
  see it.

The index that resolves a slug to its URL and title is `src/lib/doc-index.ts`;
the renderer is `src/lib/remark-keyword-links.ts`.

## Code in several languages

Adjacent code fences in different SDK languages render as one tabbed block that
follows the reader's language (the dock at the bottom of every docs page):

````md
```rust
node.publish(&channel, payload).await?;
```

```python
node.publish(channel, payload)
```
````

- The convention is **adjacency**: nothing but blank lines between the fences.
  A sentence between two fences makes them two blocks, and so does a titled
  fence (one carrying `title="…"`), which always stands alone. There is no
  wrapper element, so the source stays plain markdown.
- Fences that count: `rust` / `rs`, `typescript` / `ts`, `python` / `py`, `go`,
  `c`. Shell, TOML, JSON and `text` fences never join a group.
- Two adjacent fences in the **same** language are two blocks, not one group.
- Tab order is fixed (Rust, TypeScript, Python, Go, C) whatever order the
  fences are written in.
- **Leave a language out when its binding does not have the API.** A reader on
  that language is told the snippet has no version for them and which one they
  are looking at. Never fill the gap with a translation of another binding's
  code.
- Every SDK symbol a group names goes in `docs/data/spine-symbols.yaml` under
  `inline:`, keyed by lens: `rust`, `typescript`, `python`, `go` or `c`.
  `.github/scripts/check-spine-symbols.py` then requires it to exist in that
  binding's source and to appear in a fence of that language. A `c` row resolves
  against the shipped headers (`net/crates/net/include/*.h`), not the Rust behind
  them, and is accepted under `inline:` only: C has no spine fragments.

Use this for a guide whose snippets are woven through its prose. A page whose
language-specific part is a single block (an install step, one helper) can
instead be a folder with `_shared.md` and one fragment per language, which gives
each language its own URL.

The grouping pass is `src/lib/rehype-code-groups.ts`; the tabs are
`src/components/CodeGroup.tsx`.

## Learn More

To learn more about Next.js, take a look at the following resources:

- [Next.js Documentation](https://nextjs.org/docs) - learn about Next.js features and API.
- [Learn Next.js](https://nextjs.org/learn) - an interactive Next.js tutorial.

You can check out [the Next.js GitHub repository](https://github.com/vercel/next.js) - your feedback and contributions are welcome!

## Deploy on Vercel

The easiest way to deploy your Next.js app is to use the [Vercel Platform](https://vercel.com/new?utm_medium=default-template&filter=next.js&utm_source=create-next-app&utm_campaign=create-next-app-readme) from the creators of Next.js.

Check out our [Next.js deployment documentation](https://nextjs.org/docs/app/building-your-application/deploying) for more details.
