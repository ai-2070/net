import { fenceLanguage, type Language } from "@/lib/docs-language";

// Collapses a run of adjacent code fences, one per language, into a single
// group the reader's language selects from.
//
// THE AUTHORING CONVENTION IS ADJACENCY, AND NOTHING ELSE. Two or more fences
// with nothing but blank lines between them, each in a different SDK language,
// are one snippet said several ways:
//
//     ```rust
//     node.publish(&channel, payload).await?;
//     ```
//
//     ```python
//     node.publish(channel, payload)
//     ```
//
// No wrapper element, no directive, no `.mdx`. Docs content is read raw by
// agents and ported verbatim into the skill corpus, so it has to stay portable
// markdown: read as plain text, the block above is still every language's
// version, in order, each labelled by its own fence.
//
// WHY THIS AND NOT A SECOND RENDITION. Composition (`_shared.md` plus a
// per-language fragment) fits a page whose language-specific part is one block
// at the end — an install step, a helper's signature. A guide weaves ten
// snippets through its prose, and each one sits under the sentence that
// explains it; moving them all into a per-language tail would separate every
// explanation from the code it explains. Here only the code switches, so there
// is exactly one copy of each heading and the TOC, the anchors and the link
// checker see an ordinary page.
//
// Runs after rehype-pretty-code, which is what turns a fence into the
// `<figure data-rehype-pretty-code-figure>` this looks for.

type HastNode = {
  type: string;
  tagName?: string;
  value?: string;
  properties?: Record<string, unknown>;
  children?: HastNode[];
};

const FIGURE_MARK = "data-rehype-pretty-code-figure";

/** The property the MDX `div` handler keys on. */
export const CODE_GROUP_PROP = "data-code-group";

function isFigure(node: HastNode): boolean {
  return (
    node.type === "element" &&
    node.tagName === "figure" &&
    node.properties !== undefined &&
    FIGURE_MARK in node.properties
  );
}

function isBlank(node: HastNode): boolean {
  return node.type === "text" && (node.value ?? "").trim() === "";
}

/** The fence token rehype-pretty-code recorded on the `<pre>`. */
function figureFence(node: HastNode): string | undefined {
  for (const child of node.children ?? []) {
    const lang = child.properties?.["data-language"];
    if (typeof lang === "string") return lang;
    const nested = figureFence(child);
    if (nested) return nested;
  }
  return undefined;
}

/** A titled fence is a diagram or a captioned listing — a block with its own
 *  identity, not one language's version of its neighbour. */
function hasCaption(node: HastNode): boolean {
  return (node.children ?? []).some(
    (c) => c.type === "element" && c.tagName === "figcaption",
  );
}

function groupable(node: HastNode): Language | null {
  if (!isFigure(node) || hasCaption(node)) return null;
  return fenceLanguage(figureFence(node));
}

function groupChildren(children: HastNode[]): HastNode[] {
  const out: HastNode[] = [];
  let run: HastNode[] = [];
  let seen = new Set<Language>();
  // Whitespace seen since the last figure in the run. Kept aside so a run that
  // turns out to be a single block is emitted exactly as it came in.
  let gap: HastNode[] = [];

  const flush = () => {
    if (run.length >= 2) {
      out.push({
        type: "element",
        tagName: "div",
        properties: { [CODE_GROUP_PROP]: "" },
        children: run,
      });
    } else {
      out.push(...run);
    }
    out.push(...gap);
    run = [];
    gap = [];
    seen = new Set();
  };

  for (const node of children) {
    const lang = groupable(node);
    if (lang !== null) {
      // The same language twice is two snippets, not two versions of one: the
      // second starts a new run.
      if (seen.has(lang)) flush();
      else gap = [];
      run.push(node);
      seen.add(lang);
      continue;
    }
    if (run.length > 0 && isBlank(node)) {
      gap.push(node);
      continue;
    }
    flush();
    if (node.children) node.children = groupChildren(node.children);
    out.push(node);
  }
  flush();
  return out;
}

export default function rehypeCodeGroups() {
  return (tree: HastNode): void => {
    if (tree.children) tree.children = groupChildren(tree.children);
  };
}
