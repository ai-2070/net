import Link from "next/link";
import { MDXRemote } from "next-mdx-remote/rsc";
import remarkGfm from "remark-gfm";
import rehypePrettyCode, {
  type Options as PrettyCodeOptions,
} from "rehype-pretty-code";
import rehypeSlug from "rehype-slug";
import rehypeAutolinkHeadings from "rehype-autolink-headings";
import { Children, isValidElement } from "react";
import type { ReactNode, AnchorHTMLAttributes } from "react";
import { CodeBlock, extractText } from "@/components/CodeBlock";
import { CodeGroup, type CodeGroupPanel } from "@/components/CodeGroup";
import { fenceLanguage, LANGUAGES, type Language } from "@/lib/docs-language";
import rehypeCodeGroups, { CODE_GROUP_PROP } from "@/lib/rehype-code-groups";
import { getDocIndex } from "@/lib/docs";
import { KEYWORD_LINKS } from "@/lib/keyword-links";
import remarkKeywordLinks from "@/lib/remark-keyword-links";

// Custom Shiki theme keyed to the site palette so code blends with the
// rest of the page (lime strings, cyan keywords, off-white identifiers,
// dim punctuation) instead of fighting it.
const NET_THEME = {
  name: "net",
  type: "dark",
  semanticHighlighting: false,
  colors: {
    "editor.foreground": "#d4dcd0",
    "editor.background": "#0f1410",
  },
  tokenColors: [
    // default fg — cool slate so anything unscoped reads as ambient terminal
    // text rather than full-white prose. Specific scopes below punch through.
    { settings: { foreground: "#a8b5c0" } },
    // comments
    {
      scope: [
        "comment",
        "punctuation.definition.comment",
        "string.quoted.docstring",
      ],
      settings: { foreground: "#6b7568", fontStyle: "italic" },
    },
    // keywords + storage modifiers
    {
      scope: [
        "keyword",
        "keyword.control",
        "keyword.other",
        "storage",
        "storage.type",
        "storage.modifier",
        "keyword.operator.new",
        "keyword.operator.expression",
      ],
      settings: { foreground: "#3df0ff" },
    },
    // strings
    {
      scope: [
        "string",
        "string.quoted",
        "string.template",
        "string.unquoted",
        "punctuation.definition.string",
      ],
      settings: { foreground: "#c4ff3d" },
    },
    // embedded expressions inside strings — back to default
    {
      scope: ["meta.embedded", "source.groovy.embedded"],
      settings: { foreground: "#d4dcd0" },
    },
    // numbers, booleans, null, escape chars
    {
      scope: [
        "constant.numeric",
        "constant.language",
        "constant.character",
        "constant.character.escape",
      ],
      settings: { foreground: "#ff5e3d" },
    },
    // types — warm amber so they stop blending with lime strings.
    // Be very liberal with scopes: Rust grammar uses `entity.name.type.enum`,
    // `entity.name.struct`, `entity.name.trait`, etc. for declarations,
    // and `entity.name.type` for references. TS/JS/Go/C++ have their own.
    {
      scope: [
        "entity.name.type",
        "entity.name.type.struct",
        "entity.name.type.enum",
        "entity.name.type.union",
        "entity.name.type.trait",
        "entity.name.type.impl",
        "entity.name.type.class",
        "entity.name.type.interface",
        "entity.name.type.module",
        "entity.name.type.alias",
        "entity.name.type-alias",
        "entity.name.struct",
        "entity.name.enum",
        "entity.name.union",
        "entity.name.trait",
        "entity.name.impl",
        "entity.name.class",
        "entity.name.interface",
        "entity.name.namespace",
        "entity.other.inherited-class",
        "support.type",
        "support.class",
        "support.type.primitive",
        "support.type.builtin",
        "meta.type.parameters entity.name.type",
        "meta.struct entity.name",
        "meta.enum entity.name",
        "meta.trait entity.name",
        "meta.impl entity.name",
        "storage.type.struct",
        "storage.type.enum",
        "storage.type.trait",
      ],
      settings: { foreground: "#fdf500" },
    },
    // enum variants / constructors — brighter gold so Some/None/Ok/Err
    // and friends read as their own family next to types
    {
      scope: [
        "variable.other.enummember",
        "constant.other.enum",
        "entity.name.constant.enum",
        "entity.other.attribute-name.enum",
      ],
      settings: { foreground: "#e8c44a" },
    },
    // generic variables — cool slate. Distinct from the bright keyword
    // cyan and sky-blue labels; reads as ambient identifier text.
    // Specific roles below (parameters, fields, properties) override.
    {
      scope: ["variable", "variable.other"],
      settings: { foreground: "#a8b5c0" },
    },
    // object keys / struct fields / function parameters / kwargs / attrs
    // — sky blue. These are the "labels" of code (the names of things in
    // a structure) and were invisible at default ink. Now they read as
    // their own role distinct from variable references.
    {
      scope: [
        // JS / TS object-literal keys
        "meta.object-literal.key",
        "meta.object-literal.key string",
        "meta.object.member.key",
        "meta.object.key",
        "string.unquoted.key",
        "support.type.property-name",

        // member / property access (foo.bar.baz)
        "variable.other.property",
        "variable.object.property",
        "variable.other.object.property",
        "variable.other.member",
        "variable.other.member.field",

        // function parameters — declarations AND usage inside the body
        // both light up; call-site positional args stay default
        "variable.parameter",
        "variable.parameter.function",
        "variable.parameter.function-call",
        "meta.function.parameters variable.parameter",
        "meta.function-call.arguments variable.parameter",
        "meta.function entity.name.parameter",

        // struct / record / enum-variant fields (Rust, Go, TS, etc.)
        "entity.name.field",
        "variable.other.field",
        "variable.other.declaration.field",
        "variable.other.assignment.field",
        "meta.struct.field variable.other",
        "meta.struct.body variable.other",
        "meta.enum.body variable.other",
        "meta.struct.variant variable.other",

        // Python kwargs
        "meta.function-call.python variable.parameter",

        // HTML / JSX / XML attributes
        "entity.other.attribute-name",
      ],
      settings: { foreground: "#7dd3fc" },
    },
    // function & method names — vivid violet. Functions are the verbs of
    // code and deserve their own neon hue against the cyan/lime/orange
    // backdrop. Violet reads as cyberpunk-neon rather than synthwave-pink.
    {
      scope: [
        "entity.name.function",
        "support.function",
        "entity.name.function.call",
        "entity.name.function.definition",
        "meta.function-call entity.name.function",
        "meta.function-call.method entity.name.function",
        "meta.method-call entity.name.function",
        "meta.function entity.name",
        "variable.function",
        "variable.other.method",
        "support.function.builtin",
      ],
      settings: { foreground: "#ff003e" },
    },
    // macros (Rust `assert_eq!`, `vec![]`, `println!`) — dim accent
    {
      scope: [
        "entity.name.function.macro",
        "support.function.macro",
        "keyword.other.macro",
        "meta.macro",
      ],
      settings: { foreground: "#9eda20" },
    },
    // punctuation + operators — fade out
    {
      scope: [
        "punctuation",
        "punctuation.separator",
        "punctuation.terminator",
        "meta.brace",
        "keyword.operator",
      ],
      settings: { foreground: "#6b7568" },
    },
    // decorators / attributes (Rust #[derive(...)], TS @decorator, HTML tags)
    {
      scope: [
        "meta.attribute",
        "punctuation.definition.attribute",
        "entity.name.tag",
        "tag.attribute",
      ],
      settings: { foreground: "#6b8a1e" },
    },
    // markdown
    {
      scope: ["markup.heading", "entity.name.section"],
      settings: { foreground: "#c4ff3d", fontStyle: "bold" },
    },
    {
      scope: ["markup.bold"],
      settings: { foreground: "#d4dcd0", fontStyle: "bold" },
    },
    {
      scope: ["markup.italic"],
      settings: { foreground: "#3df0ff", fontStyle: "italic" },
    },
    {
      scope: ["markup.inline.raw", "markup.fenced_code"],
      settings: { foreground: "#9eda20" },
    },
    {
      scope: ["markup.underline.link"],
      settings: { foreground: "#3df0ff" },
    },
    {
      scope: ["markup.inserted"],
      settings: { foreground: "#c4ff3d" },
    },
    {
      scope: ["markup.deleted"],
      settings: { foreground: "#ff5e3d" },
    },
  ],
} as const;

const prettyCodeOptions: PrettyCodeOptions = {
  // biome-ignore lint/suspicious/noExplicitAny: the `as const` theme literal does not satisfy rehype-pretty-code's theme type
  theme: NET_THEME as any,
  keepBackground: false,
  defaultLang: { block: "text", inline: "text" },
};

const Callout = ({
  variant,
  label,
  children,
}: {
  variant: "note" | "tip" | "warn";
  label: string;
  children?: ReactNode;
}) => {
  const styles = {
    note: {
      border: "border-cyan",
      bg: "bg-cyan/[0.04]",
      tag: "text-cyan",
      glyph: "▸",
    },
    tip: {
      border: "border-accent",
      bg: "bg-accent/[0.04]",
      tag: "text-accent",
      glyph: "★",
    },
    warn: {
      border: "border-warn",
      bg: "bg-warn/[0.04]",
      tag: "text-warn",
      glyph: "▲",
    },
  }[variant];
  return (
    <div
      className={`border-l-2 ${styles.border} ${styles.bg} pl-5 pr-5 py-4 my-6 text-[13.5px] text-ink leading-[1.75] font-mono font-light`}
    >
      <div
        className={`${styles.tag} font-mono text-[10px] tracking-[0.14em] uppercase mb-1.5 font-semibold`}
      >
        {styles.glyph} {label}
      </div>
      <div className="docs-callout-body [&>p:last-child]:mb-0">{children}</div>
    </div>
  );
};

// Class names rehype-autolink-headings emits get stringified to a space-
// separated string by the MDX→React bridge; this checks both forms.
function hasAnchorClass(value: unknown): boolean {
  if (typeof value === "string") return value.split(/\s+/).includes("anchor");
  if (Array.isArray(value)) return value.includes("anchor");
  return false;
}

const headingClasses = {
  // hover-reveal the anchor link
  base: "group [&_.anchor]:opacity-0 hover:[&_.anchor]:opacity-100 focus-within:[&_.anchor]:opacity-100",
};

const LINK_CLASS =
  "text-accent underline decoration-accent-dim underline-offset-[3px] hover:text-ink";

// Resolve a `./`- or `../`-relative markdown href the way its author meant
// it: against the directory the *file* lives in, not against the URL the
// page happens to render at. Those differ for folder READMEs —
// `start/README.md` renders at `/docs/start`, so the browser would resolve
// `./quickstart` to `/docs/quickstart` and 404. `check-doc-links` rejects
// relative hrefs outright; this is the runtime backstop for anything that
// slips in, and it keeps such links in-app instead of opening a new tab.
function resolveRelativeHref(href: string, baseDir: readonly string[]): string {
  const [target, frag] = href.split("#");
  const segments = [...baseDir];
  for (const part of target.split("/")) {
    if (part === "" || part === ".") continue;
    if (part === "..") segments.pop();
    else segments.push(part.replace(/\.mdx?$/, ""));
  }
  const path = segments.join("/");
  return `/docs${path ? `/${path}` : ""}${frag ? `#${frag}` : ""}`;
}

function makeAnchor(baseDir: readonly string[] = []) {
  return function Anchor(props: AnchorHTMLAttributes<HTMLAnchorElement>) {
    const href = props.href ?? "";

    // Heading anchor link from rehype-autolink-headings.
    if (hasAnchorClass(props.className)) {
      return (
        <a
          {...props}
          className="anchor ml-2 text-ink-faint hover:text-accent transition-opacity no-underline font-mono align-middle"
          aria-label="Anchor"
        >
          #
        </a>
      );
    }

    if (href.startsWith("/") || href.startsWith("#")) {
      return (
        <Link href={href} className={LINK_CLASS} title={props.title}>
          {props.children}
        </Link>
      );
    }
    if (href.startsWith("./") || href.startsWith("../")) {
      return (
        <Link
          href={resolveRelativeHref(href, baseDir)}
          className={LINK_CLASS}
          title={props.title}
        >
          {props.children}
        </Link>
      );
    }
    return (
      <a
        {...props}
        target="_blank"
        rel="noopener noreferrer"
        className={LINK_CLASS}
      />
    );
  };
}


/** Pull a rehype-pretty-code `<figcaption>` out of a figure's children.
 *
 * The caption is emitted as a plain `figcaption` element (we deliberately do not
 * map one in `mdxComponents`, so its type is the string), which makes it
 * detectable without reaching into rehype internals. */
function splitCaption(children: ReactNode): {
  caption: ReactNode | null;
  rest: ReactNode[];
} {
  let caption: ReactNode | null = null;
  const rest: ReactNode[] = [];
  for (const child of Children.toArray(children)) {
    if (isValidElement(child) && child.type === "figcaption") {
      caption = (child.props as { children?: ReactNode }).children ?? null;
    } else {
      rest.push(child);
    }
  }
  return { caption, rest };
}

/** The fence language, read off the `<pre>` rather than the `<figure>`.
 *
 * rehype-pretty-code puts `data-language` on the `<pre>` and `<code>` it emits,
 * NOT on the wrapping figure. Reading it from the figure's own props therefore
 * always produced `undefined`, and every block on the site rendered its chrome
 * label as the fallback "CODE" — including a Rust block on the first page a
 * self-serve reader opens, which is exactly the ambiguity the label exists to
 * remove.
 */
function langOf(children: ReactNode): string | undefined {
  for (const child of Children.toArray(children)) {
    if (!isValidElement(child)) continue;
    const props = child.props as {
      "data-language"?: string;
      children?: ReactNode;
    };
    if (typeof props["data-language"] === "string") {
      return props["data-language"];
    }
    const nested = langOf(props.children);
    if (nested) return nested;
  }
  return undefined;
}

/** A diagram: captioned, scrollable, and not pretending to be code.
 *
 * No copy button — copying box-drawing characters is not a thing anyone wants —
 * and no language chrome, because "TEXT" tells a reader nothing. The scroll hint
 * is shown unconditionally rather than measured: these are wider than a phone
 * column by construction (a 53-character line needs ~400px at this size against
 * ~311px available at 375px), and a hint that appears only sometimes is worse
 * than one that is always true. */
function Diagram({
  caption,
  children,
}: {
  caption: ReactNode;
  children: ReactNode;
}) {
  return (
    <figure className="my-6 border border-line bg-bg-2/20">
      <figcaption className="flex items-baseline justify-between gap-3 border-b border-line px-3 py-1.5">
        <span className="font-mono text-[10px] tracking-[0.14em] uppercase text-cyan">
          <span className="text-accent">◇</span> {caption}
        </span>
        <span
          aria-hidden
          className="font-mono text-[9px] tracking-[0.1em] uppercase text-ink-faint sm:hidden"
        >
          scroll →
        </span>
      </figcaption>
      {children}
    </figure>
  );
}

/** The `div` renderer, with code groups bound to the page's language.
 *
 * A run of adjacent fences in different SDK languages arrives as
 *   <div data-code-group> <figure>…</figure> <figure>…</figure> </div>
 * (see `rehypeCodeGroups`). Each child is still an unrendered `figure` element
 * at this point, so its `<pre>` can be lifted out and handed to the group, which
 * supplies one chrome bar for all of them instead of one each.
 *
 * `pageLanguage` is the language the URL itself names — a rendition's lens, or
 * `c` on a boundary projection — and undefined on every other page. It is known
 * here, on the server, which is the point: see `CodeGroup` for the flash it
 * prevents.
 */
function codeGroupDiv(pageLanguage: Language | undefined) {
  return function Div({ children, ...rest }: { children?: ReactNode }) {
    if (!(CODE_GROUP_PROP in rest)) return <div {...rest}>{children}</div>;
    const panels: CodeGroupPanel[] = [];
    for (const child of Children.toArray(children)) {
      if (!isValidElement(child)) continue;
      const body = (child.props as { children?: ReactNode }).children;
      const lang = fenceLanguage(langOf(body));
      if (lang === null) continue;
      panels.push({
        lang,
        text: extractText(body).replace(/\n$/, ""),
        node: body,
      });
    }
    // Tab order is the dock's order, whatever order the author wrote the
    // fences in — so a tab never changes position between two groups.
    panels.sort(
      (a, b) => LANGUAGES.indexOf(a.lang) - LANGUAGES.indexOf(b.lang),
    );
    return <CodeGroup panels={panels} pageLanguage={pageLanguage} />;
  };
}

// One renderer per language, built once: a component created per render is a
// new type every time, which React treats as a different element.
const CODE_GROUP_DIV = Object.fromEntries(
  LANGUAGES.map((l) => [l, codeGroupDiv(l)]),
) as Record<Language, ReturnType<typeof codeGroupDiv>>;

const mdxComponents = {
  // Heading hierarchy
  // - H1: site's signature display font (Major Mono Display) at a small
  //       refined size — character without overwhelming. Ties docs to the
  //       homepage's visual identity.
  // - H2: mono uppercase tracked + accent left bar — terminal "section
  //       marker" chrome. The single use of the bar in the content.
  // - H3: smaller mono medium, lowercase tag-style — clearly subordinate
  //       to H2 by size, no chrome.
  // - H4: tiny accent uppercase — tag/label.
  h1: (props: { children?: ReactNode }) => (
    <h1
      className={`font-display lowercase text-ink mt-1 mb-10 leading-[1.15] tracking-[0.01em] ${headingClasses.base}`}
      style={{ fontSize: "clamp(24px, 2.8vw, 30px)" }}
      {...props}
    />
  ),
  h2: (props: { children?: ReactNode }) => (
    <h2
      className={`font-mono text-ink mt-16 mb-5 leading-tight tracking-[0.04em] uppercase text-[16px] font-semibold border-l-2 border-accent pl-3 scroll-mt-28 ${headingClasses.base}`}
      {...props}
    />
  ),
  h3: (props: { children?: ReactNode }) => (
    <h3
      className={`font-mono text-ink mt-10 mb-3 leading-snug tracking-[0.02em] text-[13px] uppercase font-semibold scroll-mt-28 ${headingClasses.base}`}
      {...props}
    />
  ),
  h4: (props: { children?: ReactNode }) => (
    <h4
      className={`font-mono text-accent-dim mt-8 mb-2 text-[11px] uppercase tracking-[0.14em] font-semibold scroll-mt-28 ${headingClasses.base}`}
      {...props}
    />
  ),
  // Body prose: JetBrains Mono LIGHT (300). The lighter weight breathes
  // and reads almost like a sans at this size + leading combo, while
  // keeping the Net mono identity 100%.
  p: (props: { children?: ReactNode }) => (
    <p
      className="font-mono font-light text-[14px] text-ink leading-[1.9] mb-5"
      {...props}
    />
  ),
  ul: (props: { children?: ReactNode }) => (
    <ul
      className="font-mono font-light list-disc list-outside pl-6 mb-6 text-[14px] text-ink leading-[1.9] marker:text-accent space-y-3 [&_ul]:mt-3 [&_ol]:mt-3 [&_ul]:mb-1 [&_ol]:mb-1"
      {...props}
    />
  ),
  ol: (props: { children?: ReactNode }) => (
    <ol
      className="font-mono font-light list-decimal list-outside pl-6 mb-6 text-[14px] text-ink leading-[1.9] marker:text-accent space-y-3 [&_ul]:mt-3 [&_ol]:mt-3 [&_ul]:mb-1 [&_ol]:mb-1"
      {...props}
    />
  ),
  li: (props: { children?: ReactNode }) => (
    <li className="[&>p]:mb-3 [&>p:last-child]:mb-0" {...props} />
  ),
  blockquote: (props: { children?: ReactNode }) => (
    <blockquote
      className="font-mono font-light border-l-2 border-accent bg-accent/[0.04] pl-5 pr-5 py-4 my-6 text-[13.5px] text-ink leading-[1.8] [&>p:last-child]:mb-0"
      {...props}
    />
  ),
  hr: () => <hr className="border-line my-12" />,

  // Inline code only — block code comes through `figure` → `CodeBlock`.
  // Detect block via either `data-language` (rehype-pretty-code) OR
  // `language-foo` className (vanilla fenced markdown). Anything else =
  // inline `\`backtick\`` code and gets the boxed accent treatment.
  code: (props: {
    children?: ReactNode;
    className?: string;
    "data-language"?: string;
  }) => {
    const isBlock =
      typeof props["data-language"] === "string" ||
      (typeof props.className === "string" &&
        /\blanguage-/.test(props.className));
    if (isBlock) {
      return <code {...props} />;
    }
    return (
      <code
        className="font-mono text-[12.5px] text-accent bg-bg-2 px-[5px] py-[1px] border border-line break-words"
        {...props}
      />
    );
  },

  // rehype-pretty-code wraps fenced code in:
  //   <figure data-rehype-pretty-code-figure data-language="…"> <pre> <code> … </code> </pre> </figure>
  // We hijack the figure to render our CodeBlock chrome.
  figure: ({
    children,
    ...rest
  }: {
    children?: ReactNode;
    "data-rehype-pretty-code-figure"?: string | undefined;
    "data-language"?: string;
  }) => {
    if ("data-rehype-pretty-code-figure" in rest) {
      // The figure carries no `data-language` — see `langOf`. Fall back to the
      // figure's own prop anyway, so this keeps working if a future
      // rehype-pretty-code starts setting it there too.
      const lang =
        langOf(children) ??
        (rest as { "data-language"?: string })["data-language"];
      // A titled `text` block is a DIAGRAM, not code. rehype-pretty-code turns
      // ```text title="…" into a figcaption beside the pre, and that title is the
      // only signal available — the corpus writes diagrams as bare fences, which
      // are indistinguishable from plain output blocks.
      //
      // Why a fence info string and not an MDX component: docs content is read
      // raw by agents and three reference pages have been ported verbatim into
      // the skill corpus. JSX in content would make it stop being portable
      // markdown. A title on a fence stays valid markdown everywhere.
      const { caption, rest: body } = splitCaption(children);
      if (caption !== null && (lang === "text" || lang === undefined)) {
        return <Diagram caption={caption}>{body}</Diagram>;
      }
      return <CodeBlock lang={lang}>{children}</CodeBlock>;
    }
    return <figure {...rest}>{children}</figure>;
  },

  // Code groups: see `codeGroupDiv`. This entry serves pages whose URL names no
  // language; `DocsContent` swaps in one bound to the page's lens otherwise.
  div: codeGroupDiv(undefined),

  // Pre inside a rehype-pretty-code figure has `data-language` set — CodeBlock
  // already provides the container chrome, so render the pre minimally (just
  // padding). Pre WITHOUT data-language is a standalone block (raw HTML
  // `<pre>`, no fence) — apply full container styling.
  //
  // Both variants scroll horizontally rather than wrapping. They used to use
  // `whitespace-pre-wrap break-words`, on the reasoning that wrapping beats
  // horizontal scroll — which is true for prose and wrong for anything where
  // column position carries meaning.
  //
  // The measurable failure is the ASCII diagrams. Six concept pages draw box
  // diagrams in bare fences: at 12.5px mono a 53-character line needs ~400px,
  // and the content column at a 375px viewport gives ~311px after padding — so
  // about 41 characters fit and every diagram wrapped mid-box, which reads as
  // corruption rather than as a wide figure. Code had a quieter version of the
  // same problem: a wrapped continuation line looks like a second statement.
  //
  // Scroll containers are per-block, so a wide diagram does not widen the page.
  pre: (props: {
    children?: ReactNode;
    "data-language"?: string;
    "data-theme"?: string;
    className?: string;
  }) => {
    const inFigure = typeof props["data-language"] === "string";
    // THREE VALUES HERE DECIDE HOW WIDE A CODE LINE MAY BE, and a checker
    // depends on them: `text-[12.5px]` and `font-mono` give 7.5px per character,
    // and `px-4` against the 740px reading column leaves a 706px box — so 94
    // characters fit and `.github/scripts/check-doc-code-width.py` enforces 90.
    //
    // Change the type scale or the column and that limit goes stale silently:
    // the checker keeps passing while lines start running off the edge again, or
    // starts failing lines that now fit. Re-measure and update MAX_WIDTH there.
    //
    // The arithmetic above is for CODE fences. `text` fences (`.diagram`) use
    // the diagram face, whose advance is narrower than JetBrains Mono's 0.6em —
    // so a diagram can only ever be narrower than this limit predicts.
    if (inFigure) {
      // A `text` fence is a DIAGRAM (box-drawing art), not code: it gets
      // `.diagram`, which switches the face and the leading. JetBrains Mono
      // reaches the page through next/font's Google loader, which ships the
      // `latin` subset — no face in that set carries U+2500–257F, so the rules
      // and arrows were being drawn by the browser's last resort, off the mono
      // grid and not meeting between lines. See `.diagram` in globals.css.
      const isDiagram = props["data-language"] === "text";
      return (
        <pre
          {...props}
          className={
            "px-4 py-3 m-0 text-[12.5px] leading-[1.6] font-mono whitespace-pre overflow-x-auto" +
            (isDiagram ? " diagram" : "")
          }
        />
      );
    }
    return (
      <pre
        className="my-6 border border-line bg-bg-2 px-4 py-3 text-[12.5px] leading-[1.6] font-mono whitespace-pre overflow-x-auto"
        {...props}
      />
    );
  },

  a: makeAnchor(),

  table: (props: { children?: ReactNode }) => (
    <div className="overflow-x-auto my-6 border border-line bg-bg-2/30">
      <table
        className="w-full text-[12.5px] text-ink-dim border-collapse"
        {...props}
      />
    </div>
  ),
  thead: (props: { children?: ReactNode }) => (
    <thead className="bg-bg-2/70 border-b-2 border-accent/40" {...props} />
  ),
  tbody: (props: { children?: ReactNode }) => (
    <tbody
      className="[&>tr]:transition-colors [&>tr:nth-child(even)]:bg-bg-2/30 [&>tr:hover]:bg-accent/[0.07] [&>tr:nth-child(even):hover]:bg-accent/[0.07]"
      {...props}
    />
  ),
  tr: (props: { children?: ReactNode }) => (
    <tr className="border-b border-line/50 last:border-b-0" {...props} />
  ),
  th: (props: { children?: ReactNode }) => (
    <th
      className="font-mono text-[11px] tracking-[0.16em] uppercase text-accent text-left px-4 py-3 font-semibold"
      {...props}
    />
  ),
  td: (props: { children?: ReactNode }) => (
    <td
      className="px-4 py-2.5 align-top first:text-ink first:relative first:pl-5 first:before:content-['▸'] first:before:absolute first:before:left-1.5 first:before:text-accent/60 first:before:text-[10px] first:before:top-[11px]"
      {...props}
    />
  ),
  // Strong: accent + heavy weight. Mono at small sizes doesn't show weight
  // jumps cleanly (light → semibold barely reads as bold), so we lean on
  // both axes — full weight bold AND the accent green so emphasis lights
  // up against the dim-light body text.
  strong: (props: { children?: ReactNode }) => (
    <strong className="text-accent font-bold" {...props} />
  ),
  em: (props: { children?: ReactNode }) => (
    <em className="text-cyan not-italic" {...props} />
  ),

  // Custom components, usable in .mdx files without any import:
  //   <Note>…</Note>  <Tip>…</Tip>  <Warn>…</Warn>
  //   <Demo title="…">…React children…</Demo>
  //   <Kbd>Ctrl</Kbd>
  Note: ({ children }: { children?: ReactNode }) => (
    <Callout variant="note" label="note">
      {children}
    </Callout>
  ),
  Tip: ({ children }: { children?: ReactNode }) => (
    <Callout variant="tip" label="tip">
      {children}
    </Callout>
  ),
  Warn: ({ children }: { children?: ReactNode }) => (
    <Callout variant="warn" label="warning">
      {children}
    </Callout>
  ),
  Demo: ({ title, children }: { title?: string; children?: ReactNode }) => (
    <div className="my-6 border border-line bg-bg-2 overflow-hidden">
      {title ? (
        <div className="border-b border-line px-4 py-2 text-[10px] tracking-[0.14em] text-ink-dim uppercase flex items-center gap-2">
          <span className="text-accent">▸</span> {title}
        </div>
      ) : null}
      <div className="p-5">{children}</div>
    </div>
  ),
  Kbd: ({ children }: { children?: ReactNode }) => (
    <kbd className="font-mono text-[11px] text-ink bg-bg-2 border border-line px-1.5 py-[2px] mx-[1px]">
      {children}
    </kbd>
  ),
};

export function DocsContent({
  source,
  format = "md",
  baseDir,
  path,
  language,
}: {
  source: string;
  format?: "md" | "mdx";
  /** Directory the source file lives in, as slug segments — used to resolve
   *  any relative link the author left behind. */
  baseDir?: readonly string[];
  /** Route this content is rendered at (`/docs/…`). Keywords pointing at this
   *  page are left unlinked, so a page never links to itself. */
  path?: string;
  /** The language this URL *is*, on a rendition or boundary page. Code groups
   *  show it from the server render on, instead of the stored preference. */
  language?: Language;
}) {
  const components = {
    ...mdxComponents,
    ...(baseDir?.length ? { a: makeAnchor(baseDir) } : {}),
    ...(language ? { div: CODE_GROUP_DIV[language] } : {}),
  };
  return (
    <article className="docs-content">
      <MDXRemote
        source={source}
        options={{
          mdxOptions: {
            format,
            remarkPlugins: [
              remarkGfm,
              [
                remarkKeywordLinks,
                {
                  index: getDocIndex(),
                  keywords: KEYWORD_LINKS,
                  currentPath: path,
                },
              ],
            ],
            rehypePlugins: [
              rehypeSlug,
              [rehypePrettyCode, prettyCodeOptions],
              // After pretty-code: it groups the figures that plugin emits.
              rehypeCodeGroups,
              [
                rehypeAutolinkHeadings,
                {
                  behavior: "append",
                  properties: {
                    className: ["anchor"],
                    ariaHidden: "true",
                    tabIndex: -1,
                  },
                },
              ],
            ],
          },
        }}
        components={components}
      />
    </article>
  );
}
