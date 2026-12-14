//! Case-insensitive substring needle shared by the cortex query
//! builders (memories, tasks). Per perf #81 — the legacy per-item
//! matcher called `field.to_lowercase()` once per item per filter
//! check, allocating a fresh `String` and Unicode-case-folding every
//! byte of the haystack on every match attempt.
//!
//! The fast path here is "needle and haystack are both pure ASCII":
//! ASCII `str::to_lowercase` is `eq_ignore_ascii_case` byte-for-byte
//! (no Turkic dotless-I edge cases), so a byte-windowed
//! `eq_ignore_ascii_case` scan produces the same verdict as the legacy
//! `haystack.to_lowercase().contains(needle)`, without allocating and
//! without Unicode folding. The haystack must be ASCII too (TVIEW-01):
//! a non-ASCII character can lowercase to an ASCII one (the Kelvin sign
//! K to `k`), which no byte comparison sees. The needle's ASCII-ness is
//! precomputed once at filter construction; the haystack's is a cheap
//! scan per match.
//!
//! Non-ASCII needles still flow through the legacy
//! `to_lowercase().contains(...)` path because the Unicode
//! case-folding tables are the only correct way to handle non-ASCII
//! inputs — but those queries are rare in practice (filter strings
//! are typically `"GROCERY"`, `"tag"`, an email fragment, etc.).

#[derive(Debug, Clone)]
pub(super) struct AsciiInsensitiveNeedle {
    lowercased: String,
    is_ascii: bool,
}

impl AsciiInsensitiveNeedle {
    pub(super) fn new(needle: impl Into<String>) -> Self {
        let lowercased = needle.into().to_lowercase();
        let is_ascii = lowercased.is_ascii();
        Self {
            lowercased,
            is_ascii,
        }
    }

    /// True if `haystack` contains the needle case-insensitively.
    /// Fast-paths the case where both the needle and the haystack are
    /// ASCII, via `eq_ignore_ascii_case` over haystack byte windows (zero
    /// allocation, no Unicode folding); every other input, a non-ASCII
    /// needle or haystack, takes the legacy `to_lowercase().contains(...)`
    /// shape.
    pub(super) fn matches(&self, haystack: &str) -> bool {
        // Both sides must be ASCII for the byte scan (TVIEW-01): a
        // non-ASCII haystack character can lowercase to an ASCII one (the
        // Kelvin sign K to `k`, `İ` to `i` plus a combining dot), which no
        // byte comparison sees.
        if self.is_ascii && haystack.is_ascii() {
            let h = haystack.as_bytes();
            let n = self.lowercased.as_bytes();
            if n.is_empty() {
                return true;
            }
            if h.len() < n.len() {
                return false;
            }
            h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
        } else {
            haystack.to_lowercase().contains(&self.lowercased)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `matches` must produce the SAME verdict as the legacy
    /// `haystack.to_lowercase().contains(&needle.to_lowercase())`
    /// shape across both the ASCII fast path and the Unicode
    /// fallback. Behavior drift here is observable as "search box
    /// stopped finding rows it used to."
    #[test]
    fn matches_legacy_to_lowercase_contains() {
        let cases: &[(&str, &str)] = &[
            ("GROCERY", "Grocery shopping list"),
            ("grocery", "Grocery shopping list"),
            ("Grocery", "grocery shopping list"),
            ("xyz", "Grocery shopping list"),
            ("", "anything"),
            ("longer than haystack", "short"),
            ("a", ""),
            ("hello", "héllo world"),
            ("world", "héllo world"),
            ("CAFÉ", "let's grab café tonight"),
            ("café", "let's grab CAFÉ tonight"),
            ("naïve", "a NAÏVE approach"),
            ("Ω", "math symbols: Ω ω"),
            ("DEPLOY", "Deploy to production"),
            // TVIEW-01: non-ASCII haystack characters that lowercase to
            // ASCII, against ASCII needles (and a needle that lowercases to
            // ASCII itself).
            ("k", "\u{212A}elvin"),
            ("\u{212A}", "\u{212A}elvin"),
            ("i", "\u{130}stanbul"),
        ];
        for (needle, haystack) in cases {
            let reference = haystack.to_lowercase().contains(&needle.to_lowercase());
            let actual = AsciiInsensitiveNeedle::new(*needle).matches(haystack);
            assert_eq!(
                actual, reference,
                "AsciiInsensitiveNeedle({needle:?}).matches({haystack:?}) diverged from legacy",
            );
        }
    }
}
