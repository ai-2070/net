//! Which rows of a materialized view changed lately.
//!
//! Every fold event wakes every watcher, and most touch no row that a given
//! watcher shows or would show. The view keeps the ids of its last changes so
//! that a watcher can tell without running its query over the whole store.

use std::collections::{HashSet, VecDeque};

/// How many changes are remembered. A watcher further behind runs its query.
const REMEMBERED: usize = 256;

/// The ids of the last [`REMEMBERED`] changes to a view. Part of the view, so
/// that its lock covers both, and never serialized with it.
#[derive(Debug, Default, Clone)]
pub(super) struct ChangeLog {
    /// Changes so far.
    count: u64,
    /// The last of them, newest at the back.
    ids: VecDeque<u64>,
}

impl ChangeLog {
    /// The row `id` was added, altered or removed.
    pub(super) fn note(&mut self, id: u64) {
        if self.ids.len() == REMEMBERED {
            self.ids.pop_front();
        }
        self.ids.push_back(id);
        self.count += 1;
    }

    /// Any row may have changed.
    pub(super) fn note_all(&mut self) {
        self.ids.clear();
        self.count += 1;
    }

    /// Changes so far, for [`Self::affects`].
    pub(super) fn count(&self) -> u64 {
        self.count
    }

    /// Whether the changes after the first `seen` can alter a query's result:
    /// one of the rows matches it now, or is among those it returned
    /// (`shown`). A row that is neither was not in the result and is not now,
    /// whatever the query's order and limit.
    pub(super) fn affects(
        &self,
        seen: u64,
        matches: impl Fn(u64) -> bool,
        mut shown: impl Iterator<Item = u64>,
    ) -> bool {
        let missed = self.count.checked_sub(seen);
        let Some(missed) = missed.and_then(|n| usize::try_from(n).ok()) else {
            return true; // another view than the one `seen` is from
        };
        if missed > self.ids.len() {
            return true;
        }
        let mut others = HashSet::new();
        for &id in self.ids.iter().rev().take(missed) {
            if matches(id) {
                return true;
            }
            others.insert(id);
        }
        !others.is_empty() && shown.any(|id| others.contains(&id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_row_that_matches_or_was_shown_affects_a_query() {
        let mut log = ChangeLog::default();
        let affects = |log: &ChangeLog, seen| log.affects(seen, |id| id == 1, [2, 3].into_iter());
        assert!(!affects(&log, 0), "nothing changed");
        log.note(9);
        assert!(!affects(&log, 0));
        log.note(1);
        assert!(affects(&log, 1), "it matches now");
        log.note(3);
        assert!(affects(&log, 2), "it was shown");
        log.note(9);
        assert!(!affects(&log, 3), "what was seen does not count again");

        for _ in 0..REMEMBERED {
            log.note(9);
        }
        assert!(!affects(&log, 4));
        assert!(affects(&log, 3), "too far behind to tell");
        let seen = log.count();
        log.note_all();
        assert!(affects(&log, seen));
        assert!(affects(&ChangeLog::default(), seen), "another view");
    }
}
