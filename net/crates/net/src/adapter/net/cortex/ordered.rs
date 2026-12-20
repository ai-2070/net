//! Order and limit shared by the cortex query builders (memories, tasks).

/// The first `limit` of `matches` (all of them for `None`) by ascending
/// `key`, or descending for `descending`. Matches with equal keys keep the
/// order they came in, as a stable sort would leave them.
///
/// Works on references, so a query copies only what it returns: ten of
/// 10,000 matches used to cost 10,000 clones and a full sort of them.
pub(super) fn first_by_key<'a, T: 'a>(
    matches: impl Iterator<Item = &'a T>,
    key: impl Fn(&T) -> u64,
    descending: bool,
    limit: Option<usize>,
) -> impl Iterator<Item = &'a T> {
    let mut ranked: Vec<(u64, usize, &'a T)> = matches
        .enumerate()
        .map(|(at, item)| {
            let key = key(item);
            (if descending { !key } else { key }, at, item)
        })
        .collect();
    let rank = |entry: &(u64, usize, &'a T)| (entry.0, entry.1);
    if let Some(limit) = limit.filter(|limit| *limit < ranked.len()) {
        ranked.select_nth_unstable_by_key(limit, rank);
        ranked.truncate(limit);
    }
    ranked.sort_unstable_by_key(rank);
    ranked.into_iter().map(|(_, _, item)| item)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agrees_with_a_stable_sort_and_truncate() {
        // Few distinct keys, so most are ties, and both ends of the range.
        let items: Vec<(u64, usize)> = (0..200usize)
            .map(|i| ([7, 0, u64::MAX, 3, 3][(i * i + i / 3) % 5], i))
            .collect();
        for descending in [false, true] {
            let mut sorted = items.clone();
            if descending {
                sorted.sort_by_key(|item| std::cmp::Reverse(item.0));
            } else {
                sorted.sort_by_key(|item| item.0);
            }
            for limit in [
                None,
                Some(0),
                Some(1),
                Some(10),
                Some(199),
                Some(200),
                Some(999),
            ] {
                let got: Vec<_> = first_by_key(items.iter(), |item| item.0, descending, limit)
                    .copied()
                    .collect();
                let want = &sorted[..limit.unwrap_or(usize::MAX).min(sorted.len())];
                assert_eq!(got, want, "descending {descending}, limit {limit:?}");
            }
        }
        let none: [(u64, usize); 0] = [];
        assert_eq!(
            first_by_key(none.iter(), |i| i.0, false, Some(3)).count(),
            0
        );
    }
}
