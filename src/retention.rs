use crate::SeqNo;
use std::{
    ops::{Bound, RangeBounds},
    sync::{Arc, RwLock},
};

/// Per-tree visibility cuts that native value garbage collection must preserve.
/// The database owner must restore this state before maintenance starts.
#[derive(Default)]
pub struct Retention(RwLock<Arc<[(SeqNo, SeqNo)]>>);

impl Retention {
    /// Returns whether the protected cuts contain this entire inclusive interval.
    #[must_use]
    pub fn covers(&self, first: SeqNo, last: SeqNo) -> bool {
        let ranges = self.snapshot();
        let index = ranges.partition_point(|range| range.1 < first);
        first <= last
            && ranges
                .get(index)
                .is_some_and(|range| range.0 <= first && last <= range.1)
    }

    /// Replaces the protected cuts. The caller must admit only available history.
    ///
    /// # Panics
    /// Panics if the policy lock is poisoned.
    pub fn replace<R: RangeBounds<SeqNo>>(&self, ranges: impl IntoIterator<Item = R>) {
        let mut intervals = Vec::new();
        for range in ranges {
            let lo = match range.start_bound() {
                Bound::Included(cut) => *cut,
                Bound::Excluded(cut) => match cut.checked_add(1) {
                    Some(cut) => cut,
                    None => continue,
                },
                Bound::Unbounded => 0,
            };
            let hi = match range.end_bound() {
                Bound::Included(cut) => *cut,
                Bound::Excluded(cut) => match cut.checked_sub(1) {
                    Some(cut) => cut,
                    None => continue,
                },
                Bound::Unbounded => SeqNo::MAX,
            };
            if lo <= hi {
                intervals.push((lo, hi));
            }
        }
        intervals.sort_unstable();
        let mut merged: Vec<(SeqNo, SeqNo)> = Vec::with_capacity(intervals.len());
        for (lo, hi) in intervals {
            if let Some(last) = merged
                .last_mut()
                .filter(|last| lo <= last.1.saturating_add(1))
            {
                last.1 = last.1.max(hi);
            } else {
                merged.push((lo, hi));
            }
        }
        #[expect(clippy::expect_used, reason = "lock is expected to not be poisoned")]
        {
            *self.0.write().expect("retention lock is poisoned") = merged.into();
        }
    }

    pub(crate) fn snapshot(&self) -> Arc<[(SeqNo, SeqNo)]> {
        #[expect(clippy::expect_used, reason = "lock is expected to not be poisoned")]
        self.0.read().expect("retention lock is poisoned").clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_cut_bounds() {
        use Bound::{Excluded, Included, Unbounded};
        let retention = Retention::default();
        retention.replace([
            (Included(8), Included(12)),
            (Excluded(4), Excluded(9)),
            (Included(1), Included(2)),
            (Excluded(SeqNo::MAX), Unbounded),
            (Unbounded, Excluded(0)),
            (Included(30), Included(20)),
        ]);
        assert_eq!(retention.snapshot().as_ref(), &[(1, 2), (5, 12)]);
        assert!(retention.covers(5, 12));
        assert!(retention.covers(2, 2));
        assert!(!retention.covers(2, 5));
        assert!(!retention.covers(6, 5));
        retention.replace([..]);
        assert_eq!(retention.snapshot().as_ref(), &[(0, SeqNo::MAX)]);
        assert!(retention.covers(0, SeqNo::MAX));
    }
}
