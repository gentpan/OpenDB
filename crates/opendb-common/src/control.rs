use crate::{Error, Result};
use std::{
    cmp::Ordering,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering as AtomicOrdering},
    },
};

/// Sticky cooperative cancellation. Clones share state and may cross threads.
/// A new query needs a new token after cancellation; resetting is deliberately absent.
#[derive(Clone, Debug, Default)]
pub struct CancellationToken(Arc<AtomicBool>);
impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn cancel(&self) {
        self.0.store(true, AtomicOrdering::Relaxed);
    }
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.0.load(AtomicOrdering::Relaxed)
    }
    #[inline]
    pub fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }
}

/// In-place, unstable heap sort with cancellation between heap operations.
/// No scratch array or comparator mutation is needed when cancellation arrives.
/// A cancelled slice may be partially reordered and must not be returned as sorted.
pub fn sort_with_cancellation<T>(
    rows: &mut [T],
    mut compare: impl FnMut(&T, &T) -> Ordering,
    token: &CancellationToken,
) -> Result<()> {
    fn sift<T>(rows: &mut [T], mut parent: usize, compare: &mut impl FnMut(&T, &T) -> Ordering) {
        while let Some(left) = parent.checked_mul(2).and_then(|n| n.checked_add(1)) {
            if left >= rows.len() {
                break;
            }
            let right = left + 1;
            let child =
                if right < rows.len() && compare(&rows[left], &rows[right]) == Ordering::Less {
                    right
                } else {
                    left
                };
            if compare(&rows[parent], &rows[child]) != Ordering::Less {
                break;
            }
            rows.swap(parent, child);
            parent = child;
        }
    }
    token.check()?;
    for root in (0..rows.len() / 2).rev() {
        token.check()?;
        sift(rows, root, &mut compare);
    }
    for end in (1..rows.len()).rev() {
        token.check()?;
        rows.swap(0, end);
        sift(&mut rows[..end], 0, &mut compare);
    }
    token.check()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cancellable_sort_matches_standard_and_stops_mid_sort() {
        for count in [0, 1, 2, 3, 1024, 8193] {
            let mut rows: Vec<_> = (0..count).map(|i| (i * 97) % 131).collect();
            let mut expected = rows.clone();
            expected.sort_unstable();
            sort_with_cancellation(&mut rows, Ord::cmp, &CancellationToken::new()).unwrap();
            assert_eq!(rows, expected);
        }
        let token = CancellationToken::new();
        let mut comparisons = 0;
        let mut rows: Vec<_> = (0..10_000).rev().collect();
        let error = sort_with_cancellation(
            &mut rows,
            |a, b| {
                comparisons += 1;
                if comparisons == 100 {
                    token.cancel();
                }
                a.cmp(b)
            },
            &token,
        )
        .unwrap_err();
        assert!(matches!(error, Error::Cancelled));
        assert!(comparisons < 200);
    }
}
