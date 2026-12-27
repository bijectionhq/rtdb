//! Rebuild a local writer from the decisions that the host owes on retry.
//! The journal indexes the host's immutable request/reply pairs. It stores no
//! second copy of their evidence. This is a consistency check inside an
//! authenticated image, never an authority to open one.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{Standing, State, Writer};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_w41_step;
use recovery_step::{self as step, Restored};

type Key = [u8; 32];

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Journal {
    order: Vec<Key>,
    commitment: [u8; 32],
}

fn extend(previous: [u8; 32], key: Key, evidence: &[u8]) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb/local-writer-decision/v1\0")
        .chain_update(previous).chain_update(key).chain_update(evidence).finalize().into()
}

impl Journal {
    /// Called once per newly admitted retry key, including a new key lifting
    /// the same fence. The enclosing family turn publishes both values.
    pub fn record(&mut self, key: Key, evidence: &[u8]) {
        self.commitment = extend(self.commitment, key, evidence);
        self.order.push(key);
    }

    /// The map must contain exactly the indexed receipts. A missing, extra,
    /// duplicated, reordered or rebound decision invalidates the image.
    pub fn ordered<T>(&self, mut records: BTreeMap<Key, T>, evidence: impl Fn(&T) -> Option<Vec<u8>>) -> Option<Vec<T>> {
        if !step::is_complete(records.len(), self.order.len()) { return None; }
        let mut commitment = [0; 32];
        let mut ordered = Vec::with_capacity(records.len());
        for key in &self.order {
            let record = records.remove(key)?;
            commitment = extend(commitment, *key, &evidence(&record)?);
            ordered.push(record);
        }
        step::is_committed(&commitment, &self.commitment).then_some(ordered)
    }
}

fn restoration(
    bound: bool, fence: u64, cap: u64, source: u64, rewind: Option<(u64, bool)>,
) -> Restored {
    recovery_w41_step::if_admitted(
        step::may_restore(bound, fence, cap, source), step::restored(cap, source, rewind), Restored::Refused,
    )
}

/// Check a retained decision before rebuilding the writer register. The
/// authenticated receipt supplies the writer epoch and, for a rewind, the
/// marker position and successor epoch in the same writer lineage. Only
/// the original reading can name the fence. A linked erase may have moved
/// the source since suspension, so the marker follows the displaced source.
pub fn retained_restore(
    fence: u64, cap: u64, same_cut: bool, source: u64, writer_epoch: u64, rewind: Option<(u64, u64)>,
) -> bool {
    let order = rewind.map(|(at, next)| (at, super::step::next_epoch(writer_epoch) == Ok(next)));
    !matches!(restoration(recovery_w41_step::names_fence(cap, fence, same_cut), fence, cap, source, order), Restored::Refused)
}

/// One member's reconstruction. Only the last accepted transition can
/// describe the standing register. Earlier receipts still bind their keys.
pub struct Recovery<W, S, R> {
    register: Standing<W, S, R>,
    through: u64,
    lifted: Option<(W, S)>,
}

impl<W: Writer, S: Clone + Eq, R: Eq> Recovery<W, S, R> {
    pub fn begin(first: W) -> Self {
        Self { register: Standing::serving(first), through: 0, lifted: None }
    }

    pub fn held(&self) -> Option<&S> { self.register.held() }

    /// Whether an order names the writer and the fence that stand.
    fn is_bound(&self, writer: W, fence: &S) -> bool {
        self.register.writer == writer && self.register.held() == Some(fence)
    }

    fn succeeds(&self, next: W) -> bool { self.register.successor() == Ok(next) }

    fn has_lifted(&self, writer: W, fence: &S) -> bool {
        self.lifted.as_ref().is_some_and(|(w, s)| *w == writer && s == fence)
    }

    pub fn suspend(&mut self, writer: W, at: u64, fence: S) -> bool {
        if !step::has_reached(self.through, at) || self.register.suspend(writer, fence).is_err() { return false; }
        self.through = at;
        self.lifted = None;
        true
    }

    /// An alias can repeat the most recent Resume with its own order key.
    /// It cannot replace that receipt or advance the writer again.
    pub fn resume(
        &mut self, writer: W, fence: &S, next: W, at: u64, receipt: R,
        same_lift: impl FnOnce(&R, &R) -> bool,
    ) -> bool {
        if let State::Resumed(original) = &self.register.state {
            return step::repeats_lift(self.through, at, self.register.writer == next, self.has_lifted(writer, fence))
                && same_lift(original, &receipt);
        }
        if !step::lifts_fence(self.is_bound(writer, fence), self.through, at, self.succeeds(next)) { return false; }
        self.lifted = Some((writer, fence.clone()));
        self.register = Standing { writer: next, state: State::Resumed(receipt) };
        self.through = at;
        true
    }

    /// The unchanged order leaves its writer suspended. A rewind installs
    /// the immediate successor and retires the old suspension and lift.
    /// The journal binds the pre-restore head. Only inherited erases can
    /// advance it under the fence. A rewind appends exactly one marker.
    pub fn restore(&mut self, writer: W, fence: &S, cap: u64, source: u64, rewind: Option<(W, u64)>) -> bool {
        let outcome = restoration(self.is_bound(writer, fence), self.through, cap, source,
            rewind.map(|(next, marker)| (marker, self.succeeds(next))));
        match (outcome, rewind) {
            (Restored::Unchanged, _) => true,
            (Restored::Rewound(marker), Some((next, _))) => {
                self.register = Standing::serving(next);
                self.through = marker;
                true
            }
            (Restored::Refused, _) | (Restored::Rewound(_), None) => false,
        }
    }

    pub fn matches(&self, claimed: &Standing<W, S, R>, head: u64) -> bool {
        step::has_reached(self.through, head) && &self.register == claimed
    }

    pub fn ended(&self, last: W, end: u64) -> bool {
        step::has_reached(self.through, end) && self.register.writer == last
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::suspension::tests::Epoch;

    #[test]
    fn only_the_complete_original_image_replays() {
        let mut history = Journal::default();
        history.record([3; 32], b"first");
        history.record([1; 32], b"second");
        let records = || BTreeMap::from([([1; 32], "second"), ([3; 32], "first")]);
        let encode = |s: &&str| Some(s.as_bytes().to_vec());
        assert_eq!(history.ordered(records(), encode), Some(vec!["first", "second"]));
        let mut missing = records();
        missing.remove(&[3; 32]);
        assert!(history.ordered(missing, encode).is_none());
        let mut swapped = records();
        swapped.insert([3; 32], "another fence");
        assert!(history.ordered(swapped, encode).is_none());
        history.order.reverse();
        assert!(history.ordered(records(), encode).is_none());
    }

    #[test]
    fn retained_orders_bind_the_exact_source_and_suspension_reading() {
        assert!(retained_restore(10, 10, true, 10, 3, None));
        assert!(retained_restore(10, 10, true, 11, 3, Some((12, 4))));
        assert!(!retained_restore(10, 10, true, 11, 3, Some((12, 5))));
        assert!(!retained_restore(10, 10, true, 11, u64::MAX, Some((12, 0))));
        assert!(!retained_restore(10, 10, false, 11, 3, Some((12, 4))));
        assert!(!retained_restore(10, 10, true, 10, 3, Some((11, 4))));
        assert!(!retained_restore(10, 10, true, 11, 3, None));
        assert!(!retained_restore(10, 9, false, 11, 3, Some((11, 4))));
        assert!(!retained_restore(10, 9, false, 11, 3, Some((13, 4))));
        assert!(!retained_restore(10, 11, false, 12, 3, Some((13, 4))));
        assert!(!retained_restore(10, 8, false, u64::MAX, 3, Some((0, 4))));
        assert!(retained_restore(u64::MAX, u64::MAX, true, u64::MAX, u64::MAX, None));
    }

    #[test]
    fn a_rewind_follows_the_displaced_head_even_when_the_fence_is_older() {
        let mut turn = Recovery::<Epoch, u8, u8>::begin(Epoch(1));
        assert!(turn.suspend(Epoch(1), 10, 15));
        let rewind = Some((Epoch(2), 12));
        assert!(!turn.restore(Epoch(1), &15, 10, 11, None));
        assert!(!turn.restore(Epoch(1), &15, 8, 9, Some((Epoch(2), 10))));
        assert!(!turn.restore(Epoch(1), &15, 8, u64::MAX, Some((Epoch(2), 0))));
        assert!(!turn.restore(Epoch(1), &15, 8, 10, rewind));
        assert!(!turn.restore(Epoch(1), &15, 8, 12, rewind));
        assert!(!turn.restore(Epoch(1), &15, 10, 10, Some((Epoch(2), 11))));
        assert!(!turn.restore(Epoch(1), &15, 11, 12, Some((Epoch(2), 13))));
        assert!(turn.restore(Epoch(1), &15, 8, 11, rewind));
        assert!(turn.matches(&Standing::serving(Epoch(2)), 12));
    }

    #[test]
    fn recovery_preserves_the_original_lift_and_requires_the_live_fence() {
        let mut turn = Recovery::begin(Epoch(1));
        assert!(turn.suspend(Epoch(1), 5, 15));
        assert!(!turn.restore(Epoch(1), &16, 5, 5, None));
        assert!(turn.restore(Epoch(1), &15, 5, 5, None));
        assert!(!turn.resume(Epoch(1), &15, Epoch(3), 5, 10, |_, _| false));
        assert!(turn.resume(Epoch(1), &15, Epoch(2), 5, 10, |_, _| false));
        assert!(!turn.resume(Epoch(1), &17, Epoch(2), 5, 11, |_, _| true));
        assert!(turn.resume(Epoch(1), &15, Epoch(2), 5, 11, |a, b| (*a, *b) == (10, 11)));
        let lifted = Standing { writer: Epoch(2), state: State::Resumed(10) };
        assert!(turn.matches(&lifted, 5));
        assert!(!turn.matches(&Standing::serving(Epoch(2)), 5));
        assert!(!turn.suspend(Epoch(2), 4, 17));
        assert!(turn.suspend(Epoch(2), 5, 17));
        assert!(!turn.resume(Epoch(1), &15, Epoch(2), 5, 12, |_, _| true));
        assert!(turn.restore(Epoch(2), &17, 4, 5, Some((Epoch(3), 6))));
        assert!(turn.matches(&Standing::serving(Epoch(3)), 6));
        assert!(!turn.ended(Epoch(3), 5));
    }
}
