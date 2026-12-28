//! One fenced served-log prefix. Rejected input consumes the private
//! accumulator. Only the exact cursor can release its ledger.

use super::{ServedLedger, ServedRecord, fault::Unfolded};
#[cfg(verus_keep_ghost)]
use crate::served::ledger::codec::decoded;
#[cfg(verus_keep_ghost)]
use crate::served::ledger::rows::{advance, append, at, fold, record_index, update};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

mod replay_step;

/// One-based position in the node's journal. A row can describe a claim from
/// any database, whose version is independent of this cursor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct LogCursor(pub(super) u64);

pub(super) enum Rejected {
    Gap,
    Malformed,
}

pub(super) struct Replay {
    next: LogCursor,
    base: LogCursor,
    ledger: ServedLedger,
}

#[cfg(verus_keep_ghost)]
verus! {
/// What the first `n` rows say.
pub(super) open spec fn events(page: Seq<(LogCursor, &[u8])>, n: int) -> Seq<ServedRecord> {
    Seq::new(n as nat, |i: int| decoded(page[i].1@)->Some_0)
}

impl Replay {
    pub(super) closed spec fn cursor(&self) -> u64 { self.next.0 }

    pub(super) closed spec fn limit(&self) -> u64 { self.base.0 }

    pub(super) closed spec fn current(&self) -> ServedLedger { self.ledger }

    /// Every value of this type satisfies it.
    #[verifier::type_invariant]
    pub(super) open spec fn invariant(&self) -> bool {
        1 <= self.cursor() <= self.limit() && self.current().invariant()
    }

    pub(super) open spec fn represents(&self, records: Seq<ServedRecord>) -> bool {
        &&& self.invariant()
        &&& self.cursor() == records.len() + 1
        &&& (self.current().rows(), self.current().feed()) == fold(records)
    }

    /// The first `n` rows are the next records of the log.
    pub(super) open spec fn continues(&self, page: Seq<(LogCursor, &[u8])>, n: int) -> bool {
        forall|i: int| 0 <= i < n ==> (#[trigger] page[i]).0.0 == self.cursor() + i && decoded(page[i].1@) is Some
    }

    pub(super) open spec fn advanced(&self, out: Replay, event: ServedRecord) -> bool {
        let rows = self.current().rows();
        let raised = advance(at(rows, record_index(event)), event).1;
        &&& out.invariant()
        &&& out.limit() == self.limit()
        &&& out.cursor() == self.cursor() + 1
        &&& out.current().rows() == update(rows, event)
        &&& out.current().feed() == append(self.current().feed(), raised)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Replay {
    /// Folds the next rows of the log. Rows of the next generation are left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Ok(r) => {
                let n = r.cursor() - self.cursor();
                &&& page@.len() > 0 && r.invariant() && r.limit() == self.limit()
                &&& 0 <= n <= page@.len() && (n == page@.len() || r.cursor() == r.limit())
                &&& self.continues(page@, n)
                &&& forall|records: Seq<ServedRecord>| #[trigger] self.represents(records)
                    ==> r.represents(records + events(page@, n))
            },
            Err(Unfolded::Empty) => page@.len() == 0,
            Err(Unfolded::Gap) => exists|i: int| 0 <= i < page@.len() && self.cursor() + i < self.limit()
                && self.continues(page@, i) && (#[trigger] page@[i]).0.0 != self.cursor() + i,
            Err(Unfolded::Malformed(at)) => exists|i: int| 0 <= i < page@.len() && self.cursor() + i < self.limit()
                && self.continues(page@, i) && (#[trigger] page@[i]).0 == at && at.0 == self.cursor() + i
                && decoded(page@[i].1@) is None,
        },
    ))]
    pub(super) fn fold_rows(self, page: &[(LogCursor, &[u8])]) -> Result<Self, Unfolded> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost start = self; }
        if page.is_empty() {
            return Err(Unfolded::Empty);
        }
        let mut prefix = self;
        let mut i = 0usize;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|records: Seq<ServedRecord>| #[trigger] start.represents(records)
                implies prefix.represents(records + events(page@, 0)) by {
                assert(records + events(page@, 0) =~= records);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                start == self, i <= page@.len(), start.invariant(), prefix.invariant(), prefix.limit() == start.limit(),
                prefix.cursor() == start.cursor() + i, start.continues(page@, i as int),
                forall|records: Seq<ServedRecord>| #[trigger] start.represents(records)
                    ==> prefix.represents(records + events(page@, i as int)),
            decreases page@.len() - i,
        ))]
        while i < page.len() && prefix.needed().is_some() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost prior = prefix; }
            let row = &page[i];
            prefix = match prefix.accept(row.0, row.1) {
                Ok(next) => next,
                Err(Rejected::Gap) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(0 <= i && i < page@.len());
                        assert(start.cursor() + i < start.limit());
                        assert(start.continues(page@, i as int));
                        assert(page@[i as int].0.0 != start.cursor() + i);
                        assert(exists|j: int| 0 <= j < page@.len() && start.cursor() + j < start.limit()
                            && start.continues(page@, j) && (#[trigger] page@[j]).0.0 != start.cursor() + j);
                    }
                    return Err(Unfolded::Gap);
                }
                Err(Rejected::Malformed) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(0 <= i && i < page@.len());
                        assert(start.cursor() + i < start.limit());
                        assert(start.continues(page@, i as int));
                        assert(page@[i as int].0 == row.0 && row.0.0 == start.cursor() + i);
                        assert(decoded(page@[i as int].1@) is None);
                        assert(exists|j: int| 0 <= j < page@.len() && start.cursor() + j < start.limit()
                            && start.continues(page@, j) && (#[trigger] page@[j]).0 == row.0 && row.0.0 == start.cursor() + j
                            && decoded(page@[j].1@) is None);
                    }
                    return Err(Unfolded::Malformed(row.0));
                }
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                let event = decoded(page@[i as int].1@)->Some_0;
                assert(prior.advanced(prefix, event));
                assert forall|records: Seq<ServedRecord>| #[trigger] start.represents(records)
                    implies prefix.represents(records + events(page@, i + 1)) by {
                    reveal_with_fuel(fold, 1);
                    let shorter = records + events(page@, i as int);
                    let longer = records + events(page@, i + 1);
                    assert(prior.represents(shorter));
                    assert(longer.drop_last() =~= shorter);
                    assert(longer.last() == event);
                }
            }
            i += 1;
        }
        Ok(prefix)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(r) => base.0 > 0 && r.limit() == base.0 && r.represents(Seq::empty()),
            None => base.0 == 0,
        }
    ))]
    pub(super) fn start(base: LogCursor) -> Option<Self> {
        if !replay_step::is_rooted(base.0) {
            return None;
        }
        Some(Self { next: LogCursor(1), base, ledger: ServedLedger::replay(&[]) })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if self.cursor() < self.limit() { Some(LogCursor(self.cursor())) } else { None },
    ))]
    pub(super) fn needed(&self) -> Option<LogCursor> {
        if replay_step::wants(self.next.0, self.base.0) { Some(self.next) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.limit() - self.cursor()))]
    pub(super) fn remaining(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        replay_step::left(self.next.0, self.base.0) as usize
    }

    /// Rows at or beyond the new segment belong to the next generation.
    /// Before that cut, even an empty or malformed row cannot be skipped.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures if self.cursor() == self.limit() {
            out == Ok(self)
        } else if at.0 != self.cursor() {
            out == Err(Rejected::Gap)
        } else {
            match decoded(bytes@) {
                None => out == Err(Rejected::Malformed),
                Some(event) => match out { Ok(r) => self.advanced(r, event), Err(_) => false },
            }
        },
    ))]
    pub(super) fn accept(self, at: LogCursor, bytes: &[u8]) -> Result<Self, Rejected> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        if replay_step::is_whole(self.next.0, self.base.0) {
            return Ok(self);
        }
        if !replay_step::is_next(at.0, self.next.0) {
            return Err(Rejected::Gap);
        }
        let Some(event) = ServedRecord::decode(bytes) else {
            return Err(Rejected::Malformed);
        };
        let Self { next: _, base, mut ledger } = self;
        ledger.apply(&event);
        Ok(Self { next: LogCursor(at.0 + 1), base, ledger })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.cursor() == self.limit() { Some(self.current()) } else { None },
    ))]
    pub(super) fn finish(self) -> Option<ServedLedger> {
        if replay_step::is_whole(self.next.0, self.base.0) { Some(self.ledger) } else { None }
    }
}
