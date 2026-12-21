//! A segment boundary freezes the latest completed transaction strictly above
//! the absorbed cut. The journal stores its version. Replay keeps its local key.

#![allow(unexpected_cfgs)]

use crate::sections::FlushCut;
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::position::TransactionKey;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum AdvanceError {
    StalePredecessor,
    BeforeLog,
}

/// One staged predecessor and its successor. Only staging can form this pair.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) struct BatchOrder {
    previous: Option<TransactionKey>,
    key: TransactionKey,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl BatchOrder {
        pub closed spec fn pair(self) -> (Option<TransactionKey>, TransactionKey) {
            (self.previous, self.key)
        }

        #[verifier::type_invariant]
        closed spec fn ordered(&self) -> bool {
            self.previous matches Some(p) ==>
                p.tx_id.0 < self.key.tx_id.0 && p.system_time.0 <= self.key.system_time.0
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    if previous matches Some(p) && (p.tx_id.0 >= key.tx_id.0 || p.system_time.0 > key.system_time.0) {
        out == None
    } else {
        out matches Some(o) && o.pair() == (previous, key)
    },
))]
pub(super) fn stage(previous: Option<TransactionKey>, key: TransactionKey) -> Option<BatchOrder> {
    if !key.advances(previous) { return None; }
    Some(BatchOrder { previous, key })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
fn same_key(left: Option<TransactionKey>, right: Option<TransactionKey>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(a), Some(b)) => a.tx_id.0 == b.tx_id.0 && a.system_time.0 == b.system_time.0,
        _ => false,
    }
}

impl BatchOrder {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.pair().0))]
    pub(super) fn previous(self) -> Option<TransactionKey> { self.previous }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.pair().1))]
    pub(super) fn key(self) -> TransactionKey { self.key }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    pub(super) fn same(self, other: Self) -> bool {
        same_key(self.previous, other.previous) && same_key(Some(self.key), Some(other.key))
    }
}

/// The published version comes from the same key that replay will restore.
pub struct Boundary(Option<TransactionKey>);

#[cfg(verus_keep_ghost)]
verus! {
    impl Boundary {
        pub closed spec fn frozen(&self) -> Option<TransactionKey> { self.0 }

        #[verifier::type_invariant]
        closed spec fn in_log(&self) -> bool {
            self.0 matches Some(key) ==> key.tx_id.0 >= 0
        }
    }
}

/// The two ends of the live batch interval. Applying a write changes the
/// completed end only. Publishing a cut changes the absorbed end only.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) struct BatchClock {
    flushed: Option<TransactionKey>,
    latest: Option<TransactionKey>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl BatchClock {
        pub closed spec fn marks(self) -> (Option<TransactionKey>, Option<TransactionKey>) {
            (self.flushed, self.latest)
        }

        // A pre-log initial marker may be opened, but never becomes work.
        #[verifier::type_invariant]
        closed spec fn available(&self) -> bool {
            self.latest matches Some(k) ==>
                k.tx_id.0 >= 0 || (self.flushed matches Some(p) && p.tx_id.0 >= k.tx_id.0)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.marks() == (flushed, flushed)))]
pub(super) fn opened(flushed: Option<TransactionKey>) -> BatchClock {
    BatchClock { flushed, latest: flushed }
}

impl BatchClock {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.marks().0))]
    pub(super) fn flushed(self) -> Option<TransactionKey> { self.flushed }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.marks().1))]
    pub(super) fn latest(self) -> Option<TransactionKey> { self.latest }

    /// Staging checked the order. Rejoin it to the exact completed key,
    /// including its time, and assign the position used by the batch tables.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        {
            let (previous, key) = order.pair();
            if self.marks().1 != previous {
                out == Err(AdvanceError::StalePredecessor)
            } else if key.tx_id.0 < 0 {
                out == Err(AdvanceError::BeforeLog)
            } else {
                out matches Ok((next, at)) && next.marks() == (self.marks().0, Some(key))
                    && at.0 == key.tx_id.0
                    && (self.marks().1 matches Some(p) ==>
                        p.tx_id.0 < at.0 && p.system_time.0 <= key.system_time.0)
            }
        },
    ))]
    pub(super) fn advance(self, order: BatchOrder) -> Result<(Self, Version), AdvanceError> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&order); }
        if !same_key(self.latest, order.previous) { return Err(AdvanceError::StalePredecessor); }
        let Some(at) = order.key.version() else { return Err(AdvanceError::BeforeLog); };
        Ok((Self { flushed: self.flushed, latest: Some(order.key) }, at))
    }

    /// A cut already absorbed needs no work, including at equality.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        if self.marks().0 matches Some(p) && p.tx_id.0 >= hi.tx_id.0 {
            out == None
        } else {
            out matches Some(next) && next.marks() == (Some(hi), self.marks().1)
        },
    ))]
    pub(super) fn absorb(self, hi: TransactionKey) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        if matches!(self.flushed, Some(p) if p.tx_id.0 >= hi.tx_id.0) { return None; }
        Some(Self { flushed: Some(hi), latest: self.latest })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.frozen() == match self.marks().1 {
            Some(key) if !(self.marks().0 matches Some(p) && p.tx_id.0 >= key.tx_id.0) => Some(key),
            _ => None,
        },
        out.frozen() matches Some(k) ==> k.tx_id.0 >= 0,
    ))]
    pub(super) fn select(self) -> Boundary {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        let Some(key) = self.latest else { return Boundary(None) };
        if matches!(self.flushed, Some(p) if p.tx_id.0 >= key.tx_id.0) { return Boundary(None); }
        Boundary(Some(key))
    }
}

impl Boundary {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() { None => None, Some(key) => Some(Version(key.tx_id.0 as u64)) },
    ))]
    fn through_tx(&self) -> Option<Version> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        match self.0 {
            None => None,
            Some(key) => key.version(),
        }
    }

    /// Write the physical predecessor end and the logical frozen version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (FlushCut::Boundary {
            end,
            through_tx: match self.frozen() {
                None => None,
                Some(key) => Some(Version(key.tx_id.0 as u64)),
            },
        }),
    ))]
    pub fn section(&self, end: Lsn) -> FlushCut {
        let through_tx = self.through_tx();
        FlushCut::Boundary { end, through_tx }
    }

    /// A mismatch refuses replay. An accepted empty boundary still owes a root.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() {
            None => if recorded == None { Some(None) } else { None },
            Some(key) => if recorded == Some(Version(key.tx_id.0 as u64)) { Some(Some(key)) } else { None },
        },
    ))]
    pub fn replay(self, recorded: Option<Version>) -> Option<Option<TransactionKey>> {
        match (self.through_tx(), recorded) {
            (None, None) => Some(None),
            (Some(local), Some(through)) if local.0 == through.0 => Some(self.0),
            _ => None,
        }
    }
}
