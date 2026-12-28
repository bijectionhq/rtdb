//! A segment boundary freezes the latest completed transaction strictly above
//! the absorbed cut. The journal stores its version. Replay keeps its local key.

#![allow(unexpected_cfgs)]

use crate::sections::FlushCut;
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_storage_encoding::position::{TransactionKey, same_tx_basis};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AdvanceError {
    StalePredecessor,
    BeforeLog,
}

/// One staged predecessor and its successor. Only staging can form this pair.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BatchOrder {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.pair().0))]
    pub(super) fn previous(self) -> Option<TransactionKey> { self.previous }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.pair().1))]
    pub(super) fn key(self) -> TransactionKey { self.key }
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

#[cfg(verus_keep_ghost)]
verus! {
    /// The caller reads the stored order of each input without changing it.
    pub(super) open spec fn projection<W, F: Fn(&W) -> BatchOrder>(
        writes: Seq<W>, read: F, orders: Seq<BatchOrder>,
    ) -> bool {
        &&& writes.len() == orders.len()
        &&& forall|i: int| 0 <= i < writes.len() ==> #[trigger] read.requires((&writes[i],))
        &&& forall|i: int, found: BatchOrder| 0 <= i < writes.len()
            && #[trigger] read.ensures((&writes[i],), found) ==> found == orders[i]
    }

    pub(super) open spec fn assigned(orders: Seq<BatchOrder>, positions: Seq<u64>) -> bool {
        &&& positions.len() <= orders.len()
        &&& forall|i: int| 0 <= i < positions.len() ==>
            #[trigger] positions[i] == orders[i].pair().1.tx_id.0
    }

    impl BatchClock {
        pub(super) open spec fn head_at(self, orders: Seq<BatchOrder>, count: int) -> Option<TransactionKey> {
            if count == 0 { self.marks().1 } else { Some(orders[count - 1].pair().1) }
        }

        pub(super) open spec fn refusal(self, orders: Seq<BatchOrder>, index: int) -> Option<AdvanceError> {
            let (base, key) = orders[index].pair();
            if base != self.head_at(orders, index) { Some(AdvanceError::StalePredecessor) }
            else if key.tx_id.0 < 0 { Some(AdvanceError::BeforeLog) }
            else { None }
        }

        pub(super) open spec fn accepted(self, orders: Seq<BatchOrder>, count: int) -> bool {
            &&& 0 <= count <= orders.len()
            &&& forall|i: int| 0 <= i < count ==> {
                &&& #[trigger] self.refusal(orders, i) == None
                &&& self.head_at(orders, i) matches Some(p) ==>
                    p.tx_id.0 < orders[i].pair().1.tx_id.0 &&
                    p.system_time.0 <= orders[i].pair().1.system_time.0
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.marks() == (flushed, flushed)))]
pub(super) fn opened(flushed: Option<TransactionKey>) -> BatchClock {
    BatchClock { flushed, latest: flushed }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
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
        if !same_tx_basis(self.latest, order.previous) { return Err(AdvanceError::StalePredecessor); }
        let Some(at) = order.key.version() else { return Err(AdvanceError::BeforeLog); };
        Ok((Self { flushed: self.flushed, latest: Some(order.key) }, at))
    }

    /// Assign every batch position before modifying tables. On failure,
    /// the first invalid link refuses the group without publishing a prefix.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|i: int| 0 <= i < writes@.len() ==> #[trigger] read.requires((&writes@[i],)),
        ensures forall|orders: Seq<BatchOrder>| #[trigger] projection(writes@, read, orders) ==> match out {
            Ok((next, positions)) => self.accepted(orders, orders.len() as int)
                && next.marks() == (self.marks().0, self.head_at(orders, orders.len() as int))
                && positions@.len() == orders.len() && assigned(orders, positions@),
            Err(error) => exists |i: int| 0 <= i < orders.len() && self.accepted(orders, i)
                && #[trigger] self.refusal(orders, i) == Some(error),
        },
    ))]
    pub(super) fn group<W, F: Fn(&W) -> BatchOrder>(
        self, writes: &[W], read: F,
    ) -> Result<(Self, Vec<u64>), AdvanceError> {
        let mut clock = self;
        let mut positions = Vec::with_capacity(writes.len());
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(invariant
            forall|k: int| 0 <= k < writes@.len() ==> #[trigger] read.requires((&writes@[k],)),
            i <= writes@.len(),
            positions@.len() == i,
            forall|orders: Seq<BatchOrder>| #[trigger] projection(writes@, read, orders) ==> {
                &&& self.accepted(orders, i as int)
                &&& clock.marks() == (self.marks().0, self.head_at(orders, i as int))
                &&& assigned(orders, positions@)
            },
            decreases writes@.len() - i,
        ))]
        while i < writes.len() {
            let item = &writes[i];
            let order = read(item);
            #[cfg(verus_keep_ghost)]
            proof! { assert(read.ensures((item,), order)); }
            let (next, at) = match clock.advance(order) {
                Ok(step) => step,
                Err(error) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|orders: Seq<BatchOrder>| #[trigger] projection(writes@, read, orders) implies
                            exists |k: int| 0 <= k < orders.len() && self.accepted(orders, k)
                                && #[trigger] self.refusal(orders, k) == Some(error) by {
                            assert(order == orders[i as int]);
                            assert(self.refusal(orders, i as int) == Some(error));
                        }
                    }
                    return Err(error);
                }
            };
            positions.push(at.0);
            clock = next;
            i += 1;
        }
        Ok((clock, positions))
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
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
