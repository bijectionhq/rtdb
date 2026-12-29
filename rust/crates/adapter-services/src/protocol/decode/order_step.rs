//! Which fields of a request go together. Verus area `order_form`.
//!
//! A decoder reads each field once. What the fields together ask for is judged here: two that contradict each other, or one
//! that asks for more than the others allow, make no order, and the request is refused. None of them is dropped.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a change feed asks to be opened.
#[derive(Clone, Copy)]
pub(super) struct FeedAsk {
    pub(super) after: u64,
    /// The cut that the feed ends at.
    pub(super) through: Option<u64>,
    /// It goes on within the commit at `after`.
    pub(super) within: bool,
    /// The event that it goes on from is one that a page can name.
    pub(super) event_formed: bool,
}

/// Why a feed is not opened.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FeedFault {
    Event,
    EndsBeforeStart,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (
        (ask.within ==> ask.after > 0 && ask.event_formed)
        && (ask.through is Some ==> ask.after < ask.through->0)
    ),
))]
pub(super) fn feed_fault(ask: FeedAsk) -> Option<FeedFault> {
    if ask.within && (ask.after == 0 || !ask.event_formed) { return Some(FeedFault::Event); }
    if let Some(through) = ask.through {
        if ask.after >= through { return Some(FeedFault::EndsBeforeStart); }
    }
    None
}

/// How a read of sealed changes asks.
#[derive(Clone, Copy)]
pub(super) struct ArchiveAsk {
    pub(super) after: u64,
    pub(super) through: Option<u64>,
    pub(super) of_owner: bool,
    pub(super) at_epoch: bool,
    /// It selects through indexes, whose registry the digest names.
    pub(super) indexed: bool,
    /// The bytes of the digest.
    pub(super) digest: Option<usize>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArchiveFault {
    EndsBeforeStart,
    OwnerAtEpoch,
    OwnerIndexed,
    Digest,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (
        (ask.through is Some ==> ask.after <= ask.through->0)
        && (ask.of_owner ==> !ask.at_epoch && !ask.indexed)
        && (ask.digest is Some ==> ask.indexed && ask.digest->0 == 32)
    ),
))]
pub(super) fn archive_fault(ask: ArchiveAsk) -> Option<ArchiveFault> {
    if let Some(through) = ask.through {
        if ask.after > through { return Some(ArchiveFault::EndsBeforeStart); }
    }
    if ask.of_owner && ask.at_epoch { return Some(ArchiveFault::OwnerAtEpoch); }
    if ask.of_owner && ask.indexed { return Some(ArchiveFault::OwnerIndexed); }
    if let Some(bytes) = ask.digest {
        if !ask.indexed || bytes != 32 { return Some(ArchiveFault::Digest); }
    }
    None
}

/// Why a read that redeems a count is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RedemptionFault {
    /// The contributors are those of one count, at the cut that the count was taken at.
    NotTheCount,
    Unrecorded,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (redeems ==> queries == 1 && exact && recorded),
))]
pub(super) fn redemption_fault(redeems: bool, queries: usize, exact: bool, recorded: bool) -> Option<RedemptionFault> {
    if !redeems { return None; }
    if queries != 1 || !exact { return Some(RedemptionFault::NotTheCount); }
    if !recorded { return Some(RedemptionFault::Unrecorded); }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const PLAIN: FeedAsk = FeedAsk {
        after: 4, through: None, within: false, event_formed: false,
    };

    #[test]
    fn a_feed_ends_after_its_start() {
        assert_eq!(feed_fault(PLAIN), None);
        assert_eq!(feed_fault(FeedAsk { through: Some(4), ..PLAIN }), Some(FeedFault::EndsBeforeStart));
        assert_eq!(feed_fault(FeedAsk { through: Some(5), ..PLAIN }), None);
    }

    #[test]
    fn a_count_is_redeemed_alone_at_its_cut_and_recorded() {
        assert_eq!(redemption_fault(false, 3, false, false), None);
        assert_eq!(redemption_fault(true, 1, true, true), None);
        assert_eq!(redemption_fault(true, 2, true, true), Some(RedemptionFault::NotTheCount));
        assert_eq!(redemption_fault(true, 1, false, true), Some(RedemptionFault::NotTheCount));
        assert_eq!(redemption_fault(true, 1, true, false), Some(RedemptionFault::Unrecorded));
    }
}
