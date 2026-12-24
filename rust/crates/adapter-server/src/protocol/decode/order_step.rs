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
    /// Its cursor becomes a pin.
    pub(super) enrolls: bool,
    /// The pin counts for an account.
    pub(super) accounted: bool,
    /// It reads under a pin that stands.
    pub(super) pinned: bool,
    /// It follows the cells of one owner.
    pub(super) of_owner: bool,
    pub(super) holds_nothing: bool,
}

/// Why a feed is not opened.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum FeedFault {
    Event,
    EndsBeforeStart,
    AccountWithoutPin,
    TwoPins,
    OwnerEnrolls,
    /// A reader that holds nothing continues no earlier feed, and an owner feed names no head at its opening.
    NothingToContinue,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (
        (ask.within ==> ask.after > 0 && ask.event_formed)
        && (ask.through is Some ==> ask.after < ask.through->0)
        && (ask.accounted ==> ask.enrolls)
        && !(ask.enrolls && (ask.pinned || ask.of_owner))
        && (ask.holds_nothing ==> !ask.within && !ask.enrolls && !ask.of_owner)
    ),
))]
pub(super) fn feed_fault(ask: FeedAsk) -> Option<FeedFault> {
    if ask.within && (ask.after == 0 || !ask.event_formed) { return Some(FeedFault::Event); }
    if let Some(through) = ask.through {
        if ask.after >= through { return Some(FeedFault::EndsBeforeStart); }
    }
    if ask.accounted && !ask.enrolls { return Some(FeedFault::AccountWithoutPin); }
    if ask.pinned && ask.enrolls { return Some(FeedFault::TwoPins); }
    if ask.of_owner && ask.enrolls { return Some(FeedFault::OwnerEnrolls); }
    if ask.holds_nothing && (ask.within || ask.enrolls || ask.of_owner) { return Some(FeedFault::NothingToContinue); }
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
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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

/// What a page of fired deadlines lists.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Fired {
    Table,
    Prefix,
    OnePerDatabase,
    /// The request names none of them, or more than one.
    Unformed,
}

/// `narrowed` says that the request names a purpose or a prefix of the row key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Table <==> table && !prefix && !one_per_database,
    out is Prefix <==> !table && prefix && !one_per_database,
    out is OnePerDatabase <==> !table && !prefix && one_per_database && !narrowed,
))]
pub(super) fn fired(table: bool, prefix: bool, one_per_database: bool, narrowed: bool) -> Fired {
    match (table, prefix, one_per_database) {
        (true, false, false) => Fired::Table,
        (false, true, false) => Fired::Prefix,
        (false, false, true) => if narrowed { Fired::Unformed } else { Fired::OnePerDatabase },
        _ => Fired::Unformed,
    }
}

/// For whom an attached fork is.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Audience {
    /// The one of its parent, or a part of it that the request names.
    Inherited,
    /// A new one, to which the client consented.
    Fresh,
    TwoNamed,
    /// A new one without the consent, or the consent without one.
    Unpaired,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Inherited <==> !fresh && !consent,
    out is Fresh <==> fresh && consent && !inherited,
))]
pub(super) fn audience(inherited: bool, fresh: bool, consent: bool) -> Audience {
    if fresh != consent { return Audience::Unpaired; }
    if !fresh { return Audience::Inherited; }
    if inherited { Audience::TwoNamed } else { Audience::Fresh }
}

/// Whether a cut can be the end of a parent: it holds a commit and names the time of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (position > 0 && timed)))]
pub(super) fn ends_a_parent(position: u64, timed: bool) -> bool { position > 0 && timed }

/// Whether a split leaves enough children. One that finishes an earlier split may have the last child alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (children >= 2 || (children == 1 && of_split))))]
pub(super) fn splits(children: usize, of_split: bool) -> bool {
    children >= 2 || (children == 1 && of_split)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const PLAIN: FeedAsk = FeedAsk {
        after: 4, through: None, within: false, event_formed: false, enrolls: false, accounted: false, pinned: false,
        of_owner: false, holds_nothing: false,
    };

    #[test]
    fn a_feed_ends_after_its_start() {
        assert_eq!(feed_fault(PLAIN), None);
        assert_eq!(feed_fault(FeedAsk { through: Some(4), ..PLAIN }), Some(FeedFault::EndsBeforeStart));
        assert_eq!(feed_fault(FeedAsk { through: Some(5), ..PLAIN }), None);
    }

    #[test]
    fn a_consent_belongs_to_a_fresh_audience() {
        assert_eq!(audience(false, false, true), Audience::Unpaired);
        assert_eq!(audience(true, true, true), Audience::TwoNamed);
        assert_eq!(audience(true, false, false), Audience::Inherited);
    }
}
