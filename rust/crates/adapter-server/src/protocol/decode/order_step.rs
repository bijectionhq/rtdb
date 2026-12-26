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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What a page of fired deadlines lists.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// The reservation's parent is the entire directory key and its child is a different database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (parent@ =~= database@) && !(child@ =~= database@),
))]
pub(super) fn reservation_pair(database: &[u8; 16], parent: &[u8], child: &[u8; 16]) -> bool {
    parent == database.as_slice() && child.as_slice() != database.as_slice()
}

/// Whether a cut can be the end of a parent: it holds a commit and names the time of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (position > 0 && timed)))]
pub(super) fn ends_a_parent(position: u64, timed: bool) -> bool { position > 0 && timed }

/// Whether a split leaves enough children. One that finishes an earlier split may have the last child alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (children >= 2 || (children == 1 && of_split))))]
pub(super) fn splits(children: usize, of_split: bool) -> bool {
    children >= 2 || (children == 1 && of_split)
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

/// The byte counts of a batch seal that a request brings as evidence.
#[derive(Clone, Copy)]
pub(super) struct SealBytes {
    pub(super) genesis: usize,
    pub(super) segment: usize,
    pub(super) seal: usize,
}

/// Whether a seal stands by itself: it carries its genesis, one segment and one seal of `whole` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (sent.genesis > 0 && sent.segment == 16 && sent.seal == whole),
))]
pub(super) fn is_inline_seal(sent: SealBytes, whole: usize) -> bool {
    sent.genesis > 0 && sent.segment == 16 && sent.seal == whole
}

/// One end of a replay of a pool's heads, beside what the request asks to replay.
#[derive(Clone, Copy)]
pub(super) struct ReplayEnd {
    /// It stands in the cell of the horizon.
    pub(super) of_cell: bool,
    /// It covers exactly the interval that is asked for.
    pub(super) of_interval: bool,
    /// It is a position of the feed.
    pub(super) positioned: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReplayFault {
    OtherSelection,
    NoStart,
    NoHorizon,
}

/// Between two ends of other heads a replay would leave heads out and say that it is complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> after.of_cell && after.of_interval && after.positioned
        && through.of_cell && through.of_interval && through.positioned,
))]
pub(super) fn replay_fault(after: ReplayEnd, through: ReplayEnd) -> Option<ReplayFault> {
    if !after.of_cell || !after.of_interval || !through.of_cell || !through.of_interval { return Some(ReplayFault::OtherSelection); }
    if !after.positioned { return Some(ReplayFault::NoStart); }
    if !through.positioned { return Some(ReplayFault::NoHorizon); }
    None
}

/// Why the cursor of one database in a pool watch is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CursorFault {
    NoEvidence,
    Seal,
}

/// A cursor says what its caller has seen: a head, a last seal that stands by itself, or both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (head || last is Some)
        && (last is Some ==> last->0.genesis > 0 && last->0.segment == 16 && last->0.seal == whole),
))]
pub(super) fn cursor_fault(head: bool, last: Option<SealBytes>, whole: usize) -> Option<CursorFault> {
    match last {
        Some(sent) => if is_inline_seal(sent, whole) { None } else { Some(CursorFault::Seal) },
        None => if head { None } else { Some(CursorFault::NoEvidence) },
    }
}

/// How a page of armed deadlines asks.
#[derive(Clone, Copy)]
pub(super) struct ArmedAsk {
    /// The purpose that it names is one that a deadline can have. `None` lists every purpose.
    pub(super) purpose: Option<bool>,
    pub(super) prefix: usize,
    pub(super) from: i64,
    pub(super) through: i64,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArmedFault {
    Prefix,
    Purpose,
    EndsBeforeStart,
}

/// The longest prefix of a row key that a page of deadlines selects by.
pub(super) const MAX_ROW_KEY_PREFIX: usize = 4096;

/// A purpose that no deadline can have is refused. It never lists every purpose.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> ask.prefix <= 4096 && ask.purpose != Some(false) && ask.from <= ask.through,
))]
pub(super) fn armed_fault(ask: ArmedAsk) -> Option<ArmedFault> {
    if ask.prefix > MAX_ROW_KEY_PREFIX { return Some(ArmedFault::Prefix); }
    if let Some(false) = ask.purpose { return Some(ArmedFault::Purpose); }
    if ask.from > ask.through { return Some(ArmedFault::EndsBeforeStart); }
    None
}

/// What a request to pin a feed makes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PinOrder {
    Record,
    MissingExpiry,
    Unclassed,
    InvalidSettlement,
    UnboundDatabase,
}

/// `settles` says that the settlement which the request arms, if it arms one, is well formed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Record <==> expires && classed && settles && bound,
    out is MissingExpiry <==> !expires,
    out is Unclassed <==> expires && !classed,
    out is InvalidSettlement <==> expires && classed && !settles,
))]
pub(super) fn pin_order(expires: bool, classed: bool, settles: bool, bound: bool) -> PinOrder {
    if !expires { return PinOrder::MissingExpiry; }
    if !classed { return PinOrder::Unclassed; }
    if !settles { return PinOrder::InvalidSettlement; }
    if bound { PinOrder::Record } else { PinOrder::UnboundDatabase }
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
    fn a_count_is_redeemed_alone_at_its_cut_and_recorded() {
        assert_eq!(redemption_fault(false, 3, false, false), None);
        assert_eq!(redemption_fault(true, 1, true, true), None);
        assert_eq!(redemption_fault(true, 2, true, true), Some(RedemptionFault::NotTheCount));
        assert_eq!(redemption_fault(true, 1, false, true), Some(RedemptionFault::NotTheCount));
        assert_eq!(redemption_fault(true, 1, true, false), Some(RedemptionFault::Unrecorded));
    }

    #[test]
    fn a_cursor_brings_evidence_that_stands_by_itself() {
        let whole = SealBytes { genesis: 1, segment: 16, seal: 90 };
        assert_eq!(cursor_fault(false, None, 90), Some(CursorFault::NoEvidence));
        assert_eq!(cursor_fault(true, None, 90), None);
        assert_eq!(cursor_fault(false, Some(whole), 90), None);
        for broken in [SealBytes { genesis: 0, ..whole }, SealBytes { segment: 15, ..whole }, SealBytes { seal: 89, ..whole }] {
            assert_eq!(cursor_fault(true, Some(broken), 90), Some(CursorFault::Seal));
        }
    }

    #[test]
    fn a_replay_runs_between_two_positions_of_what_it_replays() {
        let end = ReplayEnd { of_cell: true, of_interval: true, positioned: true };
        assert_eq!(replay_fault(end, end), None);
        assert_eq!(replay_fault(ReplayEnd { of_cell: false, ..end }, end), Some(ReplayFault::OtherSelection));
        assert_eq!(replay_fault(end, ReplayEnd { of_interval: false, ..end }), Some(ReplayFault::OtherSelection));
        assert_eq!(replay_fault(ReplayEnd { positioned: false, ..end }, end), Some(ReplayFault::NoStart));
        assert_eq!(replay_fault(end, ReplayEnd { positioned: false, ..end }), Some(ReplayFault::NoHorizon));
    }

    #[test]
    fn an_armed_page_names_a_window_and_a_purpose_that_can_be() {
        let ask = ArmedAsk { purpose: None, prefix: 4096, from: 5, through: 5 };
        assert_eq!(armed_fault(ask), None);
        assert_eq!(armed_fault(ArmedAsk { prefix: 4097, ..ask }), Some(ArmedFault::Prefix));
        assert_eq!(armed_fault(ArmedAsk { purpose: Some(false), ..ask }), Some(ArmedFault::Purpose));
        assert_eq!(armed_fault(ArmedAsk { through: 4, ..ask }), Some(ArmedFault::EndsBeforeStart));
    }

    #[test]
    fn a_pin_is_recorded_only_whole() {
        assert_eq!(pin_order(true, true, true, true), PinOrder::Record);
        assert_eq!(pin_order(false, false, false, false), PinOrder::MissingExpiry);
        assert_eq!(pin_order(true, false, false, false), PinOrder::Unclassed);
        assert_eq!(pin_order(true, true, false, false), PinOrder::InvalidSettlement);
        assert_eq!(pin_order(true, true, true, false), PinOrder::UnboundDatabase);
    }

    #[test]
    fn a_consent_belongs_to_a_fresh_audience() {
        assert_eq!(audience(false, false, true), Audience::Unpaired);
        assert_eq!(audience(true, true, true), Audience::TwoNamed);
        assert_eq!(audience(true, false, false), Audience::Inherited);
    }
}
