//! What a read takes for granted of its request, and that no other request gets to it.
//!
//! A reader does not ask again. One that merges no staged rows leaves them out without a word, and one that knows no
//! section cursor begins again at its start. `Query::check` runs before every read, and this step in it refuses the
//! requests that a reader would answer wrongly:
//!
//! - The primary walk, the unit page, the totals, the live minimum, the empty range, the first expiry, the strict scan and
//!   the complete counts and groups read committed rows alone: `reads_committed_only`.
//! - Only an ordered page, an aggregate over an index and a strict scan go on inside a section: `goes_on_inside`.
//! - The members of an indexed place set come from the registry at the cut, where staged rows add none.
//! - Rows past their lifetime show the system columns, to whoever may name the row. A filter would tell of the other
//!   columns by which rows are missing: `may_show_expired`.
//! - The empty range, the first expiry, the strict scan and the live minimum apply no filter, or fix their places before
//!   they read: `selects_what_it_reads`.
//!
//! The steps of `query.rs` that hold declared names against the definition stand beside it: columns, indexes, group values.
//!
//! The Verus area is `read_premises`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Kind {
    Describe,
    Series,
    Rows,
    PrimaryRows,
    UnitRows,
    StrictScan,
    Count,
    CompleteCount,
    CountContributors,
    Aggregate,
    CompleteGroups,
    LiveMin,
    EmptyRange,
    FirstExpiry,
    Total,
    /// Text, vector and spatial pages.
    Ranked,
    /// Fused rankings and joins, whose sides are checked as requests of their own.
    Composed,
}

/// The operator whose section position the request goes on at.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Inside {
    Nothing,
    Rows,
    Aggregate,
    StrictScan,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Filtered {
    No,
    /// By one id and nothing else.
    ById,
    Otherwise,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Times {
    All,
    At,
    /// The instant of the read, which moves.
    Present,
    Window,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Asked {
    pub(super) kind: Kind,
    pub(super) inside: Inside,
    pub(super) staged: bool,
    /// Its places are the members of an indexed set.
    pub(super) members: bool,
    pub(super) every_place: bool,
    /// It names one place, and no family.
    pub(super) one_place: bool,
    pub(super) filtered: Filtered,
    pub(super) names_unit: bool,
    pub(super) times: Times,
    /// It is a row page that shows rows past their lifetime.
    pub(super) expired: bool,
    /// It is a row page in the order of the storage keys.
    pub(super) in_key_order: bool,
    /// It is a total whose valid instant moves with the clock.
    pub(super) moving: bool,
    pub(super) legal_hold: bool,
    pub(super) temporal: bool,
    pub(super) expires: bool,
    pub(super) series: bool,
}

/// Which premise the request does not meet.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal {
    Section,
    Series,
    Members,
    Expired,
    ExpiredOrder,
    Describe,
    PrimaryRows,
    UnitUnnamed,
    UnitRows,
    StrictScan,
    CompleteCount,
    CountContributors,
    CompleteGroups,
    LiveMin,
    EmptyRange,
    FirstExpiry,
    Total,
    MovingTotal,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Its reader merges no staged rows.
pub(super) open spec fn reads_committed_only(kind: Kind) -> bool {
    match kind {
        Kind::Rows | Kind::Count | Kind::Aggregate | Kind::Series | Kind::Ranked | Kind::Composed => false,
        _ => true,
    }
}

/// The reader of the kind goes on at the position of a section cursor. Nobody else looks at one.
pub(super) open spec fn goes_on_inside(kind: Kind, inside: Inside) -> bool {
    match inside {
        Inside::Nothing => true,
        Inside::Rows => kind is Rows,
        Inside::Aggregate => kind is Count || kind is Aggregate || kind is CountContributors,
        Inside::StrictScan => kind is StrictScan,
    }
}

/// Which rows are past their lifetime is told by the system columns alone, and by a committed page in key order.
pub(super) open spec fn may_show_expired(asked: Asked) -> bool {
    &&& asked.expires && !asked.staged && asked.inside is Nothing
    &&& !(asked.filtered is Otherwise)
    &&& asked.kind is Rows ==> asked.in_key_order
}

/// The selection says no more than what the reader of the kind applies.
pub(super) open spec fn selects_what_it_reads(asked: Asked) -> bool {
    match asked.kind {
        Kind::Describe => asked.every_place && asked.filtered is No && asked.times is All,
        // It reads the table by its cells.
        Kind::StrictScan => asked.every_place && asked.filtered is No && !asked.legal_hold,
        // It seeks the entries of one place, which say nothing of time.
        Kind::EmptyRange => asked.one_place && asked.filtered is No && asked.times is All && !asked.temporal && !asked.expires,
        // It reads the index of expiries, which holds no other column. No expiry says when the present moves on.
        Kind::FirstExpiry => asked.expires && asked.filtered is No && !(asked.times is Present),
        // They walk the index place by place.
        Kind::CompleteGroups | Kind::LiveMin => !asked.every_place,
        Kind::UnitRows => asked.names_unit,
        Kind::Total => asked.moving ==> asked.times is At,
        _ => true,
    }
}

/// What the reader of the request takes for granted.
pub(super) open spec fn readable(asked: Asked) -> bool {
    &&& goes_on_inside(asked.kind, asked.inside)
    &&& asked.staged ==> asked.inside is Nothing && !asked.members && !reads_committed_only(asked.kind)
    &&& asked.kind is Describe || (asked.kind is Series) == asked.series
    &&& asked.expired ==> may_show_expired(asked)
    &&& selects_what_it_reads(asked)
    // Only an observation that was signed is counted by its contributors.
    &&& !(asked.kind is CountContributors)
}

/// A cursor inside a section is held against rows that stand in the index.
pub(super) proof fn a_page_inside_a_section_reads_committed_rows(asked: Asked)
    requires readable(asked), !(asked.inside is Nothing),
    ensures !asked.staged, asked.kind is Rows || asked.kind is Count || asked.kind is Aggregate || asked.kind is StrictScan,
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goes_on_inside(kind, inside)))]
pub(super) fn may_go_on(kind: Kind, inside: Inside) -> bool {
    match inside {
        Inside::Nothing => true,
        Inside::Rows => matches!(kind, Kind::Rows),
        Inside::Aggregate => matches!(kind, Kind::Count | Kind::Aggregate | Kind::CountContributors),
        Inside::StrictScan => matches!(kind, Kind::StrictScan),
    }
}

/// Refuses the request that its reader could not answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is None == readable(asked)))]
pub(super) fn refused(asked: Asked) -> Option<Refusal> {
    let begins = matches!(asked.inside, Inside::Nothing);
    if !may_go_on(asked.kind, asked.inside) || !begins && asked.staged { return Some(Refusal::Section); }
    if !matches!(asked.kind, Kind::Describe) && asked.series != matches!(asked.kind, Kind::Series) { return Some(Refusal::Series); }
    if asked.members && asked.staged { return Some(Refusal::Members); }
    if asked.expired && (!asked.expires || asked.staged || !begins || matches!(asked.filtered, Filtered::Otherwise)) {
        return Some(Refusal::Expired);
    }
    let unfiltered = matches!(asked.filtered, Filtered::No);
    let all_times = matches!(asked.times, Times::All);
    match asked.kind {
        Kind::Series | Kind::Count | Kind::Aggregate | Kind::Ranked | Kind::Composed => None,
        Kind::Rows => if asked.expired && !asked.in_key_order { Some(Refusal::ExpiredOrder) } else { None },
        Kind::Describe => if asked.every_place && unfiltered && all_times && !asked.staged { None } else { Some(Refusal::Describe) },
        Kind::PrimaryRows => if asked.staged { Some(Refusal::PrimaryRows) } else { None },
        Kind::UnitRows => if !asked.names_unit { Some(Refusal::UnitUnnamed) } else if asked.staged { Some(Refusal::UnitRows) } else { None },
        Kind::StrictScan => if asked.every_place && unfiltered && !asked.staged && !asked.legal_hold { None } else { Some(Refusal::StrictScan) },
        Kind::CompleteCount => if asked.staged { Some(Refusal::CompleteCount) } else { None },
        Kind::CountContributors => Some(Refusal::CountContributors),
        Kind::CompleteGroups => if asked.staged || asked.every_place { Some(Refusal::CompleteGroups) } else { None },
        Kind::LiveMin => if asked.staged || asked.every_place { Some(Refusal::LiveMin) } else { None },
        Kind::EmptyRange => if asked.one_place && unfiltered && all_times && !asked.staged && !asked.temporal && !asked.expires {
            None
        } else {
            Some(Refusal::EmptyRange)
        },
        Kind::FirstExpiry => if asked.expires && unfiltered && !asked.staged && !matches!(asked.times, Times::Present) {
            None
        } else {
            Some(Refusal::FirstExpiry)
        },
        Kind::Total => if asked.staged {
            Some(Refusal::Total)
        } else if asked.moving && !matches!(asked.times, Times::At) {
            Some(Refusal::MovingTotal)
        } else {
            None
        },
    }
}

/// What an ordered cursor carries behind its order values and its id.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Carried {
    pub(super) place: bool,
    pub(super) start: bool,
    /// The request selects that place.
    pub(super) admitted: bool,
    /// It carries an id and each tie that a page of this selection keeps, and no other: `Keyset::is_page_position`.
    pub(super) whole: bool,
}

/// Who wrote an ordered cursor.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Author {
    /// The request. A cursor without ties leaves out every row that shares its id.
    Request,
    /// A page, as the place where the next one goes on. Without a tie, the next page would leave rows out that no page showed.
    Page,
}

/// Whether an ordered cursor can stand for a position in the rows that a request selects.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // No cursor tells of a place that the request does not select, nor of a start where rows have none.
        out && carried.place ==> carried.admitted,
        out && carried.start ==> carried.place && temporal,
        // The cursor of a page leaves no tie open.
        out && author is Page ==> carried.whole,
        // Every page goes on: what one carries behind its last row is taken, by the check of that page and by the next request.
        carried.whole && (carried.place ==> carried.admitted) && (carried.start ==> carried.place && temporal) ==> out,
        author is Request && !carried.place && !carried.start ==> out,
        author is Request && carried.place && carried.admitted && (carried.start ==> temporal) ==> out,
))]
pub(super) fn position_fits(author: Author, carried: Carried, temporal: bool) -> bool {
    if matches!(author, Author::Page) && !carried.whole { return false; }
    if !carried.place { !carried.start } else { carried.admitted && (temporal || !carried.start) }
}

impl Refusal {
    pub(super) fn text(self) -> &'static str {
        match self {
            Self::Section => "A section position must continue the same committed read operator",
            Self::Series => "Instant series require the native series operator",
            Self::Members => "An indexed place set requires a committed read",
            Self::Expired => "Expiry requires a committed lifetime page with no filter except an exact id",
            Self::ExpiredOrder => "Expiry requires primary row order",
            Self::Describe => "Describe selects only a table",
            Self::PrimaryRows => "A primary row page requires a committed view and a storage-key continuation",
            Self::UnitUnnamed => "A unit page requires a binary unit in the predicate",
            Self::UnitRows => "A unit page requires a committed view and a row-key continuation",
            Self::StrictScan => "A strict scan selects one base table and a nonempty cell window at a committed cut",
            Self::CompleteCount => "A complete count requires a committed view and starts at the beginning",
            Self::CountContributors => "A count contributor read requires an authenticated observation",
            Self::CompleteGroups => "Complete groups require a committed view of selected places starting at the beginning",
            Self::LiveMin => "A live minimum requires a committed view of selected places",
            Self::EmptyRange => "An empty-range read requires one explicit place of a committed table without valid time or expiry",
            Self::FirstExpiry => "A first expiry requires a committed lifetime table without a filter or a moving present",
            Self::Total => "A signed total requires a committed view",
            Self::MovingTotal => "A moving total requires a valid-time instant",
        }
    }
}
