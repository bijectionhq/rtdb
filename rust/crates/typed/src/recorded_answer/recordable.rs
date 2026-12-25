//! Which answers may be held and compared again after a commit.
//!
//! The capture of an answer and the opening of a held one ask the same function, so a held answer opens again.
//! The Verus area is `recordable`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a kind of answer is compared.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Compared {
    /// From the rows or scores that the predicate selects, staged ones among them.
    Rows,
    /// From committed rows alone.
    Committed,
    /// By counts and sums, whole or a page at a time.
    Aggregate,
    /// From the components of a fused ranking, and whether these share one selection.
    Fused { shared: bool },
    /// Not at all.
    Never,
}

/// What a query asks for, as far as holding its answer goes.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Asked {
    pub(super) compared: Compared,
    /// It selects every place of its table.
    pub(super) every_place: bool,
    /// It is a series over all places, which has a replay of its own.
    pub(super) whole_series: bool,
    /// Its section position, if it has one, continues its own operator.
    pub(super) section_fits: bool,
    pub(super) resumes_section: bool,
    pub(super) staged: bool,
    /// Its places are listed, or a registry names them.
    pub(super) bounded: bool,
    /// Its rows carry the times at which they were written, which a later read of the same rows need not give.
    pub(super) stamped: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The answer is a part of an aggregate: it continues one, or it stopped inside one.
pub(super) open spec fn part_of_aggregate(asked: Asked, stopped: bool) -> bool {
    stopped || (asked.compared is Aggregate && asked.resumes_section)
}

/// What stands against holding an answer. A replay would read an unbounded table, or it could not give the same answer.
pub(super) open spec fn barred(asked: Asked, stopped: bool) -> bool {
    ||| asked.every_place && !asked.whole_series
    ||| !asked.section_fits
    ||| asked.stamped
    ||| asked.compared is Never
    ||| asked.compared == (Compared::Fused { shared: false })
    ||| asked.compared is Committed && asked.staged
    // The replay of a part reads signed sections, which hold no staged row, and stops where the places are bounded.
    ||| part_of_aggregate(asked, stopped) && !(asked.compared is Aggregate && !asked.staged && asked.bounded)
}

}

/// Whether the answer to `asked` can be held. `stopped` says that it is a page of an aggregate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !barred(asked, stopped)))]
pub(super) fn recordable(asked: Asked, stopped: bool) -> bool {
    if asked.stamped || !asked.section_fits || (asked.every_place && !asked.whole_series) { return false; }
    let replays_part = !asked.staged && asked.bounded;
    match asked.compared {
        Compared::Rows => !stopped,
        Compared::Committed => !stopped && !asked.staged,
        Compared::Fused { shared } => !stopped && shared,
        Compared::Aggregate => replays_part || !(stopped || asked.resumes_section),
        Compared::Never => false,
    }
}
