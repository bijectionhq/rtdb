//! What became of every row a rewrite read.
//!
//! A rewrite retires its inputs, so a row that is in none of its outputs is gone. It may leave a row out for a recorded
//! reason only, and the job names those reasons before it reads a row ([`Grants`]). The merge counts each row it reads and
//! each it leaves out, by reason ([`Tally`]), from the one decision of its fate (`compact/row_fate.rs`).
//! [`Accounted::settle`] takes one input's count, [`Accounted::written`] asks that every input was counted and the outputs
//! hold as many rows as were kept, and [`Written::recorded`] that the stored files record them. The publication takes the inputs it retires, and their counts,
//! from [`KeptRows`], which only that chain makes. A row lost for no reason, a page not read and an input not counted
//! each end the chain, and the inputs then stay live. A flush is a rewrite of the log's tail that no reason excuses
//! ([`Written::of_flush`]).
//!
//! The count a file records is of the whole file, so a job reads the whole of each input: its partition is that of its
//! inputs, never a part of it. A job over a part would be refused, falsely.
//!
//! The counts go into the record ([`crate::PublishRecord`]), because the process that wrote the files is often not the one
//! that orders the record. The record exists only when its counts close ([`closes`]), and the catalog compares each
//! source with the rows its own entry records and the reasons it knows of ([`agrees`]). These are numbers. A wrong row in
//! the place of a right one, or a row left out under a reason that was granted but does not fit it, passes both.
//!
//! `RTDB.Repr.Account` says what the counts give. `verification/verus/compaction_step` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::DatabaseId;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows of one input, by what became of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Tally {
    /// The rows the input's pages hold.
    pub read: u64,
    /// The rows added where one row of a level-0 file became several, each current over a part of its valid time.
    pub split: u64,
    /// The rows written to an output.
    pub kept: u64,
    /// A fork ancestor's cap hides the row.
    pub capped: u64,
    /// Rows of the same level-0 file and time cover it whole, or its valid time is empty.
    pub overwritten: u64,
    /// Its retry horizon has passed.
    pub expired: u64,
    /// The erasure mask of the lineage erases it.
    pub masked: u64,
    /// An erase the rewrite read, and keeps, covers it.
    pub marked: u64,
    /// Versions before the horizon superseded it whole.
    pub superseded: u64,
    /// A drop of its table hides it from every retained read.
    pub dropped: u64,
}

/// Why a rewrite leaves out a row. Each has its count in [`Tally`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reason { Capped, Overwritten, Expired, Masked, Marked, Superseded, Dropped }

/// The reasons for which a rewrite may leave out a row of one input.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Grants {
    pub cap: bool,
    pub level_zero: bool,
    pub retry_floor: bool,
    pub mask: bool,
    pub marker: bool,
    pub horizon: bool,
    pub generation: bool,
}

/// The sources whose every row is accounted for, and the rows kept of them, all of one database. A source is an input
/// file of a rewrite, or the versions a flush takes. Only [`Accounted::settle`] adds one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Accounted<S> {
    database: DatabaseId,
    sources: Vec<S>,
    tallies: Vec<Tally>,
    kept: u64,
}

/// The outputs hold every row that was kept of every source. Only [`Accounted::written`] makes one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Written<S> {
    database: DatabaseId,
    sources: Vec<S>,
    tallies: Vec<Tally>,
    rows: u64,
}

/// The stored files record every row that was kept of `sources`. The publication that retires the sources, or ends the
/// log's claim on them, takes them from here. Only [`Written::recorded`] makes one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KeptRows<S> {
    sources: Vec<S>,
    tallies: Vec<Tally>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every row read, and every row a split added, was kept or left out for one reason.
// lean-link: compaction_step = RTDB.Repr.Account.balanced
pub open spec fn balanced(
    read: int, split: int, kept: int, capped: int, overwritten: int, expired: int, masked: int, marked: int,
    superseded: int, dropped: int,
) -> bool {
    read + split == kept + capped + overwritten + expired + masked + marked + superseded + dropped
}

pub open spec fn granted(tally: Tally, grants: Grants) -> bool {
    &&& tally.capped > 0 ==> grants.cap
    &&& (tally.overwritten > 0 || tally.split > 0) ==> grants.level_zero
    &&& tally.expired > 0 ==> grants.retry_floor
    &&& tally.masked > 0 ==> grants.mask
    &&& tally.marked > 0 ==> grants.marker
    &&& tally.superseded > 0 ==> grants.horizon
    &&& tally.dropped > 0 ==> grants.generation
}

/// The rows left out for `why`.
pub open spec fn count_of(tally: Tally, why: Reason) -> u64 {
    match why {
        Reason::Capped => tally.capped,
        Reason::Overwritten => tally.overwritten,
        Reason::Expired => tally.expired,
        Reason::Masked => tally.masked,
        Reason::Marked => tally.marked,
        Reason::Superseded => tally.superseded,
        Reason::Dropped => tally.dropped,
    }
}

/// The count after one more row. A full count stays full, and the counts then do not close.
pub open spec fn one_more(count: u64) -> u64 { if count < u64::MAX { (count + 1) as u64 } else { count } }

/// The counts of one source close.
pub open spec fn whole(tally: Tally) -> bool {
    balanced(tally.read as int, tally.split as int, tally.kept as int, tally.capped as int,
        tally.overwritten as int, tally.expired as int, tally.masked as int, tally.marked as int, tally.superseded as int,
        tally.dropped as int)
}

pub open spec fn settled(tally: Tally, grants: Grants, held: Option<u64>) -> bool {
    &&& granted(tally, grants)
    &&& held is Some ==> held->0 == tally.read
    &&& whole(tally)
}

/// The rows kept of the first `n` sources.
#[verifier::opaque]
pub open spec fn kept_of_first(tallies: Seq<Tally>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { kept_of_first(tallies, n - 1) + tallies[n - 1].kept }
}

/// The counts of every source close, and the files record every row kept.
pub open spec fn closed(tallies: Seq<Tally>, recorded: int) -> bool {
    &&& forall|i: int| 0 <= i < tallies.len() ==> whole(#[trigger] tallies[i])
    &&& kept_of_first(tallies, tallies.len() as int) == recorded
}

pub proof fn more_sources_keep_no_fewer(tallies: Seq<Tally>, few: int, many: int)
    requires 0 <= few <= many <= tallies.len(),
    ensures kept_of_first(tallies, few) <= kept_of_first(tallies, many),
    decreases many - few,
{
    if few < many {
        assert(kept_of_first(tallies, many) == kept_of_first(tallies, many - 1) + tallies[many - 1].kept)
            by { reveal(kept_of_first); }
        more_sources_keep_no_fewer(tallies, few, many - 1);
    }
}

impl<S> Accounted<S> {
    pub closed spec fn owner(self) -> DatabaseId { self.database }
    pub closed spec fn sources_of(self) -> Seq<S> { self.sources@ }
    pub closed spec fn tallies_of(self) -> Seq<Tally> { self.tallies@ }
    pub closed spec fn kept_of(self) -> int { self.kept as int }
}

impl<S> Written<S> {
    pub closed spec fn owner(self) -> DatabaseId { self.database }
    pub closed spec fn sources_of(self) -> Seq<S> { self.sources@ }
    pub closed spec fn tallies_of(self) -> Seq<Tally> { self.tallies@ }
    pub closed spec fn rows_of(self) -> int { self.rows as int }
}

impl<S> KeptRows<S> {
    pub closed spec fn sources_of(self) -> Seq<S> { self.sources@ }
    pub closed spec fn tallies_of(self) -> Seq<Tally> { self.tallies@ }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_more(count)))]
fn more(count: u64) -> u64 { if count < u64::MAX { count + 1 } else { count } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Tally {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.read == 0, out.split == 0, out.kept == 0,
        out.capped == 0, out.overwritten == 0, out.expired == 0, out.masked == 0,
        out.marked == 0, out.superseded == 0, out.dropped == 0,
    ))]
    fn default() -> Self {
        Self {
            read: 0,
            split: 0,
            kept: 0,
            capped: 0,
            overwritten: 0,
            expired: 0,
            masked: 0,
            marked: 0,
            superseded: 0,
            dropped: 0,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Tally {
    /// `rows` more rows were read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.read + rows <= u64::MAX ==> out.read == self.read + rows,
        out.split == self.split, out.kept == self.kept, forall|why: Reason| #[trigger] count_of(out, why) == count_of(self, why),
    ))]
    pub fn reading(self, rows: u64) -> Tally {
        let mut out = self;
        out.read = match out.read.checked_add(rows) { Some(sum) => sum, None => u64::MAX };
        out
    }

    /// A row became `rows` more than itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.split + rows <= u64::MAX ==> out.split == self.split + rows,
        out.read == self.read, out.kept == self.kept, forall|why: Reason| #[trigger] count_of(out, why) == count_of(self, why),
    ))]
    pub fn parting(self, rows: u64) -> Tally {
        let mut out = self;
        out.split = match out.split.checked_add(rows) { Some(sum) => sum, None => u64::MAX };
        out
    }

    /// A row went to an output.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kept == one_more(self.kept), out.read == self.read, out.split == self.split,
        forall|why: Reason| #[trigger] count_of(out, why) == count_of(self, why),
    ))]
    pub fn keeping(self) -> Tally {
        let mut out = self;
        out.kept = more(out.kept);
        out
    }

    /// A row was left out for `why`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kept == self.kept, out.read == self.read, out.split == self.split,
        forall|other: Reason| #[trigger] count_of(out, other)
            == if other == *why { one_more(count_of(self, other)) } else { count_of(self, other) },
    ))]
    pub fn leaving(self, why: &Reason) -> Tally {
        let mut out = self;
        match *why {
            Reason::Capped => out.capped = more(out.capped),
            Reason::Overwritten => out.overwritten = more(out.overwritten),
            Reason::Expired => out.expired = more(out.expired),
            Reason::Masked => out.masked = more(out.masked),
            Reason::Marked => out.marked = more(out.marked),
            Reason::Superseded => out.superseded = more(out.superseded),
            Reason::Dropped => out.dropped = more(out.dropped),
        }
        out
    }
}

/// Whether the counts of one source close.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == whole(*tally)))]
fn adds_up(tally: &Tally) -> bool {
    let met = tally.read as u128 + tally.split as u128;
    let left = tally.capped as u128 + tally.overwritten as u128 + tally.expired as u128
        + tally.masked as u128 + tally.marked as u128 + tally.superseded as u128 + tally.dropped as u128;
    met == tally.kept as u128 + left
}

/// Whether a source that records `held` rows, where it records a count, is accounted for by `tally` under `grants`. The
/// rewrite asks this before it publishes, and the catalog asks it again of the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled(*tally, *grants, held)))]
pub fn agrees(tally: &Tally, grants: &Grants, held: Option<u64>) -> bool {
    let read = match held { Some(rows) => rows == tally.read, None => true };
    let allowed = (tally.capped == 0 || grants.cap)
        && ((tally.overwritten == 0 && tally.split == 0) || grants.level_zero)
        && (tally.expired == 0 || grants.retry_floor)
        && (tally.masked == 0 || grants.mask)
        && (tally.marked == 0 || grants.marker)
        && (tally.superseded == 0 || grants.horizon)
        && (tally.dropped == 0 || grants.generation);
    read && allowed && adds_up(tally)
}

/// Whether the counts of every source close and the `recorded` rows of the files are all that was kept of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closed(tallies@, recorded as int)))]
pub fn closes(tallies: &[Tally], recorded: u64) -> bool {
    let mut kept: u64 = 0;
    let mut i: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(kept_of_first(tallies@, 0) == 0) by { reveal(kept_of_first); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= tallies@.len(), kept == kept_of_first(tallies@, i as int),
            forall|j: int| 0 <= j < i ==> whole(#[trigger] tallies@[j]),
        decreases tallies@.len() - i,
    ))]
    while i < tallies.len() {
        if !adds_up(&tallies[i]) { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(kept_of_first(tallies@, i + 1) == kept + tallies@[i as int].kept) by { reveal(kept_of_first); }
            more_sources_keep_no_fewer(tallies@, i + 1, tallies@.len() as int);
        }
        match kept.checked_add(tallies[i].kept) {
            Some(more) => kept = more,
            None => return false,
        }
        i += 1;
    }
    kept == recorded
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Grants {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.cap, !out.level_zero, !out.retry_floor, !out.mask, !out.marker, !out.horizon, !out.generation,
    ))]
    fn default() -> Self { Self::none() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Grants {
    /// No row may be left out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.cap, !out.level_zero, !out.retry_floor, !out.mask, !out.marker, !out.horizon, !out.generation,
    ))]
    pub fn none() -> Grants {
        Grants {
            cap: false, level_zero: false, retry_floor: false, mask: false, marker: false, horizon: false,
            generation: false,
        }
    }

    /// Every reason is open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.cap, out.level_zero, out.retry_floor, out.mask, out.marker, out.horizon, out.generation,
    ))]
    pub fn every() -> Grants {
        Grants {
            cap: true, level_zero: true, retry_floor: true, mask: true, marker: true, horizon: true,
            generation: true,
        }
    }

    /// The reasons that both grant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|tally: Tally| #[trigger] granted(tally, out) <==> granted(tally, self) && granted(tally, other),
    ))]
    pub fn and(self, other: Grants) -> Grants {
        Grants {
            cap: self.cap && other.cap, level_zero: self.level_zero && other.level_zero,
            retry_floor: self.retry_floor && other.retry_floor, mask: self.mask && other.mask,
            marker: self.marker && other.marker, horizon: self.horizon && other.horizon,
            generation: self.generation && other.generation,
        }
    }

    /// What a rewrite of `rtdb$receipts` may do. A receipt is the evidence that its key was decided. An erase redacts it in
    /// place and never drops it, so neither the mask nor a marker excuses a missing one. No definition drops the table.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.mask, !out.marker, !out.generation, out.cap == self.cap, out.level_zero == self.level_zero,
        out.retry_floor == self.retry_floor, out.horizon == self.horizon,
    ))]
    pub fn of_receipts(self) -> Grants {
        Grants {
            cap: self.cap, level_zero: self.level_zero, retry_floor: self.retry_floor, mask: false,
            marker: false, horizon: self.horizon, generation: false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S> Accounted<S> {
    /// The account of no source of `database`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.owner() == database, out.sources_of() == Seq::<S>::empty(),
        out.tallies_of() == Seq::<Tally>::empty(), out.kept_of() == 0,
    ))]
    pub fn none(database: DatabaseId) -> Self { Accounted { database, sources: Vec::new(), tallies: Vec::new(), kept: 0 } }

    /// The rows kept so far.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.kept_of()))]
    pub fn kept(&self) -> u64 { self.kept }

    /// Adds `source`, which records `held` rows where it records a count.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(next) => settled(tally, grants, held) && next.owner() == self.owner()
                && next.sources_of() == self.sources_of().push(source) && next.tallies_of() == self.tallies_of().push(tally)
                && next.kept_of() == self.kept_of() + tally.kept,
            None => !settled(tally, grants, held) || self.kept_of() + tally.kept > u64::MAX,
        },
    ))]
    pub fn settle(self, source: S, tally: Tally, grants: Grants, held: Option<u64>) -> Option<Self> {
        if !agrees(&tally, &grants, held) { return None; }
        match self.kept.checked_add(tally.kept) {
            Some(kept) => {
                let mut sources = self.sources;
                sources.push(source);
                let mut tallies = self.tallies;
                tallies.push(tally);
                Some(Accounted { database: self.database, sources, tallies, kept })
            }
            None => None,
        }
    }

    /// Whether every one of the job's `sources` sources is accounted for and the `rows` rows of the outputs are all that
    /// was kept of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (self.sources_of().len() == sources && self.kept_of() == rows),
        out matches Some(next) ==> next.owner() == self.owner() && next.sources_of() == self.sources_of()
            && next.tallies_of() == self.tallies_of() && next.rows_of() == rows,
    ))]
    pub fn written(self, sources: usize, rows: u64) -> Option<Written<S>> {
        if self.sources.len() != sources || self.kept != rows { return None; }
        Some(Written { database: self.database, sources: self.sources, tallies: self.tallies, rows })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S> Written<S> {
    /// The account of a flush: `rows` rows of `source` were written, of the `frozen` it holds. A flush is granted no
    /// reason, so it leaves out no row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (rows == frozen),
        out matches Some(next) ==> next.owner() == database && next.sources_of() == Seq::<S>::empty().push(source)
            && next.rows_of() == frozen,
    ))]
    pub fn of_flush(database: DatabaseId, source: S, frozen: u64, rows: u64) -> Option<Self> {
        let tally = Tally {
            read: rows, split: 0, kept: rows, capped: 0, overwritten: 0, expired: 0, masked: 0, marked: 0,
            superseded: 0, dropped: 0,
        };
        match Accounted::none(database).settle(source, tally, Grants::none(), Some(frozen)) {
            Some(accounted) => accounted.written(1, rows),
            None => None,
        }
    }

    /// Whether the stored files record these rows, `recorded` in all, and their objects were claimed for this database.
    /// `claimed` is the database that the store's upload claims name, if it makes claims.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (recorded == Some(self.rows_of() as u64) && (claimed is None || claimed == Some(self.owner()))),
        out matches Some(kept) ==> kept.sources_of() == self.sources_of() && kept.tallies_of() == self.tallies_of(),
    ))]
    pub fn recorded(self, recorded: Option<u64>, claimed: Option<DatabaseId>) -> Option<KeptRows<S>> {
        let whole = match recorded { Some(rows) => rows == self.rows, None => false };
        let own = match claimed { Some(database) => database.same(self.database), None => true };
        if !whole || !own { return None; }
        Some(KeptRows { sources: self.sources, tallies: self.tallies })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S> KeptRows<S> {
    /// The sources that the publication may retire, and what became of the rows of each, in the same order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0@ == self.sources_of(), out.1@ == self.tallies_of()))]
    pub(crate) fn into_parts(self) -> (Vec<S>, Vec<Tally>) { (self.sources, self.tallies) }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: DatabaseId = DatabaseId([1; 16]);

    fn none() -> Accounted<u8> { Accounted::none(OWN) }

    #[test]
    fn an_untouched_tally_settles_only_an_empty_input_without_grants() {
        let tally = Tally::default();
        assert_eq!(none().settle(1, tally, Grants::none(), Some(1)), None);
        let empty = none().settle(1, tally, Grants::none(), Some(0)).unwrap();
        assert!(empty.written(1, 0).is_some());
        let one = tally.reading(1).keeping();
        assert!(none().settle(1, one, Grants::none(), Some(1)).unwrap().written(1, 1).is_some());
    }

    #[test]
    fn a_row_left_out_needs_its_own_grant() {
        type Case = (fn(&mut Tally), fn(&mut Grants));
        let cases: [Case; 7] = [
            (|tally| tally.capped = 1, |grants| grants.cap = true),
            (|tally| tally.overwritten = 1, |grants| grants.level_zero = true),
            (|tally| tally.expired = 1, |grants| grants.retry_floor = true),
            (|tally| tally.masked = 1, |grants| grants.mask = true),
            (|tally| tally.marked = 1, |grants| grants.marker = true),
            (|tally| tally.superseded = 1, |grants| grants.horizon = true),
            (|tally| tally.dropped = 1, |grants| grants.generation = true),
        ];
        for (index, (leave_out, _)) in cases.iter().enumerate() {
            let mut tally = Tally { read: 3, kept: 2, ..Tally::default() };
            leave_out(&mut tally);
            assert_eq!(none().settle(1, tally, Grants::default(), Some(3)), None);
            for (other, (_, grant)) in cases.iter().enumerate() {
                let mut grants = Grants::default();
                grant(&mut grants);
                assert_eq!(none().settle(1, tally, grants, Some(3)).is_some(), index == other, "{tally:?} under {grants:?}");
            }
        }
    }

    #[test]
    fn an_erase_excuses_no_missing_receipt() {
        let every = Grants::every();
        for tally in [
            Tally { masked: 1, ..Tally::default() }, Tally { marked: 1, ..Tally::default() }, Tally { dropped: 1, ..Tally::default() },
        ] {
            let tally = Tally { read: 3, kept: 2, ..tally };
            assert!(none().settle(1, tally, every, Some(3)).is_some());
            assert_eq!(none().settle(1, tally, every.of_receipts(), Some(3)), None);
        }
        let expired = Tally { read: 3, kept: 2, expired: 1, ..Tally::default() };
        assert!(none().settle(1, expired, every.of_receipts(), Some(3)).is_some());
    }

    #[test]
    fn a_lost_row_a_page_not_read_and_an_input_not_counted_are_refused() {
        let whole = Tally { read: 3, kept: 3, ..Tally::default() };
        let every = Grants::every();
        assert_eq!(none().settle(1, Tally { kept: 2, ..whole }, every, Some(3)), None, "a row lost for no reason");
        assert_eq!(none().settle(1, whole, every, Some(4)), None, "a page not read");
        let one = none().settle(1, whole, Grants::default(), Some(3)).unwrap();
        assert_eq!(one.written(2, 3), None, "an input not counted");
        let one = || none().settle(1, whole, Grants::default(), Some(3)).unwrap();
        assert_eq!(one().written(1, 2), None, "a row kept and not written");
        let written = || one().written(1, 3).unwrap();
        assert_eq!(written().recorded(Some(2), Some(OWN)), None, "a row written and not recorded");
        assert_eq!(written().recorded(None, Some(OWN)), None, "a file without a count");
        assert_eq!(written().recorded(Some(3), Some(DatabaseId([2; 16]))), None, "another database's objects");
        assert_eq!(written().recorded(Some(3), Some(OWN)).unwrap().into_parts().0, [1]);
    }

    #[test]
    fn a_record_closes_only_when_each_source_does_and_the_files_record_what_was_kept() {
        let whole = Tally { read: 5, split: 1, kept: 3, superseded: 2, expired: 1, ..Tally::default() };
        assert!(closes(&[whole, whole], 6));
        assert!(!closes(&[whole, whole], 5), "a kept row no file records");
        assert!(!closes(&[whole, Tally { superseded: 1, ..whole }], 6), "a row with no fate");
        assert!(!closes(&[Tally { read: 6, ..whole }, Tally { read: 4, ..whole }], 6), "one source cannot pay for another");
        assert!(closes(&[], 0) && !closes(&[], 1));
        let huge = Tally { read: u64::MAX, kept: u64::MAX, ..Tally::default() };
        assert!(!closes(&[huge, huge], u64::MAX - 1), "a sum past the range");
    }

    #[test]
    fn a_catalog_compares_its_own_count_and_its_own_reasons() {
        let tally = Tally { read: 5, kept: 3, capped: 2, ..Tally::default() };
        assert!(agrees(&tally, &Grants::every(), Some(5)));
        assert!(!agrees(&tally, &Grants::every(), Some(6)));
        assert!(!agrees(&tally, &Grants::every().and(Grants { cap: false, ..Grants::every() }), Some(5)));
    }

    #[test]
    fn a_flush_leaves_out_no_row() {
        assert_eq!(Written::of_flush(OWN, (2u64, 5u64), 4, 3), None);
        let kept = Written::of_flush(OWN, (2u64, 5u64), 4, 4).unwrap().recorded(Some(4), None).unwrap();
        assert_eq!(kept.into_parts().0, [(2, 5)]);
    }
}
