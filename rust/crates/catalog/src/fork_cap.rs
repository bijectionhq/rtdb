//! The cut a fork or a restore puts on the files it inherits, and what the caps of one file say together.
//!
//! A file can lie under the caps of several births. [`ForkCap::tightest`] answers one cap that admits exactly the rows
//! every one of them admits. The tables that a restore leaves as they are (`rtdb_storage_encoding::id::survives_restore`) take
//! [`ForkCap::surviving`] instead: a birth hides one of their rows only where its source had not recorded it at the cut.
//! [`ForkCap::of_file`] is the one choice between the two.
//! `verification/verus/decided_once` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A fork at a cut below its basis root (or at a bitemporal `(valid_time, system_time)` coordinate): the events of
/// every file the catalog admitted at or before `at`, the root's position, are visible only at or below the cut's
/// `(system_time, position)` in the parent's log and within `valid_time` when present.
/// A file the database id admitted later is its own and uncapped; its compaction applies the cap while reading the
/// capped inputs, so an output is never capped.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct ForkCap {
    /// The basis root's log position for a fork, or the `Restored` record's version for a restore. It is compared with
    /// versions (file admissions, `ForkMaterialized`), so it stays untyped until a split stream gives a fork's cap the
    /// root's frontier (engine audit A10); at one aligned stream they are equal.
    pub at: u64,
    /// The version of the cut, in the parent's line (engine audit A10).
    pub position: u64,
    pub system_time: Timestamp,
    /// Optional valid-time upper bound (inclusive) for bitemporal forks: inherited parent events whose valid interval
    /// lies strictly after `valid_time` are hidden, and straddling intervals are clipped to `[MIN, valid_time]`.
    pub valid_time: Option<Timestamp>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl ForkCap {
    /// The row recorded at `(time, position)` lies at or below the cut.
    pub open spec fn admits(self, time: Timestamp, position: u64) -> bool {
        time.0 < self.system_time.0 || (time.0 == self.system_time.0 && position <= self.position)
    }

    /// The valid time `at` lies within the cap.
    pub open spec fn reaches(self, at: int) -> bool {
        match self.valid_time { Some(limit) => at <= limit.0, None => true }
    }

    /// The valid time that is left of a row recorded at `(time, position)` and valid in `[lower, upper)`.
    pub open spec fn left(self, erase: bool, time: Timestamp, position: u64, lower: i64, upper: i64) -> Option<(i64, i64)> {
        if erase { Some((lower, upper)) } else if !self.admits(time, position) { None } else { self.clipped(lower, upper) }
    }

    pub open spec fn clipped(self, lower: i64, upper: i64) -> Option<(i64, i64)> {
        match self.valid_time {
            None => Some((lower, upper)),
            Some(limit) => {
                let end = if limit.0 == i64::MAX { i64::MAX } else { (limit.0 + 1) as i64 };
                let end = if upper < end { upper } else { end };
                if lower < end { Some((lower, end)) } else { None }
            }
        }
    }
}

/// Over a line whose times never go back, a cap made at one of its versions admits exactly the rows at or below that
/// version. So the newest batch row that a capped file shows at or below `through` is the newest one at or below
/// [`ForkCap::last_version`] of `through`.
pub proof fn admits_its_prefix(cap: ForkCap, times: spec_fn(u64) -> Timestamp, position: u64)
    requires
        forall|at: u64| at <= cap.position ==> (#[trigger] times(at)).0 <= cap.system_time.0,
        forall|at: u64| at > cap.position ==> (#[trigger] times(at)).0 >= cap.system_time.0,
    ensures
        cap.admits(times(position), position) <==> position <= cap.position,
{
}

/// Over such a line, a merge keeps no row that a restore back to the cut undid: whatever its valid time, a row above the
/// cut has nothing left ([`ForkCap::leaves`]). It is what lets an erase by unit search only the files that a cap still
/// covers (`RTDB.Erase.UndoneRows`, premise `merged`). An erase is no such row.
pub proof fn an_undone_row_is_left_out(cap: ForkCap, times: spec_fn(u64) -> Timestamp, position: u64, lower: i64, upper: i64)
    requires
        forall|at: u64| at <= cap.position ==> (#[trigger] times(at)).0 <= cap.system_time.0,
        forall|at: u64| at > cap.position ==> (#[trigger] times(at)).0 >= cap.system_time.0,
        position > cap.position,
    ensures
        cap.left(false, times(position), position, lower, upper) is None,
{
    admits_its_prefix(cap, times, position);
}

/// Every one of the first `n` caps that holds a file admitted at `capped_at` admits the row.
#[verifier::opaque]
pub open spec fn admitted(caps: Seq<ForkCap>, n: int, capped_at: u64, time: Timestamp, position: u64) -> bool
    decreases n,
{
    n <= 0 || (admitted(caps, n - 1, capped_at, time, position)
        && (capped_at <= caps[n - 1].at ==> caps[n - 1].admits(time, position)))
}

#[verifier::opaque]
pub open spec fn reached(caps: Seq<ForkCap>, n: int, capped_at: u64, at: int) -> bool
    decreases n,
{
    n <= 0 || (reached(caps, n - 1, capped_at, at) && (capped_at <= caps[n - 1].at ==> caps[n - 1].reaches(at)))
}

/// None of the first `n` caps holds a file admitted at `capped_at`. Each of them is older than the file, and the
/// compaction that wrote the file applied it.
pub open spec fn applied(caps: Seq<ForkCap>, n: int, capped_at: u64) -> bool {
    forall|i: int| 0 <= i < n ==> (#[trigger] caps[i]).at < capped_at
}

/// `found` stands for the first `n` caps.
pub open spec fn stands(found: Option<ForkCap>, caps: Seq<ForkCap>, n: int, capped_at: u64) -> bool {
    match found {
        None => {
            &&& forall|time: Timestamp, position: u64| #[trigger] admitted(caps, n, capped_at, time, position)
            &&& forall|at: int| #[trigger] reached(caps, n, capped_at, at)
        }
        Some(cap) => {
            &&& forall|time: Timestamp, position: u64| #[trigger] admitted(caps, n, capped_at, time, position)
                <==> cap.admits(time, position)
            &&& forall|at: int| #[trigger] reached(caps, n, capped_at, at) <==> cap.reaches(at)
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkCap {
    /// Whether the row recorded at `(time, position)` lies at or below the cut. A row without a position is judged by its
    /// time alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.admits(time, match position { Some(at) => at, None => 0 }),
    ))]
    pub fn includes(self, time: Timestamp, position: Option<u64>) -> bool {
        let position = position.unwrap_or(0);
        time.0 < self.system_time.0 || (time.0 == self.system_time.0 && position <= self.position)
    }

    /// The last version at or below `through` whose rows the cut holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <= through,
        forall|at: u64| at <= through ==> (#[trigger] self.admits(self.system_time, at) <==> at <= out),
    ))]
    pub fn last_version(self, through: u64) -> u64 {
        if through <= self.position { through } else { self.position }
    }

    /// What the valid-time bound leaves of `[lower, upper)`, or `None` where it leaves nothing. An upper bound at the last
    /// timestamp stands for no end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.clipped(lower, upper),
        self.valid_time is None ==> out == Some((lower, upper)),
        out matches Some(kept) ==> forall|at: int| (kept.0 <= at && at < kept.1)
            <==> (lower <= at && at < upper && #[trigger] self.reaches(at)),
        out is None ==> forall|at: int| lower <= at && at < upper ==> !#[trigger] self.reaches(at),
        out matches Some(kept) ==> self.valid_time is Some ==> kept.0 < kept.1,
    ))]
    pub fn clip(self, lower: i64, upper: i64) -> Option<(i64, i64)> {
        match self.valid_time {
            None => Some((lower, upper)),
            Some(limit) => {
                let end = if limit.0 == i64::MAX { i64::MAX } else { limit.0 + 1 };
                let end = if upper < end { upper } else { end };
                if lower < end { Some((lower, end)) } else { None }
            }
        }
    }

    /// What the cap leaves of the valid time `[lower, upper)` of a row recorded at `(time, position)`, or `None` where the
    /// cap hides the row. An erase stays whole: it applies through a fork and a restore. A row without a position is judged
    /// by its time alone, so one recorded in the instant of the cut counts as below it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.left(erase, time, match position { Some(at) => at, None => 0 }, lower, upper),
    ))]
    pub fn leaves(self, erase: bool, time: Timestamp, position: Option<u64>, lower: i64, upper: i64) -> Option<(i64, i64)> {
        if erase {
            Some((lower, upper))
        } else if self.includes(time, position) {
            self.clip(lower, upper)
        } else {
            None
        }
    }

    /// The cap that admits what both admit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|time: Timestamp, position: u64| #[trigger] out.admits(time, position)
            <==> self.admits(time, position) && other.admits(time, position),
        forall|at: int| #[trigger] out.reaches(at) <==> self.reaches(at) && other.reaches(at),
    ))]
    fn within(self, other: ForkCap) -> ForkCap {
        let earlier = other.system_time.0 < self.system_time.0
            || (other.system_time.0 == self.system_time.0 && other.position < self.position);
        let system = if earlier { other } else { self };
        let valid_time = match (self.valid_time, other.valid_time) {
            (Some(a), Some(b)) => if b.0 < a.0 { Some(b) } else { Some(a) },
            (Some(a), None) => Some(a),
            (None, b) => b,
        };
        ForkCap { at: system.at, position: system.position, system_time: system.system_time, valid_time }
    }

    /// The one cap that stands for every cap of `caps` over a file admitted at `capped_at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        stands(out, caps@, caps@.len() as int, capped_at),
        out is None <==> applied(caps@, caps@.len() as int, capped_at),
    ))]
    pub fn tightest(caps: &[ForkCap], capped_at: u64) -> Option<ForkCap> {
        let mut found: Option<ForkCap> = None;
        let mut i = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(stands(None, caps@, 0, capped_at)) by {
                reveal(admitted);
                reveal(reached);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= caps@.len(),
                stands(found, caps@, i as int, capped_at),
                found is None <==> applied(caps@, i as int, capped_at),
            decreases caps@.len() - i,
        ))]
        while i < caps.len() {
            let cap = caps[i];
            if capped_at <= cap.at {
                found = Some(match found { Some(held) => held.within(cap), None => cap });
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(caps@[i as int] == cap);
                assert(applied(caps@, i + 1, capped_at) == (applied(caps@, i as int, capped_at) && cap.at < capped_at));
                assert forall|time: Timestamp, position: u64|
                    #[trigger] admitted(caps@, i + 1, capped_at, time, position)
                        <==> (found matches Some(c) ==> c.admits(time, position)) by {
                    reveal(admitted);
                    assert(admitted(caps@, i + 1, capped_at, time, position) == (
                        admitted(caps@, i as int, capped_at, time, position)
                            && (capped_at <= caps@[i as int].at ==> caps@[i as int].admits(time, position))
                    ));
                }
                assert forall|at: int|
                    #[trigger] reached(caps@, i + 1, capped_at, at)
                        <==> (found matches Some(c) ==> c.reaches(at)) by {
                    reveal(reached);
                    assert(reached(caps@, i + 1, capped_at, at) == (
                        reached(caps@, i as int, capped_at, at)
                            && (capped_at <= caps@[i as int].at ==> caps@[i as int].reaches(at))
                    ));
                }
            }
            i += 1;
        }
        found
    }

    /// What the births `caps` leave of a file admitted at `capped_at` of a table that survives a restore: each row recorded
    /// at or below their cuts, whole. A valid-time cap bounds the rows of applications. A receipt cut at one would stop
    /// answering for its key once that time passed, and the child would decide the key again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(cap) ==> cap.valid_time is None,
        out is None <==> applied(caps@, caps@.len() as int, capped_at),
        forall|time: Timestamp, position: u64| #[trigger] admitted(caps@, caps@.len() as int, capped_at, time, position)
            <==> (out matches Some(cap) ==> cap.admits(time, position)),
    ))]
    pub fn surviving(caps: &[ForkCap], capped_at: u64) -> Option<ForkCap> {
        match Self::tightest(caps, capped_at) {
            Some(cap) => Some(ForkCap {
                at: cap.at, position: cap.position, system_time: cap.system_time, valid_time: None,
            }),
            None => None,
        }
    }

    /// The cap of a file admitted at `capped_at`, where `caps` are all the caps of its database, of restores and births, and
    /// `births` those of the births. `survives` says that a restore leaves the rows of the file's table as they are
    /// (`rtdb_storage_encoding::id::survives_restore`): then no cap of a restore has a say.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        survives ==> (out matches Some(cap) ==> cap.valid_time is None),
        survives ==> forall|time: Timestamp, position: u64|
            #[trigger] admitted(births@, births@.len() as int, capped_at, time, position)
                <==> (out matches Some(cap) ==> cap.admits(time, position)),
        !survives ==> stands(out, caps@, caps@.len() as int, capped_at),
        out is None <==> applied(
            if survives { births@ } else { caps@ }, if survives { births@.len() as int } else { caps@.len() as int }, capped_at,
        ),
    ))]
    pub fn of_file(caps: &[ForkCap], births: &[ForkCap], survives: bool, capped_at: u64) -> Option<ForkCap> {
        if survives { Self::surviving(births, capped_at) } else { Self::tightest(caps, capped_at) }
    }
}
