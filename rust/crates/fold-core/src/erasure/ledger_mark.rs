//! The newest entry of each erase ledger of a lineage chain and pure publication admission.
//!
//! Verus area `ledger_mark`.
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::mask_step::{newer, reaching};
use super::mask_step::{PublicationAdmission, admits, reaches};

/// One ledger of a mark: its issuer and its newest entry.
type Line = ([u8; 16], Option<u64>);

/// The newest entry of each erase ledger of a lineage chain, by issuer, ascending; `None` for a
/// ledger with no entry. Absent never defaults: callers construct a mark explicitly from observed
/// ledgers or [`Self::empty`] when a chain has no issuers.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct LedgerMark(pub Vec<([u8; 16], Option<u64>)>);

#[cfg(verus_keep_ghost)]
verus! {

/// What the first line of `issuer` says.
#[verifier::opaque]
pub open spec fn line(rows: Seq<([u8; 16], Option<u64>)>, issuer: [u8; 16]) -> Option<Option<u64>>
    decreases rows.len(),
{
    if rows.len() == 0 { None } else if rows[0].0 == issuer { Some(rows[0].1) } else { line(rows.skip(1), issuer) }
}

impl LedgerMark {
    /// The newest entry of `issuer` that the mark records.
    pub open spec fn at(self, issuer: [u8; 16]) -> Option<u64> {
        match line(self.0@, issuer) { Some(newest) => newest, None => None }
    }
}

pub open spec fn older(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) { (Some(x), Some(y)) => Some(if x <= y { x } else { y }), _ => None }
}

pub open spec fn names(list: Seq<[u8; 16]>, issuer: [u8; 16]) -> bool { exists|k: int| 0 <= k < list.len() && #[trigger] list[k] == issuer }

/// A line that is found stands in the list, and where none is found no line names the issuer.
proof fn a_line_stands(rows: Seq<([u8; 16], Option<u64>)>, issuer: [u8; 16])
    ensures match line(rows, issuer) {
        Some(newest) => exists|k: int| 0 <= k < rows.len() && #[trigger] rows[k] == (issuer, newest),
        None => forall|k: int| 0 <= k < rows.len() ==> (#[trigger] rows[k]).0 != issuer,
    },
    decreases rows.len(),
{
    reveal(line);
    if rows.len() > 0 {
        if rows[0].0 == issuer {
            assert(rows[0] == (issuer, rows[0].1));
        } else {
            let rest = rows.skip(1);
            a_line_stands(rest, issuer);
            match line(rest, issuer) {
                Some(newest) => {
                    let k = choose|k: int| 0 <= k < rest.len() && #[trigger] rest[k] == (issuer, newest);
                    assert(rows[k + 1] == rest[k]);
                }
                None => {
                    assert forall|k: int| 0 <= k < rows.len() implies (#[trigger] rows[k]).0 != issuer by {
                        if k > 0 { assert(rest[k - 1] == rows[k]); }
                    }
                }
            }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == older(a, b)))]
fn older_of(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => if x <= y { Some(x) } else { Some(y) },
        _ => None,
    }
}

/// Puts `issuer` into the ascending `list`, once.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    forall|other: [u8; 16]| #[trigger] names(final(list)@, other) == (names(old(list)@, other) || other == issuer),
))]
fn name_once(list: &mut Vec<[u8; 16]>, issuer: [u8; 16]) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= list@.len(), list@ == old(list)@,
        decreases list@.len() - at,
    ))]
    while at < list.len() {
        let held = list[at];
        if held == issuer {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(held =~= issuer);
                assert(list@[at as int] == issuer);
            }
            return;
        }
        if let Ordering::Greater = held.cmp(&issuer) { break; }
        at += 1;
    }
    list.insert(at, issuer);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (was, now) = (old(list)@, list@);
        assert(now == was.insert(at as int, issuer));
        assert(now[at as int] == issuer);
        assert forall|other: [u8; 16]| #[trigger] names(now, other) == (names(was, other) || other == issuer) by {
            if names(was, other) {
                let k = choose|k: int| 0 <= k < was.len() && #[trigger] was[k] == other;
                assert(now[if k < at { k } else { k + 1 }] == other);
            }
            if names(now, other) {
                let k = choose|k: int| 0 <= k < now.len() && #[trigger] now[k] == other;
                if k != at { assert(was[if k < at { k } else { k - 1 }] == other); }
            }
        }
    }
}

/// Puts the issuer of each line of `rows` into `list`.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    forall|issuer: [u8; 16]| names(old(list)@, issuer) ==> #[trigger] names(final(list)@, issuer),
    forall|k: int| 0 <= k < rows@.len() ==> names(final(list)@, (#[trigger] rows@[k]).0),
))]
fn name_all(list: &mut Vec<[u8; 16]>, rows: &[Line]) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(),
            forall|issuer: [u8; 16]| names(old(list)@, issuer) ==> #[trigger] names(list@, issuer),
            forall|k: int| 0 <= k < at ==> names(list@, (#[trigger] rows@[k]).0),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        name_once(list, rows[at].0);
        at += 1;
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LedgerMark {
    /// A mark covering no issuers (only for empty/unplanned chains).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|issuer: [u8; 16]| #[trigger] out.at(issuer) is None))]
    pub fn empty() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(line); }
        Self(Vec::new())
    }

    /// An issuer in the plan can justify a patch only if its ledger actually has an entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (exists|k: int| 0 <= k < self.0@.len() && (#[trigger] self.0@[k]).1 is Some),
        !out ==> (forall|issuer: [u8; 16]| #[trigger] self.at(issuer) is None),
    ))]
    pub fn has_erase(&self) -> bool {
        let mut pos = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                pos <= self.0@.len(),
                forall|k: int| 0 <= k < pos ==> (#[trigger] self.0@[k]).1 is None,
            decreases self.0@.len() - pos,
        ))]
        while pos < self.0.len() {
            if self.0[pos].1.is_some() { return true; }
            pos += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|issuer: [u8; 16]| #[trigger] self.at(issuer) is None by {
                a_line_stands(self.0@, issuer);
                if let Some(newest) = line(self.0@, issuer) {
                    let k = choose|k: int| 0 <= k < self.0@.len() && #[trigger] self.0@[k] == (issuer, newest);
                    assert(self.0@[k].1 is None);
                }
            }
        }
        false
    }

    /// The recorded state of `issuer` in this mark: `None` when `issuer` is absent from the mark,
    /// `Some(newest)` when `issuer` is present (with `None` meaning no entry at that point).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == line(self.0@, issuer)))]
    pub fn entry(&self, issuer: [u8; 16]) -> Option<Option<u64>> {
        let mut at = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.0@.skip(0) =~= self.0@); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant at <= self.0@.len(), line(self.0@, issuer) == line(self.0@.skip(at as int), issuer),
            decreases self.0@.len() - at,
        ))]
        while at < self.0.len() {
            let (db, newest) = self.0[at];
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal(line);
                assert(self.0@.skip(at as int)[0] == self.0@[at as int]);
                assert(self.0@.skip(at as int).skip(1) =~= self.0@.skip(at as int + 1));
            }
            if db == issuer {
                #[cfg(verus_keep_ghost)]
                proof! { assert(db =~= issuer); }
                return Some(newest);
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(line(self.0@.skip(at as int), issuer) is None) by { reveal(line); } }
        None
    }

    /// The newest entry of `issuer`'s ledger this mark records; `None` where the ledger had none or
    /// the mark names no such issuer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at(issuer)))]
    pub fn newest(&self, issuer: [u8; 16]) -> Option<u64> {
        match self.entry(issuer) {
            Some(newest) => newest,
            None => None,
        }
    }

    /// Whether this mark reaches every entry that `applied` records, ledger by ledger. A ledger that this mark does not name
    /// reaches none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (forall|k: int| 0 <= k < applied.0@.len() ==> reaching(self.at(applied.0@[k].0), (#[trigger] applied.0@[k]).1)),
    ))]
    pub fn covers(&self, applied: &Self) -> bool {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= applied.0@.len(),
                forall|k: int| 0 <= k < at ==> reaching(self.at(applied.0@[k].0), (#[trigger] applied.0@[k]).1),
            decreases applied.0@.len() - at,
        ))]
        while at < applied.0.len() {
            let (issuer, newest) = applied.0[at];
            if !reaches(self.newest(issuer), newest) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(applied.0@[at as int] == (issuer, newest)); }
                return false;
            }
            at += 1;
        }
        true
    }

    /// The older of two marks, ledger by ledger: what a root holding versions masked under either
    /// was masked under.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|issuer: [u8; 16]| #[trigger] out.at(issuer) == older(self.at(issuer), other.at(issuer)),
    ))]
    pub fn earliest(&self, other: &Self) -> Self {
        let mut issuers = Vec::new();
        name_all(&mut issuers, self.0.as_slice());
        name_all(&mut issuers, other.0.as_slice());
        let mut lines: Vec<Line> = Vec::with_capacity(issuers.len());
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= issuers@.len(), lines@.len() == at,
                forall|k: int| 0 <= k < at ==> #[trigger] lines@[k]
                    == (issuers@[k], older(self.at(issuers@[k]), other.at(issuers@[k]))),
            decreases issuers@.len() - at,
        ))]
        while at < issuers.len() {
            let issuer = issuers[at];
            lines.push((issuer, older_of(self.newest(issuer), other.newest(issuer))));
            at += 1;
        }
        let out = Self(lines);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|issuer: [u8; 16]| #[trigger] out.at(issuer) == older(self.at(issuer), other.at(issuer)) by {
                a_line_stands(out.0@, issuer);
                a_line_stands(self.0@, issuer);
                a_line_stands(other.0@, issuer);
                if self.at(issuer) is Some {
                    let k = choose|k: int| 0 <= k < self.0@.len() && #[trigger] self.0@[k] == (issuer, self.at(issuer));
                    assert(names(issuers@, self.0@[k].0));
                    let j = choose|j: int| 0 <= j < issuers@.len() && #[trigger] issuers@[j] == issuer;
                    assert(out.0@[j].0 == issuer);
                }
            }
        }
        out
    }
}

/// Pure admission decision for a rewrite publication planned under `planned` against the current
/// chain mark `current`. Any issuer in `current` whose newest entry advanced past `planned` (or
/// any issuer carrying an entry that `planned` did not record) overtakes the publication. An issuer
/// of `current` that `planned` records past what counts now refuses it too: the job removed rows for
/// an erase that no read applies.
///
/// A ledger that `planned` names and `current` does not is not asked about: both are taken of the ledgers of one chain,
/// and a chain loses none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admit <==> forall|k: int| 0 <= k < current.0@.len() ==> planned.at(current.0@[k].0) == (#[trigger] current.0@[k]).1,
    out is Overtaken ==> exists|k: int| 0 <= k < current.0@.len()
        && newer((#[trigger] current.0@[k]).1, planned.at(current.0@[k].0)),
    out is Uncounted ==> exists|k: int| 0 <= k < current.0@.len()
        && (#[trigger] current.0@[k]).1 != planned.at(current.0@[k].0) && !newer(current.0@[k].1, planned.at(current.0@[k].0)),
))]
pub fn admit_publication(planned: &LedgerMark, current: &LedgerMark) -> PublicationAdmission {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= current.0@.len(),
            forall|k: int| 0 <= k < at ==> planned.at(current.0@[k].0) == (#[trigger] current.0@[k]).1,
        decreases current.0@.len() - at,
    ))]
    while at < current.0.len() {
        let (issuer, newest) = current.0[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(current.0@[at as int] == (issuer, newest)); }
        match admits(planned.newest(issuer), newest) {
            PublicationAdmission::Admit => {}
            PublicationAdmission::Overtaken => return PublicationAdmission::Overtaken,
            PublicationAdmission::Uncounted => return PublicationAdmission::Uncounted,
        }
        at += 1;
    }
    PublicationAdmission::Admit
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_named_ledger_needs_an_entry_and_zero_counts() {
        let (a, b) = ([1u8; 16], [2u8; 16]);
        assert!(!LedgerMark::empty().has_erase());
        assert!(!LedgerMark(vec![(a, None), (b, None)]).has_erase());
        assert!(LedgerMark(vec![(a, None), (b, Some(0))]).has_erase());
        assert!(LedgerMark(vec![(a, Some(u64::MAX)), (b, None)]).has_erase());
    }

    #[test]
    fn a_mark_covers_another_only_when_it_reaches_every_ledger_of_it() {
        let (a, b) = ([1u8; 16], [2u8; 16]);
        let applied = LedgerMark(vec![(a, Some(5)), (b, None)]);
        assert!(applied.covers(&applied));
        assert!(LedgerMark(vec![(a, Some(6)), (b, Some(1))]).covers(&applied));
        assert!(!LedgerMark(vec![(a, Some(4)), (b, Some(9))]).covers(&applied));
        assert!(!LedgerMark(vec![(a, None), (b, None)]).covers(&applied));
        assert!(!LedgerMark(vec![(b, Some(9))]).covers(&applied), "a ledger that was not read reaches nothing");
        assert!(LedgerMark::empty().covers(&LedgerMark(vec![(a, None)])));
    }

    #[test]
    fn admit_publication_admits_only_a_job_that_applied_exactly_what_counts() {
        let a = [1u8; 16];
        let b = [2u8; 16];
        let planned = LedgerMark(vec![(a, Some(5)), (b, None)]);

        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(5)), (b, None)])), PublicationAdmission::Admit);
        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(4)), (b, None)])), PublicationAdmission::Uncounted);
        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(6)), (b, None)])), PublicationAdmission::Overtaken);
        assert_eq!(admit_publication(&planned, &LedgerMark(vec![(a, Some(5)), (b, Some(1))])), PublicationAdmission::Overtaken);
        assert_eq!(admit_publication(&LedgerMark::empty(), &LedgerMark(vec![(a, Some(1))])), PublicationAdmission::Overtaken);
    }

    #[test]
    fn the_older_mark_names_every_ledger_once_in_order() {
        let (a, b, c) = ([1u8; 16], [2u8; 16], [3u8; 16]);
        let (left, right) = (LedgerMark(vec![(a, Some(5)), (c, Some(2))]), LedgerMark(vec![(a, Some(4)), (b, Some(9)), (c, Some(7))]));
        assert_eq!(left.earliest(&right), LedgerMark(vec![(a, Some(4)), (b, None), (c, Some(2))]));
        assert_eq!(right.earliest(&left), left.earliest(&right));
    }
}
