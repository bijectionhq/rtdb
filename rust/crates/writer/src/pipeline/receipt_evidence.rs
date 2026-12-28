#![allow(unexpected_cfgs)]

//! The evidence a recorded receipt answers with, and the receipt that waits for it.
//!
//! A receipt read from the applied prefix is the log's receipt only while no other row can undo, redact or lapse it
//! unseen. [`ReceiptsNow`] says so for one applied position, on one of three grounds, and [`Recorded`] opens only with
//! the evidence of the position it was read at. The numbers are read at an async boundary, in `replay.rs` and `fresh.rs`,
//! which say what each of them is. Verus area `receipt_evidence` proves the contracts here. Link area
//! `receipt_evidence` binds the three guards to Lean `RTDB.System.Multi.SuccessionTokens`, whose `evidence_answer` says
//! what the evidence gives.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::coord::Lsn;
use rtdb_log::{ends::FreshEnd, seat::{HeadOwnedNow, NoneOwedNow}};
use rtdb_storage_encoding::coord::DatabaseId;

use super::{fresh::ReadThrough, seat::ServesNow};

/// Whether a prefix applied through `applied` holds a log read to its end at `end`: Lean `SuccessionTokens.readsLog`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (end <= applied)))]
// lean-link: receipt_evidence = RTDB.System.Multi.SuccessionTokens.readsLog
fn reads_log(end: u64, applied: u64) -> bool { end <= applied }

/// Whether a register that settles the database at `through` settles this prefix: Lean `SuccessionTokens.readsSettled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through == applied)))]
// lean-link: receipt_evidence = RTDB.System.Multi.SuccessionTokens.readsSettled
fn reads_settled(through: u64, applied: u64) -> bool { through == applied }

/// Whether the owner of the head may answer: it `serves`, so what it has not applied is its open burst, or its seat owes
/// no row above the prefix (`covered`). Lean `SuccessionTokens.readsOwned`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owner && (serves || covered))))]
// lean-link: receipt_evidence = RTDB.System.Multi.SuccessionTokens.readsOwned
fn reads_owned(owner: bool, serves: bool, covered: bool) -> bool { owner && (serves || covered) }

/// One database's log applied through one position: what a receipt was read from, and what the evidence is about.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Prefix {
    pub(super) database: DatabaseId,
    pub(super) applied: Lsn,
}

/// Evidence that a receipt in its prefix is the one the log gives. Only this file forms it. It is perishable
/// (`dev/architecture/evidence.md`).
///
/// It is true at the moment it was taken: when the lease was judged, or when the register or the log's end was read. It
/// is not a lease, and nothing extends it. A request takes it after it arrived, so an answer it opens was the log's answer
/// at a moment between the request and its reply, which is all a retry asks. No request may use the evidence another one
/// took: it is not `Clone`, and its holders ([`crate::opener::ReceiptDirectory`], the retries that joined one group) live
/// for the requests they opened it for. What is checked again at use is the prefix ([`Recorded::open`]), so evidence taken
/// before the writer applied more opens nothing read after. A writer that sees its fence before it replies also withholds
/// the answer (`Origin::send_live`).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct ReceiptsNow {
    prefix: Prefix,
}

/// A receipt read from its prefix. It answers a caller only with the evidence of that prefix.
pub(crate) struct Recorded<T> {
    prefix: Prefix,
    receipt: T,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl ReceiptsNow {
        pub(super) closed spec fn prefix(self) -> Prefix { self.prefix }
    }

    impl<T> Recorded<T> {
        pub(super) closed spec fn prefix(self) -> Prefix { self.prefix }
        pub(super) closed spec fn held(self) -> T { self.receipt }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Prefix {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.database == database, out.applied == applied))]
    pub(super) fn of(database: DatabaseId, applied: Lsn) -> Self { Self { database, applied } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReceiptsNow {
    /// A round answered `end` on a segment no successor had fenced, and the prefix holds that log to its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (end.owner() == prefix.database && end.at() <= prefix.applied.0),
            out matches Some(current) ==> current.prefix() == prefix,
    ))]
    pub(super) fn of_log(end: &FreshEnd, prefix: Prefix) -> Option<Self> {
        if end.database().same(prefix.database) && reads_log(end.head(), prefix.applied.0) { Some(Self { prefix }) } else { None }
    }

    /// The read was confirmed at the head of its log, and the prefix holds that head.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (read.owner() == prefix.database && read.at() <= prefix.applied.0),
            out matches Some(current) ==> current.prefix() == prefix,
    ))]
    pub(super) fn of_read(read: &ReadThrough, prefix: Prefix) -> Option<Self> {
        if read.held_by(prefix.database, prefix.applied.0) { Some(Self { prefix }) } else { None }
    }

    /// The register settles the database at `through`, and the prefix is the one it settles.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (through == prefix.applied),
            out matches Some(current) ==> current.prefix() == prefix,
    ))]
    pub(super) fn of_settled(through: Lsn, prefix: Prefix) -> Option<Self> {
        if reads_settled(through.0, prefix.applied.0) { Some(Self { prefix }) } else { None }
    }

    /// The lease or the register showed that the prefix's database is this seat's (`head`), and a writer serves that
    /// database now (`serves`, lent by the seat's mode) or the seat gave its word that it owes no row above the prefix
    /// (`owed`). No segment is compared: the writer's token names the one its round answered on, and the seat can roll off it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (head.owner_of() == prefix.database && ((match serves {
                Some(now) => now.owner() == prefix.database,
                None => false,
            }) || (match owed {
                Some(word) => word.owner() == prefix.database && word.above() <= prefix.applied.0,
                None => false,
            }))),
            out matches Some(current) ==> current.prefix() == prefix,
    ))]
    pub(super) fn of_owner(
        head: &HeadOwnedNow, serves: Option<&ServesNow<'_>>, owed: Option<&NoneOwedNow>, prefix: Prefix,
    ) -> Option<Self> {
        let serves = match serves {
            Some(now) => now.is_of(prefix.database),
            None => false,
        };
        let covered = match owed {
            Some(word) => word.within(prefix.database, prefix.applied.0),
            None => false,
        };
        if reads_owned(head.is_of(prefix.database), serves, covered) { Some(Self { prefix }) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Recorded<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.prefix() == prefix, out.held() == receipt))]
    pub(super) fn at(prefix: Prefix, receipt: T) -> Self { Self { prefix, receipt } }

    /// The receipt, if `current` is the evidence of the prefix it was read from: the same database at the same position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (self.prefix() == current.prefix()),
            out matches Some(receipt) ==> receipt == self.held(),
    ))]
    pub(super) fn open(self, current: &ReceiptsNow) -> Option<T> {
        if self.prefix.database.same(current.prefix.database) && self.prefix.applied.0 == current.prefix.applied.0 {
            Some(self.receipt)
        } else {
            None
        }
    }
}

#[test]
fn a_receipt_opens_only_with_the_evidence_of_its_own_prefix() {
    let prefix = |database, applied| Prefix::of(DatabaseId([database; 16]), Lsn(applied));
    let at = prefix(1, 7);
    assert!(ReceiptsNow::of_settled(Lsn(8), at).is_none());
    let current = ReceiptsNow::of_settled(Lsn(7), at).unwrap();
    let later = ReceiptsNow::of_settled(Lsn(8), prefix(1, 8)).unwrap();
    let other = ReceiptsNow::of_settled(Lsn(7), prefix(2, 7)).unwrap();
    assert_eq!(Recorded::at(at, "receipt").open(&current), Some("receipt"));
    assert_eq!(Recorded::at(at, "receipt").open(&later), None);
    assert_eq!(Recorded::at(at, "receipt").open(&other), None, "another database at the same position");
}
