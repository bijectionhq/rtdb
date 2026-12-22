#![allow(unexpected_cfgs)]

//! The evidence a recorded receipt answers with, and the receipt that waits for it.
//!
//! A receipt read from the applied prefix is the log's receipt only while no other row can undo, redact or lapse it
//! unseen. [`CurrentReceipts`] says so for one applied position, on one of three grounds, and [`Recorded`] opens only with
//! the evidence of the position it was read at. The numbers are read at an async boundary, in `replay.rs` and `fresh.rs`,
//! which say what each of them is. Verus area `receipt_evidence` proves the contracts here. Link area
//! `receipt_evidence` binds the three guards to Lean `RTDB.System.Multi.SuccessionTokens`, whose `evidence_answer` says
//! what the evidence gives.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a prefix applied through `applied` holds a log read to its end at `end`: Lean `SuccessionTokens.readsLog`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (end <= applied)))]
fn reads_log(end: u64, applied: u64) -> bool { end <= applied }

/// Whether a register that settles the database at `through` settles this prefix: Lean `SuccessionTokens.readsSettled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through == applied)))]
fn reads_settled(through: u64, applied: u64) -> bool { through == applied }

/// Whether the owner of the head may answer: it `serves`, so what it has not applied is its open burst, or its seat owes
/// no row above the prefix (`covered`). Lean `SuccessionTokens.readsOwned`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owner && (serves || covered))))]
fn reads_owned(owner: bool, serves: bool, covered: bool) -> bool { owner && (serves || covered) }

/// Evidence that a receipt in the prefix applied through its position is the one the log gives. Only this file forms it.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(crate) struct CurrentReceipts {
    applied: u64,
}

/// A receipt read from the prefix applied through its position. It answers a caller only with the evidence of that
/// position.
pub(crate) struct Recorded<T> {
    applied: u64,
    receipt: T,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl CurrentReceipts {
        pub(super) closed spec fn position(self) -> u64 { self.applied }
    }

    impl<T> Recorded<T> {
        pub(super) closed spec fn position(self) -> u64 { self.applied }
        pub(super) closed spec fn held(self) -> T { self.receipt }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CurrentReceipts {
    /// The log was read to its end at `end`, on a segment no successor had fenced, and the prefix holds it all.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (end <= applied),
            out matches Some(current) ==> current.position() == applied,
    ))]
    pub(super) fn of_log(end: u64, applied: u64) -> Option<Self> {
        if reads_log(end, applied) { Some(Self { applied }) } else { None }
    }

    /// The register settles the database at `through`, and the prefix is the one it settles.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (through == applied),
            out matches Some(current) ==> current.position() == applied,
    ))]
    pub(super) fn of_settled(through: u64, applied: u64) -> Option<Self> {
        if reads_settled(through, applied) { Some(Self { applied }) } else { None }
    }

    /// The lease or the register names this seat, and it serves or owes no row above the prefix.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (owner && (serves || covered)),
            out matches Some(current) ==> current.position() == applied,
    ))]
    pub(super) fn of_owner(owner: bool, serves: bool, covered: bool, applied: u64) -> Option<Self> {
        if reads_owned(owner, serves, covered) { Some(Self { applied }) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Recorded<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.position() == applied, out.held() == receipt))]
    pub(super) fn at(applied: u64, receipt: T) -> Self { Self { applied, receipt } }

    /// The receipt, if `current` is the evidence of the prefix it was read from.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (self.position() == current.position()),
            out matches Some(receipt) ==> receipt == self.held(),
    ))]
    pub(super) fn open(self, current: &CurrentReceipts) -> Option<T> {
        if self.applied == current.applied { Some(self.receipt) } else { None }
    }
}

#[test]
fn a_receipt_opens_only_with_the_evidence_of_its_own_prefix() {
    assert!(CurrentReceipts::of_log(8, 7).is_none());
    assert!(CurrentReceipts::of_settled(8, 7).is_none());
    assert!(CurrentReceipts::of_owner(false, true, true, 7).is_none());
    assert!(CurrentReceipts::of_owner(true, false, false, 7).is_none());
    let serving = CurrentReceipts::of_owner(true, true, false, 7).unwrap();
    let settled = CurrentReceipts::of_owner(true, false, true, 8).unwrap();
    assert_eq!(Recorded::at(7, "receipt").open(&serving), Some("receipt"));
    assert_eq!(Recorded::at(7, "receipt").open(&settled), None);
}
