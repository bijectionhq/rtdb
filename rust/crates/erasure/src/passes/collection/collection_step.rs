//! What a pass still has to read, what holds a record back, and which deadline comes first.
//!
//! `verification/verus/w16_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the floor of a parked log goes up to `candidate`. A floor never goes down.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> candidate <= held))]
pub(super) fn raises_floor(candidate: u64, held: u64) -> bool { candidate > held }

/// Whether some of the `wanted` objects are not `answered` yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> wanted <= answered))]
pub(super) fn still_seeks(answered: usize, wanted: usize) -> bool { answered < wanted }

/// Whether the walk of a catalog goes on. It is for the names that it `collects`, and else only until it `found` its object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !collects && found))]
pub(super) fn walks_on(collects: bool, found: bool) -> bool { collects || !found }

/// Whether the one that is held is another. Where none is held, nothing competes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same is None ==> !out,
        same is Some ==> out == !(same->0),
))]
pub(super) fn competes(same: Option<bool>) -> bool {
    match same { Some(same) => !same, None => false }
}

/// Whether an object is shipped to the recovery copy: neither the last recovery point holds it nor this pass saw its copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held || seen))]
pub(super) fn needs_copy(held: bool, seen: bool) -> bool { !held && !seen }

/// Whether an upload was never stored: the object is a sealed unit without a stored seal, and a claim on it names a keyring.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !unit || sealed || !ringed))]
pub(super) fn is_unstored_upload(unit: bool, sealed: bool, ringed: bool) -> bool { unit && !sealed && ringed }

/// Whether the swaps of an erase claim until `expires` are still to be closed. A claim without a lease stores zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> expires == 0 || closed))]
pub(super) fn awaits_close(expires: u64, closed: bool) -> bool { expires > 0 && !closed }

/// Whether `deadline` has certainly passed. No witnessed time proves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lower is None ==> !out,
        lower is Some ==> (!out <==> lower->0 <= deadline),
))]
pub(super) fn is_past(lower: Option<i64>, deadline: i64) -> bool {
    match lower { Some(lower) => lower > deadline, None => false }
}

/// The later of two times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= a, out >= b, out == a || out == b))]
pub(super) fn later_of(a: i64, b: i64) -> i64 { if a < b { b } else { a } }

/// Whether a disposal keeps something before it deletes anything: its ledger, or an object whose seal is damaged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !ledger && damaged == 0))]
pub(super) fn begins_kept(ledger: bool, damaged: usize) -> bool { ledger || damaged > 0 }

/// Whether a database has a retirement to settle: one of its `records`, or its final one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> records == 0 && !terminal))]
pub(super) fn owes_retirement(records: usize, terminal: bool) -> bool { records > 0 || terminal }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Admission { Settled, Open, Owed }

/// A missing object conflicts with an open admission only when the listing observed it.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RootMiss { Ignore, Resume, Refuse }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ignore <==> admission is Settled,
    out is Refuse <==> admission is Open && listed,
    out is Resume <==> admission is Owed || (admission is Open && !listed),
))]
pub(super) fn root_miss(admission: Admission, listed: bool) -> RootMiss {
    match admission {
        Admission::Settled => RootMiss::Ignore,
        Admission::Open if listed => RootMiss::Refuse,
        Admission::Owed | Admission::Open => RootMiss::Resume,
    }
}

/// A first publication or a disposal makes the birth catalog unnecessary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> disposed || published > 0))]
pub(super) fn needs_birth(disposed: bool, published: usize) -> bool {
    !disposed && published == 0
}
