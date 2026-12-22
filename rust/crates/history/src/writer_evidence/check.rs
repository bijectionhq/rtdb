//! What a verifier outside RTDB concludes from a reply that states a decision.
//!
//! [`check`] is the whole verdict, and `rtdb_adapter_api::evidence::reply::ReplyVerifier` answers with nothing else. Its
//! arguments are the parts that read bytes and check signatures. Bijection's `ReplyEvidence.check` is the same function in
//! Lean: `Opened` there is `open`, `certify` and the equality of `signed` with what `state` answers, `ProofOk` is `show`
//! answering at all, and `Shown` is its answer.

#![allow(unexpected_cfgs)]

use logkeeper_contract::Digest32;
use super::{Standing, Unsettled, settle};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A database, a version of its history and the time of that version. `version` 0 is no batch.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct TimedVersion {
    pub database: [u8; 16],
    pub version: u64,
    pub time: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {
/// `stated` is a batch of the database `asked`, and `signed` is that batch.
pub open spec fn same_batch(asked: [u8; 16], stated: TimedVersion, signed: TimedVersion) -> bool {
    &&& stated.database == asked && signed.database == asked
    &&& stated.version > 0 && signed.version == stated.version
    &&& stated.time is Some && signed.time == stated.time
}
}

/// Whether the cut a reply states is the batch its signed frame records, in the database the caller asked.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_batch(*asked, *stated, *signed)))]
pub fn at_cut(asked: &[u8; 16], stated: &TimedVersion, signed: &TimedVersion) -> bool {
    let time = match (stated.time, signed.time) {
        (Some(stated), Some(signed)) => stated == signed,
        _ => false,
    };
    let databases = stated.database == *asked && signed.database == *asked;
    #[cfg(verus_keep_ghost)]
    proof! {
        if databases {
            assert(stated.database =~= *asked);
            assert(signed.database =~= *asked);
        }
    }
    databases && stated.version > 0 && signed.version == stated.version && time
}

/// Whether the cell's authority certified a segment's writer. `shaped` is that the segment is well formed for the
/// replication the authority requires, and `bound` is its judgment of the certificate the genesis carries.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bound.requires(()),
    ensures
        out ==> shaped && bound.ensures((), true),
        !out ==> !shaped || bound.ensures((), false),
))]
pub(crate) fn certifies(shaped: bool, bound: impl FnOnce() -> bool) -> bool {
    if !shaped { return false; }
    bound()
}

/// The segment a frame lies in is of the caller's cell and database, and `certify` certified its writer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires certify.requires(()),
    ensures
        out is Ok ==> named_cell@ == cell@ && *named_database == *database && certify.ensures((), Ok(())),
        out is Err ==> named_cell@ != cell@ || *named_database != *database || certify.ensures((), out),
))]
pub fn admit_segment<E>(
    cell: &[u8], database: &[u8; 16], named_cell: &[u8], named_database: &[u8; 16], foreign: E,
    certify: impl FnOnce() -> Result<(), E>,
) -> Result<(), E> {
    if named_cell != cell {
        return Err(foreign);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(named_cell@ =~= cell@); }
    let same = *named_database == *database;
    if !same {
        return Err(foreign);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(*named_database =~= *database); }
    certify()
}

/// The verdict on a reply that states a decision.
///
/// `open` verifies the frame under its batch seal and gives it with the decision commitment its header signs. `certify`
/// admits the writer of its segment. `state` computes the commitment of what the caller asked and the reply says. `show`
/// answers whether signatures show the frame committed, and refuses a proof that does not verify.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        open.requires(()),
        forall|frame: F| #[trigger] certify.requires((&frame,)),
        state.requires(()),
        forall|frame: F| #[trigger] show.requires((&frame,)),
    ensures
        out matches Ok((frame, standing)) ==> exists|signed: Option<Digest32>, stated: Digest32, shown: bool|
            #[trigger] open.ensures((), Ok((frame, signed)))
            && certify.ensures((&frame,), Ok(()))
            && #[trigger] state.ensures((), Ok(stated))
            && signed == Some(stated)
            && #[trigger] show.ensures((&frame,), Ok(shown))
            && (shown || replayed)
            && standing == (if shown { Standing::Committed } else { Standing::SignedOnly }),
        out matches Err(error) ==> open.ensures((), Err(error))
            || exists|frame: F, signed: Option<Digest32>| #[trigger] open.ensures((), Ok((frame, signed))) && (
                certify.ensures((&frame,), Err(error))
                || state.ensures((), Err(error))
                || show.ensures((&frame,), Err(error))
                || (exists|stated: Digest32| #[trigger] state.ensures((), Ok(stated)) && signed != Some(stated))
                || (show.ensures((&frame,), Ok(false)) && !replayed)
            ),
))]
pub fn check<F, E>(
    open: impl FnOnce() -> Result<(F, Option<Digest32>), E>,
    certify: impl FnOnce(&F) -> Result<(), E>,
    state: impl FnOnce() -> Result<Digest32, E>,
    show: impl FnOnce(&F) -> Result<bool, E>,
    replayed: bool, other: E, unshown: E,
) -> Result<(F, Standing), E> {
    let (frame, signed) = match open() {
        Ok(opened) => opened,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(open.ensures((), Ok((frame, signed)))); }
    if let Err(error) = certify(&frame) { return Err(error); }
    let stated = match state() {
        Ok(stated) => stated,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(state.ensures((), Ok(stated))); }
    let shown = match show(&frame) {
        Ok(shown) => shown,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(show.ensures((&frame,), Ok(shown))); }
    match settle(signed, &stated, shown, replayed) {
        Ok(standing) => Ok((frame, standing)),
        Err(Unsettled::Other) => Err(other),
        Err(Unsettled::Unshown) => Err(unshown),
    }
}
