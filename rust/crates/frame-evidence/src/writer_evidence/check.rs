//! What a verifier outside RTDB concludes from a reply that states a decision.
//!
//! [`check`] is the whole verdict, and `rtdb_adapter_api::evidence::reply::ReplyVerifier` answers with nothing else. Its
//! arguments are the parts that read bytes and check signatures. What shown
//! evidence says of the journal is Lean `RTDB.Log.CommitEvidence.shown_in_journal`.
//!
//! Each argument is one call of a function with a contract: `open` is [`open_at_cut`] over a frame that [`sealed_at`]
//! accepted, `certify` is [`admit_segment`] over [`certifies`], `state` is `rtdb_submit::submit::decision::commitment` over
//! the receipt key, and `show` classifies the result of [`super::shown`].

#![allow(unexpected_cfgs)]

use logkeeper_contract::{BatchSeal, Lsn, Replication};

use super::{Unsettled, settle};
#[cfg(verus_keep_ghost)]
use super::commit::claimed;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The strongest evidence verified for a signed frame at its position.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitEvidence {
    /// The frame was signed but no proof reaches its position.
    SignedOnly,
    /// A certified writer attested to a commit that reaches this frame.
    CertifiedWriter,
    /// A quorum of keepers signed votes holding the batch or a linked later one.
    KeeperQuorum,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommitEvidence {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(self is SignedOnly)))]
    pub fn is_committed(self) -> bool {
        match self {
            Self::SignedOnly => false,
            Self::CertifiedWriter | Self::KeeperQuorum => true,
        }
    }
}

/// A database, a version of its history and the time of that version. `version` 0 is no batch.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Whether the writer's seal holds the frame of `commitment` at `at`: the header names the seal's segment, the frame's
/// place in its batch is that position, and `verifies` opens the signed root to the commitment there. `shaped` is that
/// the segment is well formed for the replication its seal is checked under.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(verifies, (commitment,)),
    ensures
        out ==> named == segment && position == Some(at) && shaped && call_ensures(verifies, (commitment,), true),
        !out ==> named != segment || position != Some(at) || !shaped || call_ensures(verifies, (commitment,), false),
))]
pub(crate) fn sealed_at(
    named: u128, segment: u128, position: Option<u64>, at: u64, shaped: bool, commitment: &[u8; 32],
    verifies: impl FnOnce(&[u8; 32]) -> bool,
) -> bool {
    let placed = match position { Some(position) => position == at, None => false };
    if named != segment || !placed || !shaped { return false; }
    verifies(commitment)
}

/// The wire opening may name at most one tag per record in a maximum-sized batch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (count <= limit)))]
pub(super) fn tag_count_fits(count: usize, limit: usize) -> bool {
    count <= limit
}

/// A standard genesis needs no second shape check.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(single, ()),
    ensures
        (out == Some(Replication::Standard)) == standard,
        out == Some(Replication::LocalSingleKeeper) ==> !standard && call_ensures(single, (), true),
        out is None ==> !standard && call_ensures(single, (), false),
))]
pub(super) fn select_replication(standard: bool, single: impl FnOnce() -> bool) -> Option<Replication> {
    if standard { return Some(Replication::Standard); }
    if single() { Some(Replication::LocalSingleKeeper) } else { None }
}

/// Whether `commitment` is the tag at `index` of a batch. `folds` says whether the tags are those that the batch's seal
/// signs, and only the whole batch is ever given to it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(folds, (tags,)),
    ensures
        out ==> index < tags@.len() && tags@[index as int] == *commitment && call_ensures(folds, (tags,), true),
        !out ==> index >= tags@.len() || tags@[index as int] != *commitment || call_ensures(folds, (tags,), false),
))]
pub(super) fn opens_tag(
    index: u64, tags: &[[u8; 32]], commitment: &[u8; 32], folds: impl FnOnce(&[[u8; 32]]) -> bool,
) -> bool {
    if index >= tags.len() as u64 { return false; }
    let tag = &tags[index as usize];
    let same = *tag == *commitment;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(*tag =~= *commitment); } }
    if !same { return false; }
    folds(tags)
}

/// What the writer's own seal says of the commit at `at`. Without keeper votes it never says that a quorum holds the batch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if seal.commit.0 >= at.0 { CommitEvidence::CertifiedWriter } else { CommitEvidence::SignedOnly },
    (out is CertifiedWriter) == claimed(*seal, Seq::empty(), 0, at),
))]
pub(crate) fn by_writer(seal: &BatchSeal, at: Lsn) -> CommitEvidence {
    if seal.commit.0 >= at.0 { CommitEvidence::CertifiedWriter } else { CommitEvidence::SignedOnly }
}

/// Opens a frame and requires it to be the batch that a reply states.
///
/// `verify` opens the frame under its writer's seal. `read` gives the batch its header signs and the decision commitment
/// in that header. The commitment is returned as read, so nothing else can stand for it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(verify, ()),
        forall|frame: F| #[trigger] call_requires(read, (&frame,)),
    ensures
        out matches Ok((frame, decision)) ==> call_ensures(verify, (), Ok(frame))
            && exists|signed: TimedVersion| #[trigger] call_ensures(read, (&frame,), Ok((signed, decision)))
                && same_batch(*asked, *stated, signed),
        out matches Err(error) ==> call_ensures(verify, (), Err(error))
            || exists|frame: F| #[trigger] call_ensures(verify, (), Ok(frame)) && (
                call_ensures(read, (&frame,), Err(error))
                || (error == elsewhere && exists|signed: TimedVersion, decision: Option<[u8; 32]>|
                    #[trigger] call_ensures(read, (&frame,), Ok((signed, decision))) && !same_batch(*asked, *stated, signed))
            ),
))]
pub fn open_at_cut<F, E>(
    asked: &[u8; 16], stated: &TimedVersion,
    verify: impl FnOnce() -> Result<F, E>,
    read: impl FnOnce(&F) -> Result<(TimedVersion, Option<[u8; 32]>), E>,
    elsewhere: E,
) -> Result<(F, Option<[u8; 32]>), E> {
    let frame = match verify() {
        Ok(frame) => frame,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(verify, (), Ok(frame))); }
    let (signed, decision) = match read(&frame) {
        Ok(read) => read,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(read, (&frame,), Ok((signed, decision)))); }
    if !at_cut(asked, stated, &signed) { return Err(elsewhere); }
    Ok((frame, decision))
}

/// Whether the cell's authority certified a segment's writer. `shaped` is that the segment is well formed for the
/// replication the authority requires, and `bound` is its judgment of the certificate the genesis carries.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(bound, ()),
    ensures
        out ==> shaped && call_ensures(bound, (), true),
        !out ==> !shaped || call_ensures(bound, (), false),
))]
pub(crate) fn certifies(shaped: bool, bound: impl FnOnce() -> bool) -> bool {
    if !shaped { return false; }
    bound()
}

/// The segment a frame lies in is of the caller's cell and database, and `certify` certified its writer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(certify, ()),
    ensures
        out is Ok ==> named_cell@ == cell@ && *named_database == *database && call_ensures(certify, (), Ok(())),
        out is Err ==> named_cell@ != cell@ || *named_database != *database || call_ensures(certify, (), out),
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
    let certified = certify();
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Ok(unit) = certified {
            let () = unit;
            assert(certified == Ok::<(), E>(()));
        }
    }
    certified
}

/// The verdict on a reply that states a decision.
///
/// `open` verifies the frame under its batch seal and gives it with the decision commitment its header signs. `certify`
/// admits the writer of its segment. `state` computes the commitment of what the caller asked and the reply says. `show`
/// classifies the proof or refuses it. An accepted answer preserves exactly that evidence.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(open, ()),
        forall|frame: F| #[trigger] call_requires(certify, (&frame,)),
        call_requires(state, ()),
        forall|frame: F| #[trigger] call_requires(show, (&frame,)),
    ensures
        out matches Ok((frame, evidence)) ==> exists|signed: Option<[u8; 32]>, stated: [u8; 32]|
            #[trigger] call_ensures(open, (), Ok((frame, signed)))
            && call_ensures(certify, (&frame,), Ok(()))
            && #[trigger] call_ensures(state, (), Ok(stated))
            && signed == Some(stated)
            && call_ensures(show, (&frame,), Ok(evidence))
            && (!(evidence is SignedOnly) || replayed),
        out matches Err(error) ==> call_ensures(open, (), Err(error))
            || exists|frame: F, signed: Option<[u8; 32]>| #[trigger] call_ensures(open, (), Ok((frame, signed))) && (
                call_ensures(certify, (&frame,), Err(error))
                || call_ensures(state, (), Err(error))
                || call_ensures(show, (&frame,), Err(error))
                || (exists|stated: [u8; 32]| #[trigger] call_ensures(state, (), Ok(stated)) && signed != Some(stated))
                || (call_ensures(show, (&frame,), Ok(CommitEvidence::SignedOnly)) && !replayed)
            ),
))]
pub fn check<F, E>(
    open: impl FnOnce() -> Result<(F, Option<[u8; 32]>), E>,
    certify: impl FnOnce(&F) -> Result<(), E>,
    state: impl FnOnce() -> Result<[u8; 32], E>,
    show: impl FnOnce(&F) -> Result<CommitEvidence, E>,
    replayed: bool, other: E, unshown: E,
) -> Result<(F, CommitEvidence), E> {
    let (frame, signed) = match open() {
        Ok(opened) => opened,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(open, (), Ok((frame, signed)))); }
    let certified = certify(&frame);
    if let Err(error) = certified { return Err(error); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Ok(unit) = certified {
            let () = unit;
            assert(certified == Ok::<(), E>(()));
        }
        assert(call_ensures(certify, (&frame,), Ok(())));
    }
    let stated = match state() {
        Ok(stated) => stated,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(state, (), Ok(stated))); }
    let evidence = match show(&frame) {
        Ok(evidence) => evidence,
        Err(error) => return Err(error),
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(show, (&frame,), Ok(evidence))); }
    let shown = evidence.is_committed();
    match settle(signed, &stated, shown, replayed) {
        Ok(_) => {
            let out: Result<(F, CommitEvidence), E> = Ok((frame, evidence));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(open, (), Ok((out->Ok_0.0, signed))));
                assert(call_ensures(certify, (&out->Ok_0.0,), Ok(())));
                assert(call_ensures(state, (), Ok(stated)));
                assert(call_ensures(show, (&out->Ok_0.0,), Ok(evidence)));
            }
            out
        }
        Err(Unsettled::Other) => Err(other),
        Err(Unsettled::Unshown) => Err(unshown),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_nonstandard_genesis_needs_the_single_keeper_check() {
        let mut checked = false;
        let policy = select_replication(true, || { checked = true; true });
        assert_eq!(policy, Some(Replication::Standard));
        assert!(!checked);
        assert_eq!(select_replication(false, || true), Some(Replication::LocalSingleKeeper));
        assert_eq!(select_replication(false, || false), None);
    }

    #[test]
    fn a_tag_opens_only_at_its_own_index_in_the_whole_batch() {
        let tags = [[1; 32], [2; 32]];
        let whole = |given: &[[u8; 32]]| given == tags;
        assert!(opens_tag(0, &tags, &[1; 32], whole));
        assert!(opens_tag(1, &tags, &[2; 32], whole));
        assert!(!opens_tag(0, &tags, &[2; 32], whole));
        assert!(!opens_tag(2, &tags, &[2; 32], whole));
        assert!(!opens_tag(u64::MAX, &tags, &[2; 32], whole));
        assert!(!opens_tag(0, &tags[..1], &[1; 32], whole));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(shaped, ()), call_requires(signed, ()),
    ensures
    out ==> opened && call_ensures(shaped, (), true) && call_ensures(signed, (), true),
    !out ==> !opened || call_ensures(shaped, (), false) || call_ensures(signed, (), false),
))]
pub(crate) fn seal_checks(opened: bool, shaped: impl FnOnce() -> bool, signed: impl FnOnce() -> bool) -> bool {
    if !opened { return false; }
    if !shaped() { return false; }
    signed()
}
