//! What a commit proof may carry, and what its verified parts show together.
//!
//! `verification/verus/w29_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The proof a caller requires for this attempt. Never part of the durable decision or retry identity.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CommitRequirement {
    /// A certified writer or keeper quorum for a new decision. A replay may return a signed opening alone.
    Standard,
    /// Only a verified keeper quorum suffices, even on replay.
    KeeperQuorum,
}

/// What a proof shows of a log: that a record committed, or that the log was lost.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[repr(u32)]
pub enum ProofKind {
    Append = 1,
    Loss = 2,
}

/// What stands in the two fields that name the continuing segment.
pub(super) enum Successor {
    Absent,
    Present,
    /// One field without the other.
    Torn,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: commit_evidence = RTDB.Log.CommitEvidence.admitsEnvelope
pub(crate) open spec fn admits_envelope_spec(envelope: Option<(u32, usize)>, path_kind: u32) -> bool {
    match envelope {
        None => true,
        Some((kind, size)) => kind == path_kind && size > 0,
    }
}

// lean-link: commit_evidence = RTDB.Log.CommitEvidence.matchesFrame
pub(crate) open spec fn matches_frame_spec(
    actual: ([u8; 16], u64, [u8; 32]), expected: ([u8; 16], u64, [u8; 32]),
) -> bool {
    actual == expected
}

// lean-link: commit_evidence = RTDB.Log.CommitEvidence.replyRequirement
pub open spec fn for_reply_spec<T>(requested: bool, quorum: T, standard: T) -> T {
    if requested { quorum } else { standard }
}

// lean-link: commit_evidence = RTDB.Log.CommitEvidence.votePath
pub(crate) open spec fn vote_path_spec<T>(same_segment: bool, same_batch: bool, direct: T, linked: T) -> Option<T> {
    if same_segment { Some(if same_batch { direct } else { linked }) } else { None }
}

/// How many seals may stand before votes that already carry `used` of the `most` links.
pub(crate) open spec fn left(most: usize, used: usize) -> Option<usize> {
    if used <= most { Some((most - used) as usize) } else { None }
}

pub(crate) open spec fn fits(links: usize, budget: Option<usize>) -> bool {
    budget is Some && links <= budget->Some_0
}

/// The parts of an append proof: the genesis behind its length in four big-endian bytes, a seal of `width` bytes, and the
/// votes, which are all that is left.
pub(crate) open spec fn packet(bytes: Seq<u8>, width: int) -> Option<(Seq<u8>, Seq<u8>, Seq<u8>)> {
    match field::prefixed_field(bytes) {
        Some((genesis, rest)) => match field::taken(rest, width) {
            Some((seal, votes)) => Some((genesis, seal, votes)),
            None => None,
        },
        None => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> kind == ProofKind::Append,
))]
pub(super) fn is_append(kind: ProofKind) -> bool {
    matches!(kind, ProofKind::Append)
}

/// Votes for the frame itself need no link. Any other voted seal must be checked as a successor in this segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == vote_path_spec(same_segment, same_batch, direct, linked),
))]
pub(super) fn vote_path<T>(same_segment: bool, same_batch: bool, direct: T, linked: T) -> Option<T> {
    if !same_segment { return None; }
    if same_batch { Some(direct) } else { Some(linked) }
}

/// The kind that the wire names. An empty proof has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(ProofKind::Append) <==> kind == 1 && !empty,
    out == Some(ProofKind::Loss) <==> kind == 2 && !empty,
))]
pub(super) fn proof_kind(kind: u32, empty: bool) -> Option<ProofKind> {
    if empty { return None; }
    match kind {
        1 => Some(ProofKind::Append),
        2 => Some(ProofKind::Loss),
        _ => None,
    }
}

/// Only absence permits verification without a path. A supplied path still has to decode and verify.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admits_envelope_spec(envelope, path_kind),
))]
pub(crate) fn admits_envelope(envelope: Option<(u32, usize)>, path_kind: u32) -> bool {
    match envelope {
        None => true,
        Some((kind, size)) => kind == path_kind && size != 0,
    }
}

/// Two control frames can share a database and version, so their signed header digests must agree too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == matches_frame_spec(actual, expected),
))]
pub(crate) fn matches_frame(
    actual: ([u8; 16], u64, [u8; 32]), expected: ([u8; 16], u64, [u8; 32]),
) -> bool {
    let (database, version, digest) = actual;
    let (wanted_database, wanted_version, wanted_digest) = expected;
    let same_database = database == wanted_database;
    let same_digest = digest == wanted_digest;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same_database { assert(database =~= wanted_database); }
        if same_digest { assert(digest =~= wanted_digest); }
    }
    same_database && version == wanted_version && same_digest
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for CommitRequirement {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Standard))]
    fn default() -> Self { Self::for_reply(false) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommitRequirement {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == for_reply_spec(require_keeper_quorum, Self::KeeperQuorum, Self::Standard),
        (out is KeeperQuorum) == require_keeper_quorum,
    ))]
    pub fn for_reply(require_keeper_quorum: bool) -> Self {
        if require_keeper_quorum { Self::KeeperQuorum } else { Self::Standard }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left(most, used),
))]
pub(super) fn budget(most: usize, used: usize) -> Option<usize> {
    if used <= most { Some(most - used) } else { None }
}

/// Votes over their own limit leave no budget, and then not even an empty path fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(links, budget),
))]
pub(super) fn links_fit(links: usize, budget: Option<usize>) -> bool {
    match budget {
        Some(room) => links <= room,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Absent) == (no_genesis && no_seal),
        (out is Present) == (!no_genesis && !no_seal),
        (out is Torn) == (no_genesis != no_seal),
))]
pub(super) fn successor_form(no_genesis: bool, no_seal: bool) -> Successor {
    if no_genesis && no_seal {
        Successor::Absent
    } else if no_genesis || no_seal {
        Successor::Torn
    } else {
        Successor::Present
    }
}

/// A continuing segment under another replication policy is told as one whose writer does not verify.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if other_replication { writer } else { refused },
))]
pub(super) fn writer_refusal<E>(other_replication: bool, writer: E, refused: E) -> E {
    if other_replication { writer } else { refused }
}

/// The genesis, the seal and the votes of an append proof, or nothing where the bytes end inside one of the first two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(parts) ==> packet(bytes@, seal_bytes as int) == Some((parts.0@, parts.1@, parts.2@)),
    out is None ==> packet(bytes@, seal_bytes as int) is None,
))]
pub(super) fn packet_parts(bytes: &[u8], seal_bytes: usize) -> Option<(&[u8], &[u8], &[u8])> {
    let mut rest = bytes;
    let genesis = match field::prefixed(&mut rest) {
        Some(genesis) => genesis,
        None => return None,
    };
    match field::take(&mut rest, seal_bytes) {
        Some(seal) => Some((genesis, seal, rest)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_keeper_quorum_requires_an_explicit_request() {
        assert_eq!(CommitRequirement::default(), CommitRequirement::Standard);
        assert_eq!(CommitRequirement::for_reply(true), CommitRequirement::KeeperQuorum);
    }

    #[test]
    fn only_a_different_batch_in_the_same_segment_needs_a_link() {
        let voted = &[7u8][..];
        assert_eq!(vote_path(true, true, &[][..], voted), Some(&[][..]));
        assert_eq!(vote_path(true, false, &[][..], voted), Some(voted));
        assert_eq!(vote_path(false, true, &[][..], voted), None);
        assert_eq!(vote_path(false, false, &[][..], voted), None);
    }

    #[test]
    fn a_packet_is_cut_behind_its_genesis_and_its_seal() {
        let bytes = [0, 0, 0, 2, 7, 8, 1, 2, 3, 9];
        assert_eq!(packet_parts(&bytes, 3), Some((&[7, 8][..], &[1, 2, 3][..], &[9][..])));
        assert_eq!(packet_parts(&bytes[..9], 3), Some((&[7, 8][..], &[1, 2, 3][..], &[][..])));
        for end in 0..9 { assert_eq!(packet_parts(&bytes[..end], 3), None); }
    }
}
